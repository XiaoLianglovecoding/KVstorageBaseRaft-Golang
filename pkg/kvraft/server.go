package kvraft

import (
	"bytes"
	"encoding/gob"
	"errors"
	"fmt"
	"net"
	"net/rpc"
	"path/filepath"
	"sync"
	"time"

	"kvstoragebaseraft/pkg/raft"
)

const consensusTimeout = 900 * time.Millisecond

type Server struct {
	mu       sync.Mutex
	me       int
	rf       *raft.Raft
	applyCh  chan raft.ApplyMsg
	maxState int

	store             map[string]string
	lastRequest       map[string]int64
	wait              map[int]chan Op
	lastSnapshotIndex int
}

func NewServer(peers []string, me int, dataDir string, maxRaftState int) (*Server, error) {
	if me < 0 || me >= len(peers) {
		return nil, fmt.Errorf("node id %d out of range", me)
	}
	nodeDir := filepath.Join(dataDir, fmt.Sprintf("node-%d", me))
	persister, err := raft.NewPersister(nodeDir)
	if err != nil {
		return nil, err
	}

	kv := &Server{
		me:          me,
		applyCh:     make(chan raft.ApplyMsg, 256),
		maxState:    maxRaftState,
		store:       make(map[string]string),
		lastRequest: make(map[string]int64),
		wait:        make(map[int]chan Op),
	}
	if snapshot := persister.ReadSnapshot(); len(snapshot) > 0 {
		kv.restoreSnapshotLocked(snapshot)
	}
	kv.rf = raft.New(peers, me, persister, kv.applyCh)
	go kv.applyLoop()
	return kv, nil
}

func (kv *Server) Raft() *raft.Raft {
	return kv.rf
}

func (kv *Server) Kill() {
	kv.rf.Kill()
}

func (kv *Server) Register(server *rpc.Server) error {
	if err := server.RegisterName("Raft", kv.rf); err != nil {
		return err
	}
	return server.RegisterName("KVServer", kv)
}

func (kv *Server) ServeOn(lis net.Listener) error {
	server := rpc.NewServer()
	if err := kv.Register(server); err != nil {
		return err
	}
	go func() {
		for {
			conn, err := lis.Accept()
			if err != nil {
				return
			}
			go server.ServeConn(conn)
		}
	}()
	return nil
}

func (kv *Server) Get(args *GetArgs, reply *GetReply) error {
	op := Op{
		Operation: OpGet,
		Key:       args.Key,
		ClientID:  args.ClientID,
		RequestID: args.RequestID,
	}
	committed, ok := kv.propose(op)
	if !ok || !sameRequest(committed, op) {
		reply.Err = ErrWrongLeader
		return nil
	}

	kv.mu.Lock()
	value, exists := kv.store[args.Key]
	kv.mu.Unlock()
	if !exists {
		reply.Err = ErrNoKey
		return nil
	}
	reply.Err = OK
	reply.Value = value
	return nil
}

func (kv *Server) PutAppend(args *PutAppendArgs, reply *PutAppendReply) error {
	if args.Op != OpPut && args.Op != OpAppend {
		return errors.New("unknown operation: " + args.Op)
	}
	op := Op{
		Operation: args.Op,
		Key:       args.Key,
		Value:     args.Value,
		ClientID:  args.ClientID,
		RequestID: args.RequestID,
	}
	committed, ok := kv.propose(op)
	if !ok || !sameRequest(committed, op) {
		reply.Err = ErrWrongLeader
		return nil
	}
	reply.Err = OK
	return nil
}

func (kv *Server) propose(op Op) (Op, bool) {
	command, err := encodeOp(op)
	if err != nil {
		return Op{}, false
	}
	index, _, isLeader := kv.rf.Start(command)
	if !isLeader {
		return Op{}, false
	}

	ch := kv.waitCh(index)
	defer kv.removeWaitCh(index)

	select {
	case committed := <-ch:
		return committed, true
	case <-time.After(consensusTimeout):
		_, stillLeader := kv.rf.GetState()
		if kv.isDuplicate(op.ClientID, op.RequestID) && stillLeader {
			return op, true
		}
		return Op{}, false
	}
}

func (kv *Server) applyLoop() {
	for msg := range kv.applyCh {
		if msg.CommandValid {
			kv.applyCommand(msg)
		}
		if msg.SnapshotValid {
			kv.installSnapshot(msg)
		}
	}
}

func (kv *Server) applyCommand(msg raft.ApplyMsg) {
	op, err := decodeOp(msg.Command)
	if err != nil {
		return
	}

	var snapshot []byte
	kv.mu.Lock()
	if msg.CommandIndex <= kv.lastSnapshotIndex {
		kv.mu.Unlock()
		return
	}
	if op.Operation == OpGet {
		kv.lastRequest[op.ClientID] = maxInt64(kv.lastRequest[op.ClientID], op.RequestID)
	} else if !kv.isDuplicateLocked(op.ClientID, op.RequestID) {
		switch op.Operation {
		case OpPut:
			kv.store[op.Key] = op.Value
		case OpAppend:
			kv.store[op.Key] += op.Value
		}
		kv.lastRequest[op.ClientID] = op.RequestID
	}

	if ch, ok := kv.wait[msg.CommandIndex]; ok {
		select {
		case ch <- op:
		default:
		}
	}

	if kv.maxState > 0 && kv.rf.RaftStateSize() >= kv.maxState {
		snapshot = kv.makeSnapshotLocked(msg.CommandIndex)
	}
	kv.mu.Unlock()

	if len(snapshot) > 0 {
		kv.rf.Snapshot(msg.CommandIndex, snapshot)
	}
}

func (kv *Server) installSnapshot(msg raft.ApplyMsg) {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	if msg.SnapshotIndex <= kv.lastSnapshotIndex {
		return
	}
	kv.restoreSnapshotLocked(msg.Snapshot)
	kv.lastSnapshotIndex = msg.SnapshotIndex
}

func (kv *Server) waitCh(index int) chan Op {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	if ch, ok := kv.wait[index]; ok {
		return ch
	}
	ch := make(chan Op, 1)
	kv.wait[index] = ch
	return ch
}

func (kv *Server) removeWaitCh(index int) {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	delete(kv.wait, index)
}

func (kv *Server) isDuplicate(clientID string, requestID int64) bool {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	return kv.isDuplicateLocked(clientID, requestID)
}

func (kv *Server) isDuplicateLocked(clientID string, requestID int64) bool {
	last, ok := kv.lastRequest[clientID]
	return ok && requestID <= last
}

func (kv *Server) makeSnapshotLocked(index int) []byte {
	data := snapshotData{
		Store:       cloneStringMap(kv.store),
		LastRequest: cloneInt64Map(kv.lastRequest),
		LastIndex:   index,
	}
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(data); err != nil {
		return nil
	}
	kv.lastSnapshotIndex = index
	return buf.Bytes()
}

func (kv *Server) restoreSnapshotLocked(snapshot []byte) {
	if len(snapshot) == 0 {
		return
	}
	var data snapshotData
	if err := gob.NewDecoder(bytes.NewReader(snapshot)).Decode(&data); err != nil {
		return
	}
	kv.store = cloneStringMap(data.Store)
	kv.lastRequest = cloneInt64Map(data.LastRequest)
	kv.lastSnapshotIndex = data.LastIndex
}

func sameRequest(a, b Op) bool {
	return a.ClientID == b.ClientID && a.RequestID == b.RequestID
}

func cloneStringMap(in map[string]string) map[string]string {
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func cloneInt64Map(in map[string]int64) map[string]int64 {
	out := make(map[string]int64, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func maxInt64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}
