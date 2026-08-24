package raft

import (
	"bytes"
	"encoding/gob"
	"math/rand"
	"sync"
	"time"
)

type persistentState struct {
	CurrentTerm       int
	VotedFor          int
	Logs              []LogEntry
	LastIncludedIndex int
	LastIncludedTerm  int
}

type Raft struct {
	mu        sync.Mutex
	applyCond *sync.Cond

	peers     []string
	me        int
	persister *Persister
	applyCh   chan<- ApplyMsg

	state       State
	currentTerm int
	votedFor    int
	logs        []LogEntry

	commitIndex int
	lastApplied int

	nextIndex  []int
	matchIndex []int

	lastIncludedIndex int
	lastIncludedTerm  int
	electionReset     time.Time

	dead     chan struct{}
	deadOnce sync.Once
	rng      *rand.Rand
}

func New(peers []string, me int, persister *Persister, applyCh chan<- ApplyMsg) *Raft {
	rf := &Raft{
		peers:         append([]string(nil), peers...),
		me:            me,
		persister:     persister,
		applyCh:       applyCh,
		state:         Follower,
		votedFor:      -1,
		nextIndex:     make([]int, len(peers)),
		matchIndex:    make([]int, len(peers)),
		electionReset: time.Now(),
		dead:          make(chan struct{}),
		rng:           rand.New(rand.NewSource(time.Now().UnixNano() + int64(me)*9973)),
	}
	rf.applyCond = sync.NewCond(&rf.mu)
	rf.readPersist(persister.ReadRaftState())
	if rf.lastIncludedIndex > 0 {
		rf.commitIndex = rf.lastIncludedIndex
		rf.lastApplied = rf.lastIncludedIndex
	}

	go rf.electionTicker()
	go rf.heartbeatTicker()
	go rf.applier()
	return rf
}

func (rf *Raft) Kill() {
	rf.deadOnce.Do(func() {
		close(rf.dead)
		rf.mu.Lock()
		rf.applyCond.Broadcast()
		rf.mu.Unlock()
	})
}

func (rf *Raft) GetState() (term int, isLeader bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.currentTerm, rf.state == Leader
}

func (rf *Raft) RaftStateSize() int {
	return rf.persister.RaftStateSize()
}

func (rf *Raft) Start(command []byte) (index int, term int, isLeader bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if rf.state != Leader {
		return -1, rf.currentTerm, false
	}

	index = rf.lastLogIndexLocked() + 1
	entry := LogEntry{Index: index, Term: rf.currentTerm, Command: cloneBytes(command)}
	rf.logs = append(rf.logs, entry)
	rf.matchIndex[rf.me] = index
	rf.nextIndex[rf.me] = index + 1
	rf.persistLocked()

	go rf.broadcastAppendEntries()
	return index, rf.currentTerm, true
}

func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) error {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	reply.Term = rf.currentTerm
	if args.Term < rf.currentTerm {
		reply.VoteGranted = false
		return nil
	}
	if args.Term > rf.currentTerm {
		rf.becomeFollowerLocked(args.Term)
	}

	reply.Term = rf.currentTerm
	if (rf.votedFor == -1 || rf.votedFor == args.CandidateID) && rf.upToDateLocked(args.LastLogIndex, args.LastLogTerm) {
		rf.votedFor = args.CandidateID
		rf.electionReset = time.Now()
		rf.persistLocked()
		reply.VoteGranted = true
		return nil
	}

	reply.VoteGranted = false
	return nil
}

func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) error {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	reply.Term = rf.currentTerm
	reply.NextIndex = rf.lastLogIndexLocked() + 1
	if args.Term < rf.currentTerm {
		reply.Success = false
		return nil
	}
	if args.Term > rf.currentTerm {
		rf.becomeFollowerLocked(args.Term)
	}

	rf.state = Follower
	rf.electionReset = time.Now()
	reply.Term = rf.currentTerm

	if args.PrevLogIndex < rf.lastIncludedIndex {
		reply.Success = false
		reply.NextIndex = rf.lastIncludedIndex + 1
		return nil
	}
	if args.PrevLogIndex > rf.lastLogIndexLocked() {
		reply.Success = false
		reply.NextIndex = rf.lastLogIndexLocked() + 1
		return nil
	}
	if rf.termAtLocked(args.PrevLogIndex) != args.PrevLogTerm {
		conflictTerm := rf.termAtLocked(args.PrevLogIndex)
		next := args.PrevLogIndex
		for next > rf.lastIncludedIndex && rf.termAtLocked(next-1) == conflictTerm {
			next--
		}
		reply.Success = false
		reply.NextIndex = next
		return nil
	}

	changed := false
	for i, entry := range args.Entries {
		if entry.Index <= rf.lastIncludedIndex {
			continue
		}
		if entry.Index <= rf.lastLogIndexLocked() {
			if rf.termAtLocked(entry.Index) != entry.Term {
				cut := rf.sliceIndexLocked(entry.Index)
				rf.logs = append([]LogEntry(nil), rf.logs[:cut]...)
				rf.logs = append(rf.logs, cloneEntries(args.Entries[i:])...)
				changed = true
				break
			}
			continue
		}
		rf.logs = append(rf.logs, cloneEntries(args.Entries[i:])...)
		changed = true
		break
	}

	if args.LeaderCommit > rf.commitIndex {
		rf.commitIndex = min(args.LeaderCommit, rf.lastLogIndexLocked())
		rf.applyCond.Broadcast()
	}
	if changed {
		rf.persistLocked()
	}

	reply.Success = true
	reply.NextIndex = rf.lastLogIndexLocked() + 1
	return nil
}

func (rf *Raft) InstallSnapshot(args *InstallSnapshotArgs, reply *InstallSnapshotReply) error {
	var msg *ApplyMsg

	rf.mu.Lock()
	if args.Term < rf.currentTerm {
		reply.Term = rf.currentTerm
		rf.mu.Unlock()
		return nil
	}
	if args.Term > rf.currentTerm {
		rf.becomeFollowerLocked(args.Term)
	}
	rf.state = Follower
	rf.electionReset = time.Now()
	reply.Term = rf.currentTerm

	if args.LastIncludedIndex > rf.lastIncludedIndex {
		if args.LastIncludedIndex < rf.lastLogIndexLocked() && rf.termAtLocked(args.LastIncludedIndex) == args.LastIncludedTerm {
			start := rf.sliceIndexLocked(args.LastIncludedIndex) + 1
			rf.logs = append([]LogEntry(nil), rf.logs[start:]...)
		} else {
			rf.logs = nil
		}
		rf.lastIncludedIndex = args.LastIncludedIndex
		rf.lastIncludedTerm = args.LastIncludedTerm
		rf.commitIndex = max(rf.commitIndex, args.LastIncludedIndex)
		rf.lastApplied = max(rf.lastApplied, args.LastIncludedIndex)
		rf.persistWithSnapshotLocked(args.Data)
		msg = &ApplyMsg{
			SnapshotValid: true,
			Snapshot:      cloneBytes(args.Data),
			SnapshotTerm:  args.LastIncludedTerm,
			SnapshotIndex: args.LastIncludedIndex,
		}
	}
	rf.mu.Unlock()

	if msg != nil {
		go func() {
			select {
			case rf.applyCh <- *msg:
			case <-rf.dead:
			}
		}()
	}
	return nil
}

func (rf *Raft) Snapshot(index int, snapshot []byte) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if index <= rf.lastIncludedIndex || index > rf.lastLogIndexLocked() {
		return
	}
	term := rf.termAtLocked(index)
	if index == rf.lastLogIndexLocked() {
		rf.logs = nil
	} else {
		start := rf.sliceIndexLocked(index) + 1
		rf.logs = append([]LogEntry(nil), rf.logs[start:]...)
	}
	rf.lastIncludedIndex = index
	rf.lastIncludedTerm = term
	rf.lastApplied = max(rf.lastApplied, index)
	rf.commitIndex = max(rf.commitIndex, index)
	rf.persistWithSnapshotLocked(snapshot)
}

func (rf *Raft) CondInstallSnapshot(lastIncludedTerm, lastIncludedIndex int, snapshot []byte) bool {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if lastIncludedIndex <= rf.commitIndex {
		return false
	}
	rf.lastIncludedTerm = lastIncludedTerm
	rf.lastIncludedIndex = lastIncludedIndex
	rf.commitIndex = lastIncludedIndex
	rf.lastApplied = lastIncludedIndex
	rf.logs = nil
	rf.persistWithSnapshotLocked(snapshot)
	return true
}

func (rf *Raft) electionTicker() {
	for {
		timeout := rf.randomElectionTimeout()
		select {
		case <-rf.dead:
			return
		case <-time.After(timeout / 2):
		}

		rf.mu.Lock()
		elapsed := time.Since(rf.electionReset)
		shouldElect := rf.state != Leader && elapsed >= timeout
		rf.mu.Unlock()

		if shouldElect {
			rf.startElection()
		}
	}
}

func (rf *Raft) heartbeatTicker() {
	ticker := time.NewTicker(heartbeatInterval)
	defer ticker.Stop()
	for {
		select {
		case <-rf.dead:
			return
		case <-ticker.C:
			rf.mu.Lock()
			isLeader := rf.state == Leader
			rf.mu.Unlock()
			if isLeader {
				rf.broadcastAppendEntries()
			}
		}
	}
}

func (rf *Raft) applier() {
	for {
		rf.mu.Lock()
		for rf.lastApplied >= rf.commitIndex {
			select {
			case <-rf.dead:
				rf.mu.Unlock()
				return
			default:
			}
			rf.applyCond.Wait()
		}
		next := rf.lastApplied + 1
		if next <= rf.lastIncludedIndex {
			rf.lastApplied = rf.lastIncludedIndex
			rf.mu.Unlock()
			continue
		}
		entry := rf.logs[rf.sliceIndexLocked(next)]
		rf.lastApplied = next
		msg := ApplyMsg{CommandValid: true, Command: cloneBytes(entry.Command), CommandIndex: entry.Index}
		rf.mu.Unlock()

		select {
		case rf.applyCh <- msg:
		case <-rf.dead:
			return
		}
	}
}

func (rf *Raft) startElection() {
	rf.mu.Lock()
	if rf.state == Leader {
		rf.mu.Unlock()
		return
	}
	rf.state = Candidate
	rf.currentTerm++
	term := rf.currentTerm
	rf.votedFor = rf.me
	rf.electionReset = time.Now()
	lastIndex, lastTerm := rf.lastLogInfoLocked()
	rf.persistLocked()

	votes := 1
	if votes > len(rf.peers)/2 {
		rf.becomeLeaderLocked()
		rf.mu.Unlock()
		go rf.broadcastAppendEntries()
		return
	}
	rf.mu.Unlock()

	args := RequestVoteArgs{
		Term:         term,
		CandidateID:  rf.me,
		LastLogIndex: lastIndex,
		LastLogTerm:  lastTerm,
	}

	for peer := range rf.peers {
		if peer == rf.me {
			continue
		}
		go func(peer int) {
			var reply RequestVoteReply
			if !callRPC(rf.peers[peer], "Raft.RequestVote", &args, &reply) {
				return
			}

			rf.mu.Lock()
			defer rf.mu.Unlock()
			if rf.state != Candidate || rf.currentTerm != term {
				return
			}
			if reply.Term > rf.currentTerm {
				rf.becomeFollowerLocked(reply.Term)
				return
			}
			if reply.VoteGranted {
				votes++
				if votes > len(rf.peers)/2 && rf.state == Candidate {
					rf.becomeLeaderLocked()
					go rf.broadcastAppendEntries()
				}
			}
		}(peer)
	}
}

func (rf *Raft) broadcastAppendEntries() {
	for peer := range rf.peers {
		if peer == rf.me {
			continue
		}
		go rf.replicateOneRound(peer)
	}
}

func (rf *Raft) replicateOneRound(peer int) {
	rf.mu.Lock()
	if rf.state != Leader {
		rf.mu.Unlock()
		return
	}
	term := rf.currentTerm
	nextIndex := rf.nextIndex[peer]
	if maxNext := rf.lastLogIndexLocked() + 1; nextIndex > maxNext {
		nextIndex = maxNext
		rf.nextIndex[peer] = nextIndex
	}
	if nextIndex <= rf.lastIncludedIndex {
		args := InstallSnapshotArgs{
			Term:              term,
			LeaderID:          rf.me,
			LastIncludedIndex: rf.lastIncludedIndex,
			LastIncludedTerm:  rf.lastIncludedTerm,
			Data:              rf.persister.ReadSnapshot(),
		}
		rf.mu.Unlock()
		rf.sendInstallSnapshot(peer, term, &args)
		return
	}

	prevIndex := nextIndex - 1
	prevTerm := rf.termAtLocked(prevIndex)
	entries := cloneEntries(rf.logs[rf.sliceIndexLocked(nextIndex):])
	args := AppendEntriesArgs{
		Term:         term,
		LeaderID:     rf.me,
		PrevLogIndex: prevIndex,
		PrevLogTerm:  prevTerm,
		Entries:      entries,
		LeaderCommit: rf.commitIndex,
	}
	rf.mu.Unlock()

	var reply AppendEntriesReply
	if !callRPC(rf.peers[peer], "Raft.AppendEntries", &args, &reply) {
		return
	}

	rf.mu.Lock()
	defer rf.mu.Unlock()
	if reply.Term > rf.currentTerm {
		rf.becomeFollowerLocked(reply.Term)
		return
	}
	if rf.state != Leader || rf.currentTerm != term {
		return
	}
	if reply.Success {
		replicated := args.PrevLogIndex + len(args.Entries)
		if replicated > rf.matchIndex[peer] {
			rf.matchIndex[peer] = replicated
			rf.nextIndex[peer] = replicated + 1
		}
		rf.updateCommitIndexLocked()
		return
	}

	if reply.NextIndex > 0 {
		rf.nextIndex[peer] = reply.NextIndex
	} else if rf.nextIndex[peer] > 1 {
		rf.nextIndex[peer]--
	}
	if maxNext := rf.lastLogIndexLocked() + 1; rf.nextIndex[peer] > maxNext {
		rf.nextIndex[peer] = maxNext
	}
	if rf.nextIndex[peer] < rf.lastIncludedIndex+1 {
		rf.nextIndex[peer] = rf.lastIncludedIndex + 1
	}
}

func (rf *Raft) sendInstallSnapshot(peer, term int, args *InstallSnapshotArgs) {
	var reply InstallSnapshotReply
	if !callRPC(rf.peers[peer], "Raft.InstallSnapshot", args, &reply) {
		return
	}

	rf.mu.Lock()
	defer rf.mu.Unlock()
	if reply.Term > rf.currentTerm {
		rf.becomeFollowerLocked(reply.Term)
		return
	}
	if rf.state != Leader || rf.currentTerm != term {
		return
	}
	rf.matchIndex[peer] = args.LastIncludedIndex
	rf.nextIndex[peer] = args.LastIncludedIndex + 1
}

func (rf *Raft) updateCommitIndexLocked() {
	oldCommit := rf.commitIndex
	for index := rf.lastLogIndexLocked(); index > rf.commitIndex; index-- {
		if rf.termAtLocked(index) != rf.currentTerm {
			continue
		}
		replicas := 1
		for peer := range rf.peers {
			if peer != rf.me && rf.matchIndex[peer] >= index {
				replicas++
			}
		}
		if replicas > len(rf.peers)/2 {
			rf.commitIndex = index
			break
		}
	}
	if rf.commitIndex != oldCommit {
		rf.applyCond.Broadcast()
	}
}

func (rf *Raft) becomeFollowerLocked(term int) {
	if term > rf.currentTerm {
		rf.currentTerm = term
		rf.votedFor = -1
		rf.persistLocked()
	}
	rf.state = Follower
	rf.electionReset = time.Now()
}

func (rf *Raft) becomeLeaderLocked() {
	rf.state = Leader
	lastIndex := rf.lastLogIndexLocked()
	for peer := range rf.peers {
		rf.nextIndex[peer] = lastIndex + 1
		rf.matchIndex[peer] = 0
	}
	rf.matchIndex[rf.me] = lastIndex
	rf.nextIndex[rf.me] = lastIndex + 1
}

func (rf *Raft) upToDateLocked(index, term int) bool {
	lastIndex, lastTerm := rf.lastLogInfoLocked()
	return term > lastTerm || (term == lastTerm && index >= lastIndex)
}

func (rf *Raft) lastLogInfoLocked() (index int, term int) {
	if len(rf.logs) == 0 {
		return rf.lastIncludedIndex, rf.lastIncludedTerm
	}
	last := rf.logs[len(rf.logs)-1]
	return last.Index, last.Term
}

func (rf *Raft) lastLogIndexLocked() int {
	index, _ := rf.lastLogInfoLocked()
	return index
}

func (rf *Raft) termAtLocked(index int) int {
	switch {
	case index == rf.lastIncludedIndex:
		return rf.lastIncludedTerm
	case index < rf.lastIncludedIndex:
		return -1
	default:
		pos := rf.sliceIndexLocked(index)
		if pos < 0 || pos >= len(rf.logs) {
			return -1
		}
		return rf.logs[pos].Term
	}
}

func (rf *Raft) sliceIndexLocked(index int) int {
	return index - rf.lastIncludedIndex - 1
}

func (rf *Raft) randomElectionTimeout() time.Duration {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	delta := maxElectionTime - minElectionTime
	return minElectionTime + time.Duration(rf.rng.Int63n(int64(delta)))
}

func (rf *Raft) persistLocked() {
	_ = rf.persister.SaveRaftState(rf.encodeStateLocked())
}

func (rf *Raft) persistWithSnapshotLocked(snapshot []byte) {
	_ = rf.persister.Save(rf.encodeStateLocked(), snapshot)
}

func (rf *Raft) encodeStateLocked() []byte {
	state := persistentState{
		CurrentTerm:       rf.currentTerm,
		VotedFor:          rf.votedFor,
		Logs:              cloneEntries(rf.logs),
		LastIncludedIndex: rf.lastIncludedIndex,
		LastIncludedTerm:  rf.lastIncludedTerm,
	}
	var buf bytes.Buffer
	_ = gob.NewEncoder(&buf).Encode(state)
	return buf.Bytes()
}

func (rf *Raft) readPersist(data []byte) {
	if len(data) == 0 {
		return
	}
	var state persistentState
	if err := gob.NewDecoder(bytes.NewReader(data)).Decode(&state); err != nil {
		return
	}
	rf.currentTerm = state.CurrentTerm
	rf.votedFor = state.VotedFor
	rf.logs = cloneEntries(state.Logs)
	rf.lastIncludedIndex = state.LastIncludedIndex
	rf.lastIncludedTerm = state.LastIncludedTerm
}

func cloneEntries(in []LogEntry) []LogEntry {
	if len(in) == 0 {
		return nil
	}
	out := make([]LogEntry, len(in))
	for i, entry := range in {
		out[i] = entry
		out[i].Command = cloneBytes(entry.Command)
	}
	return out
}

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}

func max(a, b int) int {
	if a > b {
		return a
	}
	return b
}
