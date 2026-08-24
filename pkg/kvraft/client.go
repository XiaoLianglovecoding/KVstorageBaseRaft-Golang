package kvraft

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"net/rpc"
	"sync"
	"time"
)

var ErrKeyNotFound = errors.New("key not found")

type Clerk struct {
	mu        sync.Mutex
	servers   []string
	clientID  string
	requestID int64
	leader    int
}

func NewClerk(servers []string) *Clerk {
	return &Clerk{
		servers:  append([]string(nil), servers...),
		clientID: newClientID(),
	}
}

func (ck *Clerk) Get(ctx context.Context, key string) (string, bool, error) {
	requestID := ck.nextRequestID()
	args := GetArgs{Key: key, ClientID: ck.clientID, RequestID: requestID}

	for {
		start := ck.currentLeader()
		for i := range ck.servers {
			server := (start + i) % len(ck.servers)
			var reply GetReply
			if err := callKV(ctx, ck.servers[server], "KVServer.Get", &args, &reply); err != nil {
				if ctx.Err() != nil {
					return "", false, ctx.Err()
				}
				continue
			}
			switch reply.Err {
			case OK:
				ck.rememberLeader(server)
				return reply.Value, true, nil
			case ErrNoKey:
				ck.rememberLeader(server)
				return "", false, nil
			case ErrWrongLeader:
				continue
			default:
				return "", false, fmt.Errorf("kv get failed: %s", reply.Err)
			}
		}
		if err := sleepOrDone(ctx, 50*time.Millisecond); err != nil {
			return "", false, err
		}
	}
}

func (ck *Clerk) Put(ctx context.Context, key, value string) error {
	return ck.PutAppend(ctx, key, value, OpPut)
}

func (ck *Clerk) Append(ctx context.Context, key, value string) error {
	return ck.PutAppend(ctx, key, value, OpAppend)
}

func (ck *Clerk) PutAppend(ctx context.Context, key, value, op string) error {
	requestID := ck.nextRequestID()
	args := PutAppendArgs{Key: key, Value: value, Op: op, ClientID: ck.clientID, RequestID: requestID}

	for {
		start := ck.currentLeader()
		for i := range ck.servers {
			server := (start + i) % len(ck.servers)
			var reply PutAppendReply
			if err := callKV(ctx, ck.servers[server], "KVServer.PutAppend", &args, &reply); err != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				continue
			}
			switch reply.Err {
			case OK:
				ck.rememberLeader(server)
				return nil
			case ErrWrongLeader:
				continue
			default:
				return fmt.Errorf("kv %s failed: %s", op, reply.Err)
			}
		}
		if err := sleepOrDone(ctx, 50*time.Millisecond); err != nil {
			return err
		}
	}
}

func (ck *Clerk) nextRequestID() int64 {
	ck.mu.Lock()
	defer ck.mu.Unlock()
	ck.requestID++
	return ck.requestID
}

func (ck *Clerk) currentLeader() int {
	ck.mu.Lock()
	defer ck.mu.Unlock()
	if len(ck.servers) == 0 {
		return 0
	}
	return ck.leader % len(ck.servers)
}

func (ck *Clerk) rememberLeader(server int) {
	ck.mu.Lock()
	defer ck.mu.Unlock()
	ck.leader = server
}

func callKV(ctx context.Context, addr, method string, args, reply any) error {
	dialer := net.Dialer{Timeout: 200 * time.Millisecond}
	conn, err := dialer.DialContext(ctx, "tcp", addr)
	if err != nil {
		return err
	}
	client := rpc.NewClient(conn)
	defer client.Close()

	done := make(chan *rpc.Call, 1)
	client.Go(method, args, reply, done)
	select {
	case call := <-done:
		return call.Error
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(800 * time.Millisecond):
		return context.DeadlineExceeded
	}
}

func sleepOrDone(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func newClientID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err == nil {
		return hex.EncodeToString(b[:])
	}
	return fmt.Sprintf("%d", time.Now().UnixNano())
}
