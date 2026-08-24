package kvraft

const (
	OK             = "OK"
	ErrNoKey       = "ErrNoKey"
	ErrWrongLeader = "ErrWrongLeader"
)

const (
	OpGet    = "Get"
	OpPut    = "Put"
	OpAppend = "Append"
)

type GetArgs struct {
	Key       string
	ClientID  string
	RequestID int64
}

type GetReply struct {
	Err   string
	Value string
}

type PutAppendArgs struct {
	Key       string
	Value     string
	Op        string
	ClientID  string
	RequestID int64
}

type PutAppendReply struct {
	Err string
}

type Op struct {
	Operation string
	Key       string
	Value     string
	ClientID  string
	RequestID int64
}
