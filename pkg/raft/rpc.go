package raft

import (
	"net"
	"net/rpc"
	"time"
)

func callRPC(addr, method string, args, reply any) bool {
	conn, err := net.DialTimeout("tcp", addr, rpcTimeout)
	if err != nil {
		return false
	}
	client := rpc.NewClient(conn)
	defer client.Close()

	done := make(chan *rpc.Call, 1)
	client.Go(method, args, reply, done)
	select {
	case call := <-done:
		return call.Error == nil
	case <-time.After(rpcTimeout):
		return false
	}
}
