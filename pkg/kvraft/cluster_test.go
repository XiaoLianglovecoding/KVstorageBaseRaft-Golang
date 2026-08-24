package kvraft_test

import (
	"context"
	"net"
	"testing"
	"time"

	"kvstoragebaseraft/pkg/kvraft"
)

func TestClusterPutGetAppend(t *testing.T) {
	const nodes = 3

	listeners := make([]net.Listener, nodes)
	addrs := make([]string, nodes)
	for i := 0; i < nodes; i++ {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		listeners[i] = lis
		addrs[i] = lis.Addr().String()
	}

	var servers []*kvraft.Server
	dataDir := t.TempDir()
	for id := 0; id < nodes; id++ {
		server, err := kvraft.NewServer(addrs, id, dataDir, 1<<20)
		if err != nil {
			t.Fatal(err)
		}
		if err := server.ServeOn(listeners[id]); err != nil {
			t.Fatal(err)
		}
		servers = append(servers, server)
	}
	defer func() {
		for _, lis := range listeners {
			_ = lis.Close()
		}
		for _, server := range servers {
			server.Kill()
		}
	}()

	ck := kvraft.NewClerk(addrs)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := ck.Put(ctx, "x", "1"); err != nil {
		t.Fatalf("put failed: %v", err)
	}
	got, ok, err := ck.Get(ctx, "x")
	if err != nil {
		t.Fatalf("get failed: %v", err)
	}
	if !ok || got != "1" {
		t.Fatalf("get x = %q, %v; want 1, true", got, ok)
	}
	if err := ck.Append(ctx, "x", "2"); err != nil {
		t.Fatalf("append failed: %v", err)
	}
	got, ok, err = ck.Get(ctx, "x")
	if err != nil {
		t.Fatalf("get after append failed: %v", err)
	}
	if !ok || got != "12" {
		t.Fatalf("get x = %q, %v; want 12, true", got, ok)
	}
}
