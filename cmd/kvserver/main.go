package main

import (
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"

	"kvstoragebaseraft/internal/config"
	"kvstoragebaseraft/pkg/kvraft"
)

func main() {
	var (
		id           = flag.Int("id", 0, "node id in the cluster config")
		configPath   = flag.String("config", "cluster.json", "cluster config path")
		dataDir      = flag.String("data-dir", "data", "directory for raft state and snapshots")
		maxRaftState = flag.Int("max-raft-state", 1<<20, "snapshot threshold in bytes, <=0 disables snapshots")
	)
	flag.Parse()

	cfg, err := config.Load(*configPath)
	if err != nil {
		log.Fatal(err)
	}
	peers, err := cfg.AddressesByID()
	if err != nil {
		log.Fatal(err)
	}
	addr, err := cfg.Addr(*id)
	if err != nil {
		log.Fatal(err)
	}

	kv, err := kvraft.NewServer(peers, *id, *dataDir, *maxRaftState)
	if err != nil {
		log.Fatal(err)
	}
	defer kv.Kill()

	lis, err := net.Listen("tcp", addr)
	if err != nil {
		log.Fatal(err)
	}
	defer lis.Close()
	if err := kv.ServeOn(lis); err != nil {
		log.Fatal(err)
	}

	fmt.Printf("kvserver node %d listening on %s\n", *id, addr)
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, os.Interrupt)
	<-quit
}
