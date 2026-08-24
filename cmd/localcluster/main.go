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
		n            = flag.Int("n", 3, "number of nodes")
		basePort     = flag.Int("base-port", 19000, "first local TCP port")
		dataDir      = flag.String("data-dir", "data", "directory for raft state and snapshots")
		configOut    = flag.String("config-out", "cluster.json", "write generated cluster config here")
		maxRaftState = flag.Int("max-raft-state", 1<<20, "snapshot threshold in bytes, <=0 disables snapshots")
	)
	flag.Parse()
	if *n <= 0 {
		log.Fatal("-n must be positive")
	}

	cfg := config.LocalCluster(*n, *basePort)
	if err := config.Save(*configOut, cfg); err != nil {
		log.Fatal(err)
	}
	peers, err := cfg.AddressesByID()
	if err != nil {
		log.Fatal(err)
	}

	var servers []*kvraft.Server
	var listeners []net.Listener
	for id, addr := range peers {
		lis, err := net.Listen("tcp", addr)
		if err != nil {
			log.Fatal(err)
		}
		kv, err := kvraft.NewServer(peers, id, *dataDir, *maxRaftState)
		if err != nil {
			log.Fatal(err)
		}
		if err := kv.ServeOn(lis); err != nil {
			log.Fatal(err)
		}
		servers = append(servers, kv)
		listeners = append(listeners, lis)
		fmt.Printf("node %d listening on %s\n", id, addr)
	}
	fmt.Printf("cluster config written to %s\n", *configOut)

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, os.Interrupt)
	<-quit

	for _, lis := range listeners {
		_ = lis.Close()
	}
	for _, server := range servers {
		server.Kill()
	}
}
