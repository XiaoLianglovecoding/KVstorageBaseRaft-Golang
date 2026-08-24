package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"time"

	"kvstoragebaseraft/internal/config"
	"kvstoragebaseraft/pkg/kvraft"
)

func main() {
	var (
		configPath = flag.String("config", "cluster.json", "cluster config path")
		timeout    = flag.Duration("timeout", 10*time.Second, "client operation timeout")
	)
	flag.Parse()
	if flag.NArg() < 2 {
		usage()
		os.Exit(2)
	}

	cfg, err := config.Load(*configPath)
	if err != nil {
		log.Fatal(err)
	}
	peers, err := cfg.AddressesByID()
	if err != nil {
		log.Fatal(err)
	}

	ck := kvraft.NewClerk(peers)
	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()

	cmd := flag.Arg(0)
	key := flag.Arg(1)
	switch cmd {
	case "get":
		value, ok, err := ck.Get(ctx, key)
		if err != nil {
			log.Fatal(err)
		}
		if !ok {
			fmt.Println(kvraft.ErrNoKey)
			return
		}
		fmt.Println(value)
	case "put":
		if flag.NArg() != 3 {
			usage()
			os.Exit(2)
		}
		if err := ck.Put(ctx, key, flag.Arg(2)); err != nil {
			log.Fatal(err)
		}
		fmt.Println(kvraft.OK)
	case "append":
		if flag.NArg() != 3 {
			usage()
			os.Exit(2)
		}
		if err := ck.Append(ctx, key, flag.Arg(2)); err != nil {
			log.Fatal(err)
		}
		fmt.Println(kvraft.OK)
	default:
		usage()
		os.Exit(2)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, "usage:")
	fmt.Fprintln(os.Stderr, "  kvctl -config cluster.json get <key>")
	fmt.Fprintln(os.Stderr, "  kvctl -config cluster.json put <key> <value>")
	fmt.Fprintln(os.Stderr, "  kvctl -config cluster.json append <key> <value>")
}
