package config

import "testing"

func TestAddressesByID(t *testing.T) {
	cfg := Cluster{Nodes: []Node{
		{ID: 1, Addr: "127.0.0.1:2"},
		{ID: 0, Addr: "127.0.0.1:1"},
	}}
	addrs, err := cfg.AddressesByID()
	if err != nil {
		t.Fatal(err)
	}
	if got, want := addrs[0], "127.0.0.1:1"; got != want {
		t.Fatalf("addr[0] = %q, want %q", got, want)
	}
	if got, want := addrs[1], "127.0.0.1:2"; got != want {
		t.Fatalf("addr[1] = %q, want %q", got, want)
	}
}
