package config

import (
	"encoding/json"
	"fmt"
	"os"
	"sort"
)

type Node struct {
	ID   int    `json:"id"`
	Addr string `json:"addr"`
}

type Cluster struct {
	Nodes []Node `json:"nodes"`
}

func Load(path string) (Cluster, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return Cluster{}, err
	}
	var cfg Cluster
	if err := json.Unmarshal(data, &cfg); err != nil {
		return Cluster{}, err
	}
	if _, err := cfg.AddressesByID(); err != nil {
		return Cluster{}, err
	}
	return cfg, nil
}

func Save(path string, cfg Cluster) error {
	data, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(data, '\n'), 0o644)
}

func LocalCluster(n int, basePort int) Cluster {
	nodes := make([]Node, n)
	for i := 0; i < n; i++ {
		nodes[i] = Node{ID: i, Addr: fmt.Sprintf("127.0.0.1:%d", basePort+i)}
	}
	return Cluster{Nodes: nodes}
}

func (c Cluster) AddressesByID() ([]string, error) {
	if len(c.Nodes) == 0 {
		return nil, fmt.Errorf("cluster config has no nodes")
	}
	nodes := append([]Node(nil), c.Nodes...)
	sort.Slice(nodes, func(i, j int) bool { return nodes[i].ID < nodes[j].ID })

	addrs := make([]string, len(nodes))
	for i, node := range nodes {
		if node.ID != i {
			return nil, fmt.Errorf("node ids must be dense and start at 0, got id %d at position %d", node.ID, i)
		}
		if node.Addr == "" {
			return nil, fmt.Errorf("node %d has empty addr", node.ID)
		}
		addrs[i] = node.Addr
	}
	return addrs, nil
}

func (c Cluster) Addr(id int) (string, error) {
	addrs, err := c.AddressesByID()
	if err != nil {
		return "", err
	}
	if id < 0 || id >= len(addrs) {
		return "", fmt.Errorf("node id %d out of range [0,%d)", id, len(addrs))
	}
	return addrs[id], nil
}
