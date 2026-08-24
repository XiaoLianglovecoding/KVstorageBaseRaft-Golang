package raft

import (
	"os"
	"path/filepath"
	"sync"
)

type Persister struct {
	mu           sync.Mutex
	dir          string
	raftPath     string
	snapshotPath string
	raftState    []byte
	snapshot     []byte
}

func NewPersister(dir string) (*Persister, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	p := &Persister{
		dir:          dir,
		raftPath:     filepath.Join(dir, "raft-state.gob"),
		snapshotPath: filepath.Join(dir, "snapshot.bin"),
	}
	p.raftState, _ = os.ReadFile(p.raftPath)
	p.snapshot, _ = os.ReadFile(p.snapshotPath)
	return p, nil
}

func (p *Persister) SaveRaftState(data []byte) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.raftState = cloneBytes(data)
	return writeFile(p.raftPath, data)
}

func (p *Persister) Save(raftState, snapshot []byte) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.raftState = cloneBytes(raftState)
	p.snapshot = cloneBytes(snapshot)
	if err := writeFile(p.raftPath, raftState); err != nil {
		return err
	}
	return writeFile(p.snapshotPath, snapshot)
}

func (p *Persister) ReadRaftState() []byte {
	p.mu.Lock()
	defer p.mu.Unlock()
	return cloneBytes(p.raftState)
}

func (p *Persister) ReadSnapshot() []byte {
	p.mu.Lock()
	defer p.mu.Unlock()
	return cloneBytes(p.snapshot)
}

func (p *Persister) RaftStateSize() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.raftState)
}

func cloneBytes(in []byte) []byte {
	if len(in) == 0 {
		return nil
	}
	out := make([]byte, len(in))
	copy(out, in)
	return out
}

func writeFile(path string, data []byte) error {
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return err
	}
	_ = os.Remove(path)
	return os.Rename(tmp, path)
}
