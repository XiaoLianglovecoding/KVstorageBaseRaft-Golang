package kvraft

import (
	"bytes"
	"encoding/gob"
)

func encodeOp(op Op) ([]byte, error) {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(op); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func decodeOp(data []byte) (Op, error) {
	var op Op
	err := gob.NewDecoder(bytes.NewReader(data)).Decode(&op)
	return op, err
}

type snapshotData struct {
	Store       map[string]string
	LastRequest map[string]int64
	LastIndex   int
}
