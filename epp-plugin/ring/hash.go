package ring

import (
	"encoding/binary"

	"golang.org/x/crypto/blake2b"
)

// Hash64 is the router's hash: blake2b with an 8-byte digest read big-endian. It must stay
// identical to router/hashing.py:hash64 (checked against testdata/parity.json).
func Hash64(s string) uint64 {
	h, _ := blake2b.New(8, nil) // size 8 is always valid
	_, _ = h.Write([]byte(s))
	return binary.BigEndian.Uint64(h.Sum(nil))
}
