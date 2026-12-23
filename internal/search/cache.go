package search

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"math"
	"strings"
)

// L2Cache is an optional shared second-tier cache checked on L1 miss
// (e.g., NATS JetStream KV with MemoryStorage). All methods must fail open cleanly.
type L2Cache interface {
	Get(ctx context.Context, hashedKey string) ([]byte, bool)
	Set(hashedKey string, val []byte)
	Close()
}

// HashCacheKey returns a lowercase SHA-256 hex digest safe for NATS JetStream KV keys
// (strictly [0-9a-f]{64}; avoids NUL bytes, spaces, slashes, and unbounded key length).
func HashCacheKey(raw string) string {
	sum := sha256.Sum256([]byte(raw))
	return hex.EncodeToString(sum[:])
}

func encodeFloat32Slice(vec []float32) []byte {
	buf := make([]byte, len(vec)*4)
	for i, v := range vec {
		binary.LittleEndian.PutUint32(buf[i*4:], math.Float32bits(v))
	}
	return buf
}

func decodeFloat32Slice(b []byte) ([]float32, bool) {
	if len(b) == 0 || len(b)%4 != 0 {
		return nil, false
	}
	out := make([]float32, len(b)/4)
	for i := range out {
		out[i] = math.Float32frombits(binary.LittleEndian.Uint32(b[i*4:]))
	}
	return out, true
}

// ScopedCacheKey builds a null-delimited cache key that isolates entries per authz scopeHash.
func ScopedCacheKey(scopeHash string, parts ...string) string {
	all := make([]string, 0, len(parts)+1)
	all = append(all, scopeHash)
	all = append(all, parts...)
	return strings.Join(all, "\x00")
}
