package search

import (
	"container/list"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"math"
	"strings"
	"sync"
	"time"
)

// L2Cache is an optional shared second-tier cache checked on L1 ttlLRU miss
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

type cacheEntry[K comparable, V any] struct {
	key       K
	val       V
	expiresAt time.Time
}

// ttlLRU is a small, bounded, thread-safe LRU cache with per-entry TTL.
// Used strictly for pure deterministic functions (query embeddings, profile-versioned route decisions).
type ttlLRU[K comparable, V any] struct {
	mu      sync.Mutex
	maxSize int
	ttl     time.Duration
	ll      *list.List
	items   map[K]*list.Element
}

func newTTLLRU[K comparable, V any](maxSize int, ttl time.Duration) *ttlLRU[K, V] {
	return &ttlLRU[K, V]{
		maxSize: maxSize,
		ttl:     ttl,
		ll:      list.New(),
		items:   make(map[K]*list.Element, maxSize),
	}
}

func (c *ttlLRU[K, V]) Get(key K) (V, bool) {
	var zero V
	if c == nil {
		return zero, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	elem, ok := c.items[key]
	if !ok {
		return zero, false
	}
	ent := elem.Value.(*cacheEntry[K, V])
	if time.Now().After(ent.expiresAt) {
		c.ll.Remove(elem)
		delete(c.items, key)
		return zero, false
	}
	c.ll.MoveToFront(elem)
	return ent.val, true
}

func (c *ttlLRU[K, V]) Set(key K, val V) {
	if c == nil || c.maxSize <= 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	exp := time.Now().Add(c.ttl)
	if elem, ok := c.items[key]; ok {
		ent := elem.Value.(*cacheEntry[K, V])
		ent.val = val
		ent.expiresAt = exp
		c.ll.MoveToFront(elem)
		return
	}
	ent := &cacheEntry[K, V]{key: key, val: val, expiresAt: exp}
	elem := c.ll.PushFront(ent)
	c.items[key] = elem
	if c.ll.Len() > c.maxSize {
		oldest := c.ll.Back()
		if oldest != nil {
			c.ll.Remove(oldest)
			delete(c.items, oldest.Value.(*cacheEntry[K, V]).key)
		}
	}
}
