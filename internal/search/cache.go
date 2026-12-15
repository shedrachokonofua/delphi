package search

import (
	"container/list"
	"strings"
	"sync"
	"time"
)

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
