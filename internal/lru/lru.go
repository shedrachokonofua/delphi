// Package lru holds the in-memory cache shared by search and scoring. Use it only for results that depend on nothing
// but the key.
package lru

import (
	"container/list"
	"sync"
	"time"
)

type entry[K comparable, V any] struct {
	key       K
	val       V
	expiresAt time.Time
}

// Cache is a small, bounded, thread-safe LRU cache whose entries expire after a fixed time.
type Cache[K comparable, V any] struct {
	mu      sync.Mutex
	maxSize int
	ttl     time.Duration
	ll      *list.List
	items   map[K]*list.Element
}

// New returns a cache that holds up to maxSize entries for ttl each.
func New[K comparable, V any](maxSize int, ttl time.Duration) *Cache[K, V] {
	return &Cache[K, V]{
		maxSize: maxSize,
		ttl:     ttl,
		ll:      list.New(),
		items:   map[K]*list.Element{},
	}
}

// Get returns the value for key, unless it is missing or expired. A nil cache is always empty.
func (c *Cache[K, V]) Get(key K) (V, bool) {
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
	ent := elem.Value.(*entry[K, V])
	if time.Now().After(ent.expiresAt) {
		c.ll.Remove(elem)
		delete(c.items, key)
		return zero, false
	}
	c.ll.MoveToFront(elem)
	return ent.val, true
}

// Set stores a value and drops the least recently used one when the cache is full.
func (c *Cache[K, V]) Set(key K, val V) {
	if c == nil || c.maxSize <= 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	exp := time.Now().Add(c.ttl)
	if elem, ok := c.items[key]; ok {
		ent := elem.Value.(*entry[K, V])
		ent.val = val
		ent.expiresAt = exp
		c.ll.MoveToFront(elem)
		return
	}
	ent := &entry[K, V]{key: key, val: val, expiresAt: exp}
	elem := c.ll.PushFront(ent)
	c.items[key] = elem
	if c.ll.Len() > c.maxSize {
		oldest := c.ll.Back()
		if oldest != nil {
			c.ll.Remove(oldest)
			delete(c.items, oldest.Value.(*entry[K, V]).key)
		}
	}
}
