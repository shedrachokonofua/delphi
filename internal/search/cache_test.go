package search

import (
	"github.com/shedrachokonofua/delphi/internal/lru"
	"testing"
	"time"
)

func TestTTLLRUEvictionAndExpiry(t *testing.T) {
	c := lru.New[string, int](2, 50*time.Millisecond)
	c.Set("a", 1)
	c.Set("b", 2)
	if v, ok := c.Get("a"); !ok || v != 1 {
		t.Fatalf("expected hit a=1, got %v %v", v, ok)
	}
	// Adding "c" must evict "b" (least recently used), keeping "a".
	c.Set("c", 3)
	if _, ok := c.Get("b"); ok {
		t.Fatalf("expected b to be evicted")
	}
	if v, ok := c.Get("a"); !ok || v != 1 {
		t.Fatalf("expected a=1 retained, got %v %v", v, ok)
	}
	time.Sleep(60 * time.Millisecond)
	if _, ok := c.Get("a"); ok {
		t.Fatalf("expected a to expire after TTL")
	}
}

func TestScopedCacheKeyIsolation(t *testing.T) {
	kUnscoped := ScopedCacheKey("", "model", "instruct", "hello")
	kTenantA := ScopedCacheKey("sha256-tenant-a", "model", "instruct", "hello")
	kTenantB := ScopedCacheKey("sha256-tenant-b", "model", "instruct", "hello")
	if kUnscoped == kTenantA || kTenantA == kTenantB || kUnscoped == kTenantB {
		t.Fatalf("expected distinct scoped cache keys, got %q, %q, %q", kUnscoped, kTenantA, kTenantB)
	}
}
