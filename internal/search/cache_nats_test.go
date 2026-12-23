package search

import (
	"context"
	"errors"
	"fmt"
	"github.com/shedrachokonofua/delphi/internal/lru"
	"math"
	"net"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

type fakeKVEntry struct {
	jetstream.KeyValueEntry
	key string
	val []byte
}

func (e fakeKVEntry) Key() string   { return e.key }
func (e fakeKVEntry) Value() []byte { return e.val }

type fakeKV struct {
	jetstream.KeyValue
	mu      sync.RWMutex
	data    map[string][]byte
	failGet bool
	failPut bool
}

func newFakeKV() *fakeKV {
	return &fakeKV{data: map[string][]byte{}}
}

func (f *fakeKV) Get(_ context.Context, key string) (jetstream.KeyValueEntry, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	if f.failGet {
		return nil, errors.New("simulated nats outage")
	}
	v, ok := f.data[key]
	if !ok {
		return nil, jetstream.ErrKeyNotFound
	}
	cp := make([]byte, len(v))
	copy(cp, v)
	return fakeKVEntry{key: key, val: cp}, nil
}

func (f *fakeKV) Put(_ context.Context, key string, value []byte) (uint64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failPut {
		return 0, errors.New("simulated nats outage")
	}
	cp := make([]byte, len(value))
	copy(cp, value)
	f.data[key] = cp
	return 1, nil
}

func TestCacheKVPolicyFitsAccountQuota(t *testing.T) {
	if EmbedCacheKVMaxBytes <= 0 || RouteCacheKVMaxBytes <= 0 {
		t.Fatalf("unbounded L2 KV cache MaxBytes cannot be reserved against the account quota")
	}
	if need := int64(EmbedCacheKVMaxBytes + RouteCacheKVMaxBytes); need > DelphiAccountMemoryQuota {
		t.Fatalf("L2 KV caches reserve %d MiB at R1; DELPHI account memory quota is %d MiB (raise max_mem in aether events_nats.tf)",
			need/(1024*1024), DelphiAccountMemoryQuota/(1024*1024))
	}
}

func TestHashCacheKeyFormatAndSafety(t *testing.T) {
	rawA := ScopedCacheKey("scope-a", "qwen3-embed", "instruct text with spaces", "a/b/c")
	rawB := ScopedCacheKey("scope-b", "qwen3-embed", "instruct text with spaces", "a/b/c")
	hA := HashCacheKey(rawA)
	hB := HashCacheKey(rawB)
	if len(hA) != 64 || hA == hB {
		t.Fatalf("unexpected hashes: hA=%q hB=%q", hA, hB)
	}
	if strings.ContainsAny(hA, "\x00 /\\") {
		t.Fatalf("hash contains illegal NATS KV characters: %q", hA)
	}
}

func TestFloat32SliceCodecRoundtrip(t *testing.T) {
	vec := make([]float32, 1024)
	for i := range vec {
		vec[i] = float32(math.Sin(float64(i) * 0.13))
	}
	raw := encodeFloat32Slice(vec)
	if len(raw) != 4096 {
		t.Fatalf("expected 4096 bytes for 1024-dim float32, got %d", len(raw))
	}
	got, ok := decodeFloat32Slice(raw)
	if !ok || len(got) != len(vec) {
		t.Fatalf("decode failed: ok=%v len=%d", ok, len(got))
	}
	for i := range vec {
		if got[i] != vec[i] {
			t.Fatalf("mismatch at %d: got %v want %v", i, got[i], vec[i])
		}
	}
	if _, ok := decodeFloat32Slice(nil); ok {
		t.Fatalf("expected empty decode to fail")
	}
	if _, ok := decodeFloat32Slice([]byte{1, 2, 3}); ok {
		t.Fatalf("expected misaligned decode to fail")
	}
}

func TestNATSJetStreamL2CrossPodAndFailOpen(t *testing.T) {
	kv := newFakeKV()
	podA := newNATSJetStreamL2FromKV(kv, nil)
	podB := newNATSJetStreamL2FromKV(kv, nil)
	defer podB.Close()

	key := HashCacheKey(ScopedCacheKey("tenant-1", "m", "inst", "ripgrep regex"))
	vec := []float32{0.25, -0.5, 0.75, 1.0}
	podA.Set(key, encodeFloat32Slice(vec))
	podA.Close() // drains async put synchronously

	// Simulate podB with empty L1 reading warm entry written by podA
	raw, ok := podB.Get(context.Background(), key)
	if !ok {
		t.Fatalf("expected L2 cache hit on podB")
	}
	got, ok := decodeFloat32Slice(raw)
	if !ok || len(got) != 4 || got[0] != 0.25 || got[3] != 1.0 {
		t.Fatalf("unexpected decoded vector from L2: %+v ok=%v", got, ok)
	}

	// Simulate NATS outage -> must fail open cleanly (miss, never panic/error)
	kv.failGet = true
	if _, ok := podB.Get(context.Background(), key); ok {
		t.Fatalf("expected fail-open miss on simulated NATS error")
	}

	// Nil receiver safety
	var nilL2 *NATSJetStreamL2
	if _, ok := nilL2.Get(context.Background(), key); ok {
		t.Fatalf("expected miss on nil receiver")
	}
	nilL2.Set(key, []byte("x"))
	nilL2.Close()

	// Ensure deadline honored
	ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()
	kv.failGet = false
	_, _ = podB.Get(ctx, key)
}

func TestNATSJetStreamL2LiveServer(t *testing.T) {
	bin, err := exec.LookPath("nats-server")
	if err != nil {
		t.Skip("nats-server not found in PATH")
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()

	storeDir := t.TempDir()
	cmd := exec.Command(bin, "-js", "-a", "127.0.0.1", "-p", fmt.Sprintf("%d", port), "-sd", storeDir)
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	})

	url := fmt.Sprintf("nats://127.0.0.1:%d", port)
	var nc *nats.Conn
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		nc, err = nats.Connect(url, nats.Timeout(200*time.Millisecond))
		if err == nil {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if err != nil {
		t.Fatalf("connect live nats-server: %v", err)
	}
	defer nc.Close()

	ctx := context.Background()
	podA, err := NewNATSJetStreamL2(ctx, nc, "delphi_embed_cache", 2*time.Second, 16*1024*1024, 1, nil)
	if err != nil {
		t.Fatalf("NewNATSJetStreamL2 podA: %v", err)
	}
	podB, err := NewNATSJetStreamL2(ctx, nc, "delphi_embed_cache", 2*time.Second, 16*1024*1024, 1, nil)
	if err != nil {
		podA.Close()
		t.Fatalf("NewNATSJetStreamL2 podB: %v", err)
	}
	defer podB.Close()

	key := HashCacheKey(ScopedCacheKey("scope-1", "qwen3-embed", "inst", "ripgrep"))
	vec := make([]float32, 1024)
	for i := range vec {
		vec[i] = float32(i) * 0.001
	}
	podA.Set(key, encodeFloat32Slice(vec))
	podA.Close() // drains async put synchronously before podB reads

	// Measure real L2 GET latency across 50 warm reads
	const iters = 50
	t0 := time.Now()
	for i := 0; i < iters; i++ {
		raw, ok := podB.Get(ctx, key)
		if !ok {
			t.Fatalf("expected live JetStream KV L2 hit on iter %d", i)
		}
		got, ok := decodeFloat32Slice(raw)
		if !ok || len(got) != 1024 || got[500] != vec[500] {
			t.Fatalf("decoded mismatch from live JetStream KV")
		}
	}
	avgUs := float64(time.Since(t0).Microseconds()) / float64(iters)
	t.Logf("BENCH live NATS JetStream KV L2 GET (4KB 1024-dim float32, iters=%d): avg=%.0fus", iters, avgUs)

	// Verify native JetStream TTL expires entries automatically
	time.Sleep(2200 * time.Millisecond)
	if _, ok := podB.Get(ctx, key); ok {
		t.Fatalf("expected JetStream KV entry to expire after 2s TTL")
	}
}

func BenchmarkTTLLRUGet(b *testing.B) {
	c := lru.New[string, []float32](1024, 15*time.Minute)
	k := ScopedCacheKey("scope", "model", "instruct", "ripgrep regex")
	c.Set(k, make([]float32, 1024))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _ = c.Get(k)
	}
}

func BenchmarkHashCacheKey(b *testing.B) {
	raw := ScopedCacheKey("sha256-tenant", "qwen3-embedding:0.6b", "Retrieve relevant passages", "ripgrep regex multiline guide")
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = HashCacheKey(raw)
	}
}

func BenchmarkFloat32Codec1024(b *testing.B) {
	vec := make([]float32, 1024)
	for i := range vec {
		vec[i] = float32(i) * 0.001
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		raw := encodeFloat32Slice(vec)
		_, _ = decodeFloat32Slice(raw)
	}
}
