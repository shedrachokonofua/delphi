package search

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/shedrachokonofua/delphi/internal/db"
)

func TestResolveEffectiveModeTarget(t *testing.T) {
	lexCol := &db.Collection{Name: "lex", StorageClass: db.StorageClassLexicalOnly}
	mode, target, err := resolveEffectiveModeTarget(lexCol, "hybrid", "passages", false)
	if err != nil || mode != "lexical" || target != "passages" {
		t.Fatalf("lexical_only hybrid = (%q, %q, %v), want (lexical, passages, nil)", mode, target, err)
	}
	if _, _, err := resolveEffectiveModeTarget(lexCol, "semantic", "passages", false); !errors.Is(err, ErrBadRequest) {
		t.Fatalf("lexical_only semantic err = %v, want ErrBadRequest", err)
	}
	if _, _, err := resolveEffectiveModeTarget(lexCol, "hybrid", "passages", true); !errors.Is(err, ErrBadRequest) {
		t.Fatalf("lexical_only similar_to err = %v, want ErrBadRequest", err)
	}

	metaCol := &db.Collection{Name: "meta", StorageClass: db.StorageClassMetadata}
	mode, target, err = resolveEffectiveModeTarget(metaCol, "hybrid", "passages", false)
	if err != nil || mode != "lexical" || target != "records" {
		t.Fatalf("metadata hybrid = (%q, %q, %v), want (lexical, records, nil)", mode, target, err)
	}

	fullCol := &db.Collection{Name: "full", StorageClass: db.StorageClassFull}
	mode, target, err = resolveEffectiveModeTarget(fullCol, "hybrid", "passages", false)
	if err != nil || mode != "hybrid" || target != "passages" {
		t.Fatalf("full hybrid = (%q, %q, %v), want (hybrid, passages, nil)", mode, target, err)
	}
}

func TestWaitForWriteSeq(t *testing.T) {
	// Immediately fresh
	seq, _, fresh := waitForWriteSeq(context.Background(), 10, 100, func(context.Context) (int64, error) {
		return 12, nil
	})
	if !fresh || seq != 12 {
		t.Fatalf("expected immediate fresh seq=12, got seq=%d fresh=%v", seq, fresh)
	}

	// Becomes fresh on 3rd poll
	var calls atomic.Int32
	seq, _, fresh = waitForWriteSeq(context.Background(), 10, 500, func(context.Context) (int64, error) {
		n := calls.Add(1)
		if n < 3 {
			return 5, nil
		}
		return 10, nil
	})
	if !fresh || seq != 10 || calls.Load() != 3 {
		t.Fatalf("expected fresh on call 3, got seq=%d fresh=%v calls=%d", seq, fresh, calls.Load())
	}

	// wait_ms=0 checks once and returns stale
	calls.Store(0)
	seq, _, fresh = waitForWriteSeq(context.Background(), 10, 0, func(context.Context) (int64, error) {
		calls.Add(1)
		return 4, nil
	})
	if fresh || seq != 4 || calls.Load() != 1 {
		t.Fatalf("expected single stale check, got seq=%d fresh=%v calls=%d", seq, fresh, calls.Load())
	}

	// Timeout returns fresh=false
	seq, waited, fresh := waitForWriteSeq(context.Background(), 10, 25, func(context.Context) (int64, error) {
		return 2, nil
	})
	if fresh || seq != 2 || waited < 15 {
		t.Fatalf("expected timeout stale, got seq=%d waited=%dms fresh=%v", seq, waited, fresh)
	}

	// Respects context cancellation
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(15 * time.Millisecond)
		cancel()
	}()
	start := time.Now()
	_, _, fresh = waitForWriteSeq(ctx, 99, 2000, func(context.Context) (int64, error) {
		return 1, nil
	})
	if fresh || time.Since(start) > 500*time.Millisecond {
		t.Fatalf("expected quick exit on ctx cancel, got fresh=%v elapsed=%v", fresh, time.Since(start))
	}
}
