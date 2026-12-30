package search

import (
	"context"
	"fmt"
	"time"

	"github.com/shedrachokonofua/delphi/internal/db"
)

const (
	maxWaitMs     = 2000
	defaultWaitMs = 500
)

// resolveEffectiveModeTarget adjusts search mode and target cleanly for non-full storage classes.
//   - lexical_only / metadata: hybrid falls back to lexical; explicit semantic or similar_to returns ErrBadRequest.
//   - metadata: target is forced to records so passage tables are never queried.
func resolveEffectiveModeTarget(col *db.Collection, mode, target string, hasSimilarTo bool) (string, string, error) {
	if col == nil {
		return mode, target, nil
	}
	if !col.HasManagedVectors() {
		if hasSimilarTo {
			return "", "", fmt.Errorf("%w: similar_to requires storage_class=full (collection %s is %s)", ErrBadRequest, col.Name, col.EffectiveStorageClass())
		}
		if mode == "semantic" {
			return "", "", fmt.Errorf("%w: semantic search requires storage_class=full (collection %s is %s)", ErrBadRequest, col.Name, col.EffectiveStorageClass())
		}
		mode = "lexical"
	}
	if !col.HasPassages() {
		target = "records"
	}
	return mode, target, nil
}

// waitForWriteSeq polls readSeq with bounded exponential backoff (10ms..50ms) until current >= minWriteSeq,
// waitMs elapses, or ctx is canceled. waitMs is clamped to [0, 2000].
func waitForWriteSeq(
	ctx context.Context,
	minWriteSeq int64,
	waitMs int,
	readSeq func(context.Context) (int64, error),
) (currentSeq int64, waitedMs int, fresh bool) {
	if waitMs < 0 {
		waitMs = 0
	}
	if waitMs > maxWaitMs {
		waitMs = maxWaitMs
	}
	start := time.Now()
	seq, err := readSeq(ctx)
	if err == nil && seq >= minWriteSeq {
		return seq, int(time.Since(start).Milliseconds()), true
	}
	if waitMs == 0 {
		return seq, int(time.Since(start).Milliseconds()), err == nil && seq >= minWriteSeq
	}

	deadline := start.Add(time.Duration(waitMs) * time.Millisecond)
	backoff := 10 * time.Millisecond
	for {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return seq, int(time.Since(start).Milliseconds()), seq >= minWriteSeq
		}
		sleepDur := backoff
		if sleepDur > remaining {
			sleepDur = remaining
		}
		timer := time.NewTimer(sleepDur)
		select {
		case <-ctx.Done():
			timer.Stop()
			return seq, int(time.Since(start).Milliseconds()), seq >= minWriteSeq
		case <-timer.C:
		}
		if backoff < 50*time.Millisecond {
			backoff *= 2
			if backoff > 50*time.Millisecond {
				backoff = 50 * time.Millisecond
			}
		}
		if next, rerr := readSeq(ctx); rerr == nil {
			seq = next
			if seq >= minWriteSeq {
				return seq, int(time.Since(start).Milliseconds()), true
			}
		}
	}
}
