package ingest

// Randomized long-history checks (pgregory.net/rapid) over the same model as verification_test.go:
// up to 6 records, 40 source operations, several reconciles, and one random delivery schedule per case
// with duplication, reordering, and loss below the last fence. rapid shrinks any failure to a minimal
// history and schedule and persists it under testdata/rapid/ for regression.
//
//	go test ./internal/ingest -run Property                              # 100 cases
//	go test ./internal/ingest -run Property -rapid.checks=20000          # deep (nightly)

import (
	"strings"
	"testing"

	"pgregory.net/rapid"
)

func genOps(t *rapid.T, exts int) []srcOp {
	n := rapid.IntRange(0, 40).Draw(t, "ops")
	var ops []srcOp
	for i := 0; i < n; i++ {
		switch rapid.IntRange(0, 9).Draw(t, "kind") {
		case 0:
			ops = append(ops, srcOp{kind: opFence})
			// writes may land between fence and page, and between page and commit
			for j := rapid.IntRange(0, 2).Draw(t, "mid"); j > 0; j-- {
				ops = append(ops, genWrite(t, exts))
			}
			ops = append(ops, srcOp{kind: opPage})
			for j := rapid.IntRange(0, 2).Draw(t, "post"); j > 0; j-- {
				ops = append(ops, genWrite(t, exts))
			}
			ops = append(ops, srcOp{kind: opCommit})
		default:
			ops = append(ops, genWrite(t, exts))
		}
	}
	return ops
}

func genWrite(t *rapid.T, exts int) srcOp {
	e := int8(rapid.IntRange(0, exts-1).Draw(t, "ext"))
	if rapid.IntRange(0, 3).Draw(t, "del") == 0 {
		return srcOp{kind: opDelete, ext: e}
	}
	return srcOp{kind: opUpsert, ext: e, content: uint8(rapid.IntRange(1, 3).Draw(t, "content"))}
}

// TestPropertyRandomSchedules walks one random path through the delivery state space per case and
// checks the same invariants as the exhaustive checker, with longer histories than BFS can afford.
func TestPropertyRandomSchedules(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		exts := rapid.IntRange(1, maxExts).Draw(t, "exts")
		sc := buildScenario(genOps(t, exts), exts)
		if len(sc.ingest) > maxIngest {
			t.Skip("history too long for the state encoding")
		}
		c := &checker{sc: sc, maxDeliv: 3, lossy: rapid.Bool().Draw(t, "lossy"), rule: productionRule, confirm: true}
		var s mstate
		var path []string
		for steps := 0; !c.terminal(s); steps++ {
			next, labels, err := c.successors(s)
			if err != nil {
				t.Fatalf("%v\npath:\n  %s", err, strings.Join(path, "\n  "))
			}
			if len(next) == 0 {
				t.Fatalf("stuck in a non-terminal state\npath:\n  %s", strings.Join(path, "\n  "))
			}
			i := rapid.IntRange(0, len(next)-1).Draw(t, "step")
			for e := range s.recs {
				if next[i].recs[e].ver < s.recs[e].ver {
					t.Fatalf("version regression on %q", labels[i])
				}
			}
			if next[i].floor < s.floor {
				t.Fatalf("floor regression on %q", labels[i])
			}
			s = next[i]
			path = append(path, labels[i])
		}
		if c.sc.fence == 0 || !s.sessOpen {
			if d := c.converged(s); d != "" {
				t.Fatalf("not converged: %s\nhistory: %s\npath:\n  %s", d, describe(sc.ops), strings.Join(path, "\n  "))
			}
		}
	})
}

// TestPropertyDecisionLaws checks algebraic laws of the decision functions on arbitrary inputs.
func TestPropertyDecisionLaws(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		cur := RecordState{
			Exists:      rapid.Bool().Draw(t, "exists"),
			Epoch:       rapid.Int64Range(0, 3).Draw(t, "epoch"),
			Version:     rapid.Int64Range(0, 1<<40).Draw(t, "version"),
			ContentHash: rapid.SampledFrom([]string{"a", "b"}).Draw(t, "ch"),
			MetaHash:    rapid.SampledFrom([]string{"x", "y"}).Draw(t, "mh"),
			Deleted:     rapid.Bool().Draw(t, "deleted"),
		}
		epoch := rapid.Int64Range(0, 3).Draw(t, "in_epoch")
		v := rapid.Int64Range(0, 1<<40).Draw(t, "in_version")
		ch := rapid.SampledFrom([]string{"a", "b"}).Draw(t, "in_ch")
		mh := rapid.SampledFrom([]string{"x", "y"}).Draw(t, "in_mh")

		d := DecideUpsert(cur, epoch, v, ch, mh)
		if cur.Exists && cur.Epoch == epoch && v < cur.Version && d != VerdictStale {
			t.Fatalf("older version not stale: %v", d)
		}
		if d == VerdictApply && cur.Exists && cur.Epoch == epoch && v <= cur.Version {
			t.Fatalf("applied a version that does not advance: cur %d in %d", cur.Version, v)
		}
		if d == VerdictUnchanged && !(cur.Version == v && cur.ContentHash == ch && cur.MetaHash == mh && !cur.Deleted) {
			t.Fatal("unchanged for a different state")
		}
		// Idempotence: applying, then re-offering the same message, is a no-op.
		if d == VerdictApply {
			after := RecordState{Exists: true, Epoch: epoch, Version: v, ContentHash: ch, MetaHash: mh}
			if again := DecideUpsert(after, epoch, v, ch, mh); again != VerdictUnchanged {
				t.Fatalf("redelivery after apply is %v, want unchanged", again)
			}
		}
		// A versioned delete never loses to an older upsert afterwards.
		if dv := DecideDelete(cur, epoch, &v, true); dv == VerdictApply || dv == VerdictInsertTombstone {
			tomb := RecordState{Exists: true, Epoch: epoch, Version: DeleteVersion(cur, &v), Deleted: true}
			older := v - 1 - rapid.Int64Range(0, 100).Draw(t, "older")
			if DecideUpsert(tomb, epoch, older, ch, mh) != VerdictStale {
				t.Fatal("older upsert resurrected a tombstone")
			}
		}
		// Floor and guard laws.
		var floor *int64
		if rapid.Bool().Draw(t, "has_floor") {
			f := rapid.Int64Range(0, 1<<40).Draw(t, "floor")
			floor = &f
		}
		fence := rapid.Int64Range(0, 1<<40).Draw(t, "fence")
		nf := RaiseFloor(floor, fence)
		if nf < fence || (floor != nil && nf < *floor) {
			t.Fatal("floor moved down")
		}
		if FloorBlocks(&nf, nf+1) || !FloorBlocks(&nf, nf) || !FloorBlocks(&nf, fence) {
			t.Fatal("floor boundary")
		}
		live := rapid.Int64Range(0, 1000).Draw(t, "live")
		orph := rapid.Int64Range(0, live).Draw(t, "orphans")
		pct := rapid.IntRange(0, 100).Draw(t, "pct")
		if MassDeleteExceeded(orph, live, pct, true) {
			t.Fatal("allow_mass_delete must bypass the guard")
		}
		if MassDeleteExceeded(0, live, pct, false) {
			t.Fatal("no orphans can never trip the guard")
		}
	})
}
