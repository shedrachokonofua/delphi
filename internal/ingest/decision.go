package ingest

// Pure fencing decisions shared by the database write paths and the verification harnesses
// (verification_test.go, docs/invariants.md). Every function here is total, side-effect free and
// cheap, so the exhaustive model checker and the property tests exercise exactly the rules
// production applies. Keep SQL in the callers; keep decisions here.

// RecordState is the fencing-relevant state of one stored record.
type RecordState struct {
	Exists      bool
	Epoch       int64
	Version     int64
	ContentHash string
	MetaHash    string
	Deleted     bool
}

// Verdict is the outcome of offering one producer message to a stored record.
type Verdict uint8

const (
	VerdictApply           Verdict = iota // write the incoming state
	VerdictStale                          // older than the stored state (or at/below the reconcile floor): ack, no write
	VerdictUnchanged                      // exact redelivery of the stored version: ack, no write
	VerdictConflict                       // same version, different content: producer bug, never applied
	VerdictNotFound                       // unversioned/legacy delete of an absent record
	VerdictInsertTombstone                // versioned delete of an absent record: write a tombstone
)

func (v Verdict) String() string {
	return [...]string{"apply", "stale", "unchanged", "conflict", "not_found", "insert_tombstone"}[v]
}

// FloorBlocks reports whether a fenced upsert is at or below the collection's reconcile floor. After a
// fenced reconcile commits, every state the producer had at or below the fence is already reflected
// (listed in a page with a newer version, or tombstoned), so such messages are history.
func FloorBlocks(floor *int64, version int64) bool {
	return floor != nil && version <= *floor
}

// DecideUpsert fences an upsert at (epoch, version) with the given hashes against the stored record.
func DecideUpsert(cur RecordState, epoch, version int64, contentHash, metaHash string) Verdict {
	if !cur.Exists {
		return VerdictApply
	}
	if cur.Epoch > epoch || (cur.Epoch == epoch && version < cur.Version) {
		return VerdictStale
	}
	if cur.Epoch == epoch && version == cur.Version {
		if cur.ContentHash == contentHash && cur.MetaHash == metaHash && !cur.Deleted {
			return VerdictUnchanged
		}
		return VerdictConflict
	}
	return VerdictApply
}

// DecideDelete fences a delete. version == nil is the legacy HTTP form (bump the stored version).
// tombstoneAbsent selects the reordered-delivery form used by the JetStream consumer: a delete that
// overtakes the upsert it supersedes leaves a versioned tombstone instead of a no-op.
func DecideDelete(cur RecordState, epoch int64, version *int64, tombstoneAbsent bool) Verdict {
	if !cur.Exists {
		if tombstoneAbsent && version != nil {
			return VerdictInsertTombstone
		}
		return VerdictNotFound
	}
	if version != nil && cur.Epoch == epoch && *version < cur.Version {
		return VerdictStale
	}
	return VerdictApply
}

// DeleteVersion is the version a delete writes.
func DeleteVersion(cur RecordState, version *int64) int64 {
	if version != nil {
		return *version
	}
	return cur.Version + 1
}

// PageAction is what a fenced reconcile page does with one listed record.
type PageAction uint8

const (
	PageUpsert  PageAction = iota // missing, tombstoned, different, or forced: full fenced upsert
	PageConfirm                   // identical content: advance the stored version to the page version, no rewrite
)

// DecidePageEntry compares a page record with the stored one. An identical record is still
// confirmed at the page version (> fence): otherwise an older in-flight message between the stored
// version and the fence could overwrite it before the commit, and the floor raised by the commit
// would then block the newer message that restores it.
func DecidePageEntry(cur RecordState, contentHash, metaHash string, force bool) PageAction {
	if !force && cur.Exists && !cur.Deleted && cur.ContentHash == contentHash && cur.MetaHash == metaHash {
		return PageConfirm
	}
	return PageUpsert
}

// IsReconcileOrphan mirrors the commit's SQL predicate: live, at or below the fence, never listed.
func IsReconcileOrphan(cur RecordState, fence int64, seen bool) bool {
	return cur.Exists && !cur.Deleted && cur.Version <= fence && !seen
}

// MassDeleteExceeded is the commit guard: deleting more than maxDeletePct percent of live records
// needs an explicit allowMassDelete.
func MassDeleteExceeded(orphans, live int64, maxDeletePct int, allowMassDelete bool) bool {
	return !allowMassDelete && live > 0 && orphans*100 > live*int64(maxDeletePct)
}

// RaiseFloor is the reconcile floor after a commit at fence: it never moves down.
func RaiseFloor(old *int64, fence int64) int64 {
	if old != nil && *old > fence {
		return *old
	}
	return fence
}
