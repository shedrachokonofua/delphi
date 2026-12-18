package ingest

// Exhaustive explicit-state model checking of Delphi's JetStream apply path (INV-DELPHI-01..05 in
// extensions/pg_delphi/docs/invariants.md).
//
// The checker enumerates every source history up to a bound (records x operations x reconcile
// placement), derives exactly the messages pg_delphi publishes for it, and then explores every
// interleaving of at-least-once JetStream delivery: ingest messages in any order, duplicated, or
// (below a reconcile fence) lost; control messages serial with redelivery; reconcile pages applied
// one entry at a time, interleaved with concurrent ingest. Delphi's side applies the production
// decision functions from decision.go. Invariants are checked on every transition and in every
// terminal state.
//
//	go test ./internal/ingest -run Verification -v                 # fast bound (CI on every MR)
//	VERIFY_DEEP=1 go test ./internal/ingest -run Verification -v   # deep bound (nightly)

import (
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
)

type opKind uint8

const (
	opUpsert opKind = iota
	opDelete
	opFence
	opPage
	opCommit
)

type srcOp struct {
	kind    opKind
	ext     int8
	content uint8 // 1..: content values; equal values model an identical (no-op) re-write
}

type mKind uint8

const (
	mUpsert mKind = iota
	mDelete
	mOpen
	mPage
	mCommit
)

type pageEntry struct {
	ext     int8
	ver     int64
	content uint8
}

type msg struct {
	kind    mKind
	ext     int8
	ver     int64
	content uint8
	fence   int64
	entries []pageEntry
	allow   bool // commit: allow_mass_delete
}

type scenario struct {
	ops     []srcOp
	ingest  []msg
	control []msg
	final   map[int8]uint8 // source rows at the end (ext -> content)
	fence   int64          // 0 = no reconcile
	exts    int
}

// buildScenario plays a source history the way pg_delphi does: one global version sequence in commit
// order, nothing published for a no-op update or a delete of an absent row, and a fenced reconcile
// whose page lists the source state at page time with versions above the fence.
func buildScenario(ops []srcOp, exts int) scenario {
	sc := scenario{ops: ops, final: map[int8]uint8{}, exts: exts}
	var v int64
	for _, o := range ops {
		switch o.kind {
		case opUpsert:
			if c, ok := sc.final[o.ext]; ok && c == o.content {
				continue
			}
			v++
			sc.final[o.ext] = o.content
			sc.ingest = append(sc.ingest, msg{kind: mUpsert, ext: o.ext, ver: v, content: o.content})
		case opDelete:
			if _, ok := sc.final[o.ext]; !ok {
				continue
			}
			v++
			delete(sc.final, o.ext)
			sc.ingest = append(sc.ingest, msg{kind: mDelete, ext: o.ext, ver: v})
		case opFence:
			v++
			sc.fence = v
			sc.control = append(sc.control, msg{kind: mOpen, fence: v})
		case opPage:
			var es []pageEntry
			for e := int8(0); int(e) < exts; e++ {
				if c, ok := sc.final[e]; ok {
					v++
					es = append(es, pageEntry{ext: e, ver: v, content: c})
				}
			}
			sc.control = append(sc.control, msg{kind: mPage, entries: es})
		case opCommit:
			sc.control = append(sc.control, msg{kind: mCommit, allow: true})
		}
	}
	return sc
}

// ---- Delphi model state -----------------------------------------------------------------------------

const (
	maxExts   = 6
	maxIngest = 64
)

type mrec struct {
	exists, deleted bool
	ver             int64
	content         uint8
}

type mstate struct {
	recs      [maxExts]mrec
	floor     int64 // 0 = unset
	sessOpen  bool
	sessFence int64
	seen      uint8
	deliv     [maxIngest]uint8 // per ingest message: deliveries so far
	lost      uint64
	ctrlNext  uint8 // next control message
	ctrlRedel bool  // previous control message may still be redelivered once
	pageAt    uint8 // entries of the current page already applied (0 = not inside a page)
	inPage    bool
}

// key is a compact binary encoding of the state (the BFS visited set is keyed on it).
func (s *mstate) key() string {
	b := make([]byte, 0, 128)
	for _, r := range s.recs {
		f := byte(0)
		if r.exists {
			f |= 1
		}
		if r.deleted {
			f |= 2
		}
		b = append(b, f, r.content, byte(r.ver), byte(r.ver>>8))
	}
	b = append(b, byte(s.floor), byte(s.floor>>8), byte(s.sessFence), byte(s.sessFence>>8), s.seen, s.ctrlNext, s.pageAt)
	f := byte(0)
	if s.sessOpen {
		f |= 1
	}
	if s.ctrlRedel {
		f |= 2
	}
	if s.inPage {
		f |= 4
	}
	b = append(b, f)
	for i := 0; i < 8; i++ {
		b = append(b, byte(s.lost>>(8*i)))
	}
	b = append(b, s.deliv[:]...)
	return string(b)
}

func hashOf(content uint8) (string, string) { return fmt.Sprintf("c%d", content), "m" }

func (r mrec) state() RecordState {
	ch, mh := "", ""
	if r.exists && !r.deleted {
		ch, mh = hashOf(r.content)
	}
	return RecordState{Exists: r.exists, Version: r.ver, ContentHash: ch, MetaHash: mh, Deleted: r.deleted}
}

// pageRule lets the mutation check substitute a broken rule; production is DecidePageEntry plus the
// confirm step of confirmPageVersions.
type pageRule func(cur RecordState, ch, mh string) PageAction

type checker struct {
	sc       scenario
	maxDeliv uint8
	lossy    bool
	rule     pageRule
	confirm  bool // PageConfirm advances the version (production) or skips (mutation)
	states   int
	visited  map[string]bool
	trace    map[string]string // state -> step that reached it (for counterexamples)
	parent   map[string]string
}

type violation struct {
	what  string
	trace []string
}

func (c *checker) applyUpsert(s *mstate, ext int8, ver int64, content uint8, enforceFloor bool) error {
	if enforceFloor && FloorBlocks(ptr(s.floor), ver) {
		return nil
	}
	ch, mh := hashOf(content)
	switch DecideUpsert(s.recs[ext].state(), 0, ver, ch, mh) {
	case VerdictApply:
		s.recs[ext] = mrec{exists: true, ver: ver, content: content}
	case VerdictConflict:
		return fmt.Errorf("conflict: ext %d version %d offered with different content", ext, ver)
	}
	return nil
}

func ptr(v int64) *int64 {
	if v == 0 {
		return nil
	}
	return &v
}

func (c *checker) applyDelete(s *mstate, ext int8, ver int64) {
	cur := s.recs[ext].state()
	switch deleteRule(cur, ver) {
	case VerdictApply, VerdictInsertTombstone:
		s.recs[ext] = mrec{exists: true, deleted: true, ver: DeleteVersion(cur, &ver)}
	}
}

func (c *checker) applyPageEntry(s *mstate, e pageEntry) error {
	ch, mh := hashOf(e.content)
	cur := s.recs[e.ext].state()
	if c.rule(cur, ch, mh) == PageConfirm {
		if !c.confirm {
			s.seen |= 1 << e.ext
			return nil
		}
		// confirmPageVersions: atomic re-check of hashes, version only moves up.
		if cur.Exists && !cur.Deleted && cur.ContentHash == ch && cur.MetaHash == mh && cur.Version < e.ver {
			s.recs[e.ext].ver = e.ver
			s.seen |= 1 << e.ext
			return nil
		}
	}
	s.seen |= 1 << e.ext
	return c.applyUpsert(s, e.ext, e.ver, e.content, false)
}

func (c *checker) applyCommit(s *mstate, m msg) {
	var orphans, live int64
	for e := 0; e < c.sc.exts; e++ {
		r := s.recs[e].state()
		if r.Exists && !r.Deleted {
			live++
		}
		if IsReconcileOrphan(r, s.sessFence, s.seen&(1<<e) != 0) {
			orphans++
		}
	}
	if MassDeleteExceeded(orphans, live, 20, m.allow) {
		return // dead-lettered; session stays open
	}
	for e := 0; e < c.sc.exts; e++ {
		if IsReconcileOrphan(s.recs[e].state(), s.sessFence, s.seen&(1<<e) != 0) {
			s.recs[e] = mrec{exists: true, deleted: true, ver: s.sessFence}
		}
	}
	s.floor = RaiseFloor(ptr(s.floor), s.sessFence)
	s.sessOpen = false
}

func (c *checker) applyControl(s *mstate, m msg) error {
	switch m.kind {
	case mOpen:
		if !s.sessOpen || s.sessFence != m.fence {
			s.sessOpen, s.sessFence, s.seen = true, m.fence, 0
		}
	case mCommit:
		if s.sessOpen {
			c.applyCommit(s, m)
		}
	}
	return nil
}

// successors returns every state reachable in one step, labelled.
func (c *checker) successors(s mstate) ([]mstate, []string, error) {
	var out []mstate
	var labels []string
	sc := c.sc
	// Inside a page: the next entry may apply now (ingest may interleave between entries).
	if s.inPage {
		m := sc.control[s.ctrlNext-1]
		n := s
		if err := c.applyPageEntry(&n, m.entries[n.pageAt]); err != nil {
			return nil, nil, err
		}
		n.pageAt++
		if int(n.pageAt) == len(m.entries) {
			n.inPage, n.pageAt = false, 0
		}
		out, labels = append(out, n), append(labels, fmt.Sprintf("page entry ext=%d v=%d", m.entries[s.pageAt].ext, m.entries[s.pageAt].ver))
	} else if int(s.ctrlNext) < len(sc.control) {
		m := sc.control[s.ctrlNext]
		n := s
		n.ctrlNext++
		n.ctrlRedel = true
		if m.kind == mPage {
			if len(m.entries) > 0 {
				n.inPage, n.pageAt = true, 0
			}
		} else if err := c.applyControl(&n, m); err != nil {
			return nil, nil, err
		}
		out, labels = append(out, n), append(labels, fmt.Sprintf("control %d %s", s.ctrlNext, kindName(m.kind)))
	}
	// Redelivery of the last control message (its ack was lost). Pages are idempotent by seq and
	// digest in production, so only open and commit are worth replaying here.
	if !s.inPage && s.ctrlRedel && s.ctrlNext > 0 {
		m := sc.control[s.ctrlNext-1]
		if m.kind != mPage {
			n := s
			n.ctrlRedel = false
			if err := c.applyControl(&n, m); err != nil {
				return nil, nil, err
			}
			out, labels = append(out, n), append(labels, fmt.Sprintf("redeliver control %d %s", s.ctrlNext-1, kindName(m.kind)))
		}
	}
	for i, m := range sc.ingest {
		if s.lost&(1<<i) != 0 || s.deliv[i] >= c.maxDeliv {
			continue
		}
		n := s
		n.deliv[i]++
		var err error
		if m.kind == mUpsert {
			err = c.applyUpsert(&n, m.ext, m.ver, m.content, true)
		} else {
			c.applyDelete(&n, m.ext, m.ver)
		}
		if err != nil {
			return nil, nil, err
		}
		out, labels = append(out, n), append(labels, fmt.Sprintf("deliver %s ext=%d v=%d", kindName(m.kind), m.ext, m.ver))
		// Loss (DLQ / stream data loss) of a message the reconcile is responsible for repairing.
		if c.lossy && s.deliv[i] == 0 && sc.fence != 0 && m.ver < sc.fence {
			l := s
			l.lost |= 1 << i
			out, labels = append(out, l), append(labels, fmt.Sprintf("lose %s ext=%d v=%d", kindName(m.kind), m.ext, m.ver))
		}
	}
	return out, labels, nil
}

func kindName(k mKind) string { return [...]string{"upsert", "delete", "open", "page", "commit"}[k] }

func (c *checker) terminal(s mstate) bool {
	if s.inPage || int(s.ctrlNext) < len(c.sc.control) {
		return false
	}
	for i := range c.sc.ingest {
		if s.deliv[i] == 0 && s.lost&(1<<i) == 0 {
			return false
		}
	}
	return true
}

func (c *checker) converged(s mstate) string {
	for e := int8(0); int(e) < c.sc.exts; e++ {
		r := s.recs[e]
		want, ok := c.sc.final[e]
		switch {
		case ok && (!r.exists || r.deleted):
			return fmt.Sprintf("ext %d is live at the source (content %d) but absent/tombstoned in Delphi (v=%d)", e, want, r.ver)
		case ok && r.content != want:
			return fmt.Sprintf("ext %d: Delphi has content %d@v%d, source has %d", e, r.content, r.ver, want)
		case !ok && r.exists && !r.deleted:
			return fmt.Sprintf("ext %d deleted at the source but live in Delphi (content %d@v%d)", e, r.content, r.ver)
		}
	}
	return ""
}

func (c *checker) run() *violation {
	start := mstate{}
	c.visited = map[string]bool{start.key(): true}
	c.parent = map[string]string{}
	c.trace = map[string]string{}
	queue := []mstate{start}
	fail := func(s mstate, what string) *violation {
		var steps []string
		for k := s.key(); c.trace[k] != ""; k = c.parent[k] {
			steps = append(steps, c.trace[k])
		}
		slices.Reverse(steps)
		return &violation{what: what, trace: steps}
	}
	for len(queue) > 0 {
		s := queue[0]
		queue = queue[1:]
		c.states++
		if c.terminal(s) {
			// With loss, convergence is only owed once a reconcile has committed after the losses.
			if c.sc.fence == 0 || !s.sessOpen {
				if d := c.converged(s); d != "" {
					return fail(s, "not converged: "+d)
				}
			}
			continue
		}
		next, labels, err := c.successors(s)
		if err != nil {
			return fail(s, err.Error())
		}
		for i, n := range next {
			for e := 0; e < maxExts; e++ {
				if n.recs[e].ver < s.recs[e].ver {
					return fail(s, fmt.Sprintf("version of ext %d went backwards (%d -> %d) on %q", e, s.recs[e].ver, n.recs[e].ver, labels[i]))
				}
			}
			if n.floor < s.floor {
				return fail(s, "reconcile floor moved down")
			}
			k := n.key()
			if !c.visited[k] {
				c.visited[k] = true
				c.parent[k] = s.key()
				c.trace[k] = labels[i]
				queue = append(queue, n)
			}
		}
	}
	return nil
}

// ---- scenario enumeration ---------------------------------------------------------------------------

type bounds struct {
	exts, maxOps, contents int
	maxDeliv               uint8
}

func verificationBounds() bounds {
	if os.Getenv("VERIFY_DEEP") != "" {
		return bounds{exts: 2, maxOps: 4, contents: 2, maxDeliv: 2}
	}
	return bounds{exts: 2, maxOps: 3, contents: 2, maxDeliv: 2}
}

// enumerate yields every op script up to the bound, with an optional reconcile (fence, page, commit)
// inserted at every pair of positions: writes before the fence, between fence and page, and after.
func enumerate(b bounds, yield func(ops []srcOp)) {
	var basic []srcOp
	for e := int8(0); int(e) < b.exts; e++ {
		for c := uint8(1); int(c) <= b.contents; c++ {
			basic = append(basic, srcOp{kind: opUpsert, ext: e, content: c})
		}
		basic = append(basic, srcOp{kind: opDelete, ext: e})
	}
	var rec func(prefix []srcOp)
	rec = func(prefix []srcOp) {
		yield(prefix)
		n := len(prefix)
		for f := 0; f <= n; f++ {
			for p := f; p <= n; p++ {
				var ops []srcOp
				ops = append(ops, prefix[:f]...)
				ops = append(ops, srcOp{kind: opFence})
				ops = append(ops, prefix[f:p]...)
				ops = append(ops, srcOp{kind: opPage})
				ops = append(ops, prefix[p:]...)
				ops = append(ops, srcOp{kind: opCommit})
				yield(ops)
			}
		}
		if n == b.maxOps {
			return
		}
		for _, o := range basic {
			rec(append(slices.Clone(prefix), o))
		}
	}
	rec(nil)
}

func describe(ops []srcOp) string {
	var b strings.Builder
	for _, o := range ops {
		switch o.kind {
		case opUpsert:
			fmt.Fprintf(&b, "upsert(%d,%d) ", o.ext, o.content)
		case opDelete:
			fmt.Fprintf(&b, "delete(%d) ", o.ext)
		case opFence:
			b.WriteString("FENCE ")
		case opPage:
			b.WriteString("PAGE ")
		case opCommit:
			b.WriteString("COMMIT ")
		}
	}
	return b.String()
}

func productionRule(cur RecordState, ch, mh string) PageAction {
	return DecidePageEntry(cur, ch, mh, false)
}

func checkAll(t *testing.T, rule pageRule, confirm bool) (scenarios, states int, first *violation, firstOps string) {
	b := verificationBounds()
	enumerate(b, func(ops []srcOp) {
		if first != nil {
			return
		}
		sc := buildScenario(ops, b.exts)
		if len(sc.ingest) > maxIngest {
			return
		}
		for _, lossy := range []bool{false, true} {
			c := &checker{sc: sc, maxDeliv: b.maxDeliv, lossy: lossy, rule: rule, confirm: confirm}
			if v := c.run(); v != nil && first == nil {
				first, firstOps = v, describe(ops)
				if lossy {
					firstOps += "(with loss)"
				}
			}
			scenarios++
			states += c.states
		}
	})
	return
}

// TestVerificationExhaustiveApply: INV-DELPHI-01 (convergence), -02 (no regression), -03 (no
// resurrection), -04 (reconcile repairs loss), -05 (floor monotone) over every bounded history and
// every delivery interleaving.
func TestVerificationExhaustiveApply(t *testing.T) {
	scenarios, states, v, ops := checkAll(t, productionRule, true)
	if v != nil {
		t.Fatalf("counterexample for history [%s]\n%s\ntrace:\n  %s", ops, v.what, strings.Join(v.trace, "\n  "))
	}
	t.Logf("verified %d scenarios, %d states explored (bounds %+v)", scenarios, states, verificationBounds())
}

// TestVerificationMutationPageSkip proves the checker is strong enough to catch the bug the fenced
// reconcile originally had: confirming an identical page record without advancing its version lets
// an older in-flight message overwrite it before the commit, after which the raised floor blocks the
// newer message that would restore it.
func TestVerificationMutationPageSkip(t *testing.T) {
	_, _, v, ops := checkAll(t, productionRule, false)
	if v == nil {
		t.Fatal("mutation (page confirm without version advance) was not detected: the model checker is too weak")
	}
	t.Logf("mutation detected as expected on [%s]: %s\n  %s", ops, v.what, strings.Join(v.trace, "\n  "))
}

// TestVerificationMutationTombstone checks the checker also catches the original delete bug: a delete
// of an absent record acked without leaving a tombstone.
func TestVerificationMutationTombstone(t *testing.T) {
	b := verificationBounds()
	found := ""
	enumerate(b, func(ops []srcOp) {
		if found != "" {
			return
		}
		sc := buildScenario(ops, b.exts)
		if len(sc.ingest) > maxIngest {
			return
		}
		c := &mutTombstone{checker{sc: sc, maxDeliv: b.maxDeliv, rule: productionRule, confirm: true}}
		if v := c.run(); v != nil {
			found = describe(ops) + ": " + v.what
		}
	})
	if found == "" {
		t.Fatal("mutation (delete of absent record without tombstone) not detected")
	}
	t.Logf("mutation detected as expected: %s", found)
}

// mutTombstone replays the checker with the legacy delete rule (tombstoneAbsent=false).
type mutTombstone struct{ checker }

func (m *mutTombstone) run() *violation {
	orig := deleteRule
	deleteRule = func(cur RecordState, ver int64) Verdict { return DecideDelete(cur, 0, &ver, false) }
	defer func() { deleteRule = orig }()
	return m.checker.run()
}

var deleteRule = func(cur RecordState, ver int64) Verdict { return DecideDelete(cur, 0, &ver, true) }
