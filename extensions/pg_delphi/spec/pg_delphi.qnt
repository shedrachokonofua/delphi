// pg_delphi + Delphi end-to-end protocol (INV-PGD-01..04 in docs/invariants.md).
//
// Source side: concurrent writer transactions with row locks, the trigger taking nextval while it
// holds the row lock, a backfill that locks FOR SHARE before taking its version, and a fenced
// reconcile that waits out transactions in flight at the fence. Transport: JetStream at-least-once,
// ingest unordered and duplicated, control serial. Delphi: the fencing rules of
// internal/ingest/decision.go.
//
//   quint run  spec/pg_delphi.qnt --main=pg_delphi --invariant=safety --max-steps=60 --max-samples=20000
//   quint run  spec/pg_delphi.qnt --main=pg_delphi_nowait --invariant=safety   # must find a violation
//   quint verify spec/pg_delphi.qnt --main=pg_delphi --invariant=safety --max-steps=14   # Apalache (nightly)
module protocol {
  const WAIT_FOR_INFLIGHT: bool   // reconcile waits for transactions in flight at its fence
  const LOCK_BEFORE_VERSION: bool // trigger/backfill take nextval while holding the row lock

  pure val KEYS = Set("a", "b")
  pure val CONTENTS = Set(1, 2)
  pure val TXS = Set("t1", "t2")
  pure val NONE = 0                       // content 0 = row absent

  type Msg = { kind: str, key: str, ver: int, content: int }   // kind: "upsert" | "delete"
  type Stored = { ver: int, content: int, deleted: bool, exists: bool }
  type Tx = { phase: str, key: str, content: int, ver: int }    // phase: idle | locked | versioned

  // ---- source (Postgres) --------------------------------------------------------------------------
  var table: str -> int                   // committed row content (0 = absent)
  var xlock: str -> str                   // exclusive row lock holder ("" = none)
  var slock: str -> bool                  // FOR SHARE held by the backfill/reconcile scan
  var seq: int                            // delphi.version_seq
  var txs: str -> Tx
  // ---- transport ------------------------------------------------------------------------------------
  var ingest: Set[Msg]                    // published after COMMIT; may be delivered any number of times
  var control: List[{ kind: str, fence: int, entries: Set[Msg] }]
  // ---- reconcile (procedure state) ------------------------------------------------------------------
  var rphase: str                         // idle | waiting | scanned | done
  var rfence: int
  var rinflight: Set[str]                 // transactions in flight when the fence was taken
  var rentries: Set[Msg]
  // ---- Delphi ---------------------------------------------------------------------------------------
  var recs: str -> Stored
  var floor: int
  var cnext: int                          // next control message
  var sessFence: int
  var seen: Set[str]

  pure def stale(r: Stored, v: int): bool = r.exists and v < r.ver

  action init = all {
    table' = KEYS.mapBy(_ => NONE), xlock' = KEYS.mapBy(_ => ""), slock' = KEYS.mapBy(_ => false),
    seq' = 1, txs' = TXS.mapBy(_ => { phase: "idle", key: "", content: 0, ver: 0 }),
    ingest' = Set(), control' = List(),
    rphase' = "idle", rfence' = 0, rinflight' = Set(), rentries' = Set(),
    recs' = KEYS.mapBy(_ => { ver: 0, content: 0, deleted: false, exists: false }),
    floor' = 0, cnext' = 0, sessFence' = 0, seen' = Set(),
  }

  // A writer locks a row (UPDATE/INSERT/DELETE). With LOCK_BEFORE_VERSION the trigger's nextval happens
  // here, under the lock; the mutation takes it at BEGIN instead (before waiting for the lock).
  action txLock(t: str, k: str, c: int): bool = all {
    txs.get(t).phase == "idle", xlock.get(k) == "", not(slock.get(k)),
    xlock' = xlock.set(k, t),
    if (LOCK_BEFORE_VERSION)
      all { txs' = txs.set(t, { phase: "versioned", key: k, content: c, ver: seq }), seq' = seq + 1 }
    else
      all { txs' = txs.set(t, { phase: "versioned", key: k, content: c, ver: txs.get(t).ver }), seq' = seq },
    table' = table, slock' = slock, ingest' = ingest, control' = control,
    rphase' = rphase, rfence' = rfence, rinflight' = rinflight, rentries' = rentries,
    recs' = recs, floor' = floor, cnext' = cnext, sessFence' = sessFence, seen' = seen,
  }

  // Mutation only: version taken at BEGIN, before the row lock is granted.
  action txBeginEarlyVersion(t: str): bool = all {
    not(LOCK_BEFORE_VERSION), txs.get(t).phase == "idle", txs.get(t).ver == 0,
    txs' = txs.set(t, { ...txs.get(t), ver: seq }), seq' = seq + 1,
    table' = table, xlock' = xlock, slock' = slock, ingest' = ingest, control' = control,
    rphase' = rphase, rfence' = rfence, rinflight' = rinflight, rentries' = rentries,
    recs' = recs, floor' = floor, cnext' = cnext, sessFence' = sessFence, seen' = seen,
  }

  // COMMIT: the row changes and the trigger's message is published (no message for a no-op write).
  action txCommit(t: str): bool = {
    val x = txs.get(t)
    val old = table.get(x.key)
    all {
      x.phase == "versioned", x.ver > 0,
      table' = table.set(x.key, x.content),
      ingest' = if (old == x.content) ingest
                else if (x.content == NONE) ingest.union(Set({ kind: "delete", key: x.key, ver: x.ver, content: NONE }))
                else ingest.union(Set({ kind: "upsert", key: x.key, ver: x.ver, content: x.content })),
      xlock' = xlock.set(x.key, ""),
      txs' = txs.set(t, { phase: "idle", key: "", content: 0, ver: 0 }),
      seq' = seq, slock' = slock, control' = control,
      rphase' = rphase, rfence' = rfence, rinflight' = rinflight, rentries' = rentries,
      recs' = recs, floor' = floor, cnext' = cnext, sessFence' = sessFence, seen' = seen,
    }
  }

  action txAbort(t: str): bool = all {
    txs.get(t).phase == "versioned",
    xlock' = xlock.set(txs.get(t).key, ""),
    txs' = txs.set(t, { phase: "idle", key: "", content: 0, ver: 0 }),
    table' = table, seq' = seq, slock' = slock, ingest' = ingest, control' = control,
    rphase' = rphase, rfence' = rfence, rinflight' = rinflight, rentries' = rentries,
    recs' = recs, floor' = floor, cnext' = cnext, sessFence' = sessFence, seen' = seen,
  }

  // ---- fenced reconcile (CALL delphi.reconcile) -------------------------------------------------------
  action rFence: bool = all {
    rphase == "idle",
    rfence' = seq, seq' = seq + 1,
    rinflight' = TXS.filter(t => txs.get(t).phase != "idle"),
    rphase' = "waiting",
    control' = control.append({ kind: "open", fence: seq, entries: Set() }),
    table' = table, xlock' = xlock, slock' = slock, txs' = txs, ingest' = ingest, rentries' = rentries,
    recs' = recs, floor' = floor, cnext' = cnext, sessFence' = sessFence, seen' = seen,
  }

  // Scan + page in one step: FOR SHARE on every in-scope row (blocked by writers holding row locks),
  // then versions above the fence. Requires the in-flight set to have drained when WAIT is on.
  action rScan: bool = {
    val live = KEYS.filter(k => table.get(k) != NONE).fold(List(), (l, k) => l.append(k))
    all {
      rphase == "waiting",
      not(WAIT_FOR_INFLIGHT) or rinflight.forall(t => txs.get(t).phase == "idle"),
      KEYS.forall(k => table.get(k) == NONE or xlock.get(k) == ""),
      val entries = live.indices().map(i => { kind: "upsert", key: live[i], ver: seq + i, content: table.get(live[i]) })
      all {
        seq' = seq + live.length(),
        control' = control.append({ kind: "page", fence: rfence, entries: entries })
                          .append({ kind: "commit", fence: rfence, entries: Set() }),
        rentries' = entries,
      },
      rphase' = "done",
      table' = table, xlock' = xlock, slock' = slock, txs' = txs, ingest' = ingest,
      rfence' = rfence, rinflight' = rinflight,
      recs' = recs, floor' = floor, cnext' = cnext, sessFence' = sessFence, seen' = seen,
    }
  }

  // ---- Delphi -----------------------------------------------------------------------------------------
  pure def applyUpsert(r: Stored, m: Msg, fl: int, enforceFloor: bool): Stored =
    if (enforceFloor and m.ver <= fl) r
    else if (stale(r, m.ver) or (r.exists and m.ver == r.ver)) r
    else { ver: m.ver, content: m.content, deleted: false, exists: true }

  pure def applyDelete(r: Stored, m: Msg): Stored =
    if (stale(r, m.ver)) r else { ver: m.ver, content: NONE, deleted: true, exists: true }

  // Any published ingest message, any number of times, in any order.
  action deliver(m: Msg): bool = all {
    ingest.contains(m),
    recs' = recs.set(m.key, if (m.kind == "upsert") applyUpsert(recs.get(m.key), m, floor, true) else applyDelete(recs.get(m.key), m)),
    table' = table, xlock' = xlock, slock' = slock, seq' = seq, txs' = txs, ingest' = ingest, control' = control,
    rphase' = rphase, rfence' = rfence, rinflight' = rinflight, rentries' = rentries,
    floor' = floor, cnext' = cnext, sessFence' = sessFence, seen' = seen,
  }

  pure def pageApply(r: Stored, e: Msg): Stored =
    if (r.exists and not(r.deleted) and r.content == e.content)
      (if (r.ver < e.ver) { ...r, ver: e.ver } else r)   // PageConfirm
    else applyUpsert(r, e, 0, false)

  action consumeControl: bool = {
    val c = control[cnext]
    all {
      cnext < control.length(),
      cnext' = cnext + 1,
      if (c.kind == "open") all { sessFence' = c.fence, seen' = Set(), recs' = recs, floor' = floor }
      else if (c.kind == "page") all {
        recs' = KEYS.mapBy(k => c.entries.fold(recs.get(k), (r, e) => if (e.key == k) pageApply(r, e) else r)),
        seen' = seen.union(c.entries.map(e => e.key)), sessFence' = sessFence, floor' = floor,
      }
      else all {   // commit (allow_mass_delete: guard is checked by the Go model)
        recs' = KEYS.mapBy(k => {
          val r = recs.get(k)
          if (r.exists and not(r.deleted) and r.ver <= sessFence and not(seen.contains(k)))
            { ver: sessFence, content: NONE, deleted: true, exists: true } else r
        }),
        floor' = if (sessFence > floor) sessFence else floor,
        seen' = seen, sessFence' = sessFence,
      },
      table' = table, xlock' = xlock, slock' = slock, seq' = seq, txs' = txs, ingest' = ingest, control' = control,
      rphase' = rphase, rfence' = rfence, rinflight' = rinflight, rentries' = rentries,
    }
  }

  action step = any {
    nondet t = oneOf(TXS)
    nondet k = oneOf(KEYS)
    nondet c = oneOf(CONTENTS.union(Set(NONE)))
    any { txLock(t, k, c), txBeginEarlyVersion(t), txCommit(t), txAbort(t) },
    rFence,
    rScan,
    nondet m = oneOf(if (ingest.size() > 0) ingest else Set({ kind: "none", key: "a", ver: 0, content: 0 }))
    deliver(m),
    consumeControl,
  }

  // ---- properties -------------------------------------------------------------------------------------
  // INV-PGD-01: version order is commit order. For every row, the largest version published for it is
  // the row's current committed state (an upsert of its content, or a delete if it is gone).
  val versionOrder = KEYS.forall(k => {
    val ms = ingest.filter(m => m.key == k)
    ms.size() == 0 or ms.exists(top => and {
      ms.forall(m => m.ver <= top.ver),
      if (top.kind == "delete") table.get(k) == NONE else top.content == table.get(k),
    })
  })

  // Quiescence: no transaction open, every published message applied at its latest, control drained.
  val quiescent = and {
    TXS.forall(t => txs.get(t).phase == "idle"),
    cnext == control.length(),
    rphase != "waiting",
    ingest.forall(m => recs.get(m.key).ver >= m.ver or (m.kind == "upsert" and m.ver <= floor)),
  }

  // INV-PGD-02: at quiescence Delphi equals the source.
  val converged = KEYS.forall(k => {
    val r = recs.get(k)
    if (table.get(k) == NONE) (not(r.exists) or r.deleted) else (r.exists and not(r.deleted) and r.content == table.get(k))
  })

  // INV-PGD-03: Delphi never holds a version above the sequence (nothing invented).
  val noInvention = KEYS.forall(k => recs.get(k).ver < seq)

  // Every ingest message applied in its latest form, or quiescence is not reached yet; convergence
  // is owed exactly when every published message has been applied once more after its last effect.
  val allDelivered = ingest.forall(m => {
    val r = recs.get(m.key)
    r.ver > m.ver or (r.ver == m.ver) or (m.kind == "upsert" and m.ver <= floor)
  })

  // Witnesses (non-vacuity): runs must reach these, or the safety check proves little.
  val reconciledQuiescent = and { rphase == "done", quiescent, allDelivered, ingest.size() >= 2 }
  val reconcileRepairedSomething = and { rphase == "done", cnext == control.length(), floor > 0,
    KEYS.exists(k => recs.get(k).deleted and recs.get(k).ver == sessFence) }

  val safety = and {
    versionOrder,
    noInvention,
    (quiescent and allDelivered) implies converged,
  }
}

module pg_delphi {
  import protocol(WAIT_FOR_INFLIGHT = true, LOCK_BEFORE_VERSION = true).*
}

// Mutation: reconcile without waiting for transactions in flight at the fence. Must violate safety.
module pg_delphi_nowait {
  import protocol(WAIT_FOR_INFLIGHT = false, LOCK_BEFORE_VERSION = true).*
}

// Mutation: version taken before the row lock. Must violate safety.
module pg_delphi_early_version {
  import protocol(WAIT_FOR_INFLIGHT = true, LOCK_BEFORE_VERSION = false).*
}
