# protodb consumption asks — plan

Source: the closed docs/issues entries single-open-enforcement,
consumer-tree-enumeration and tree-config-readback (recovery:
`git log --all -- docs/issues/<name>.md`) and the open ones,
consumer-health-signal-contract.md and consumer-crash-fault-seam.md
(the engine-side entries protodb's consumption contract filed), plus
the engine-derived clone verb.
Each chunk is one change set: Spec-first, the loop, DST gate, perf
pair + profile slot where a production path moves. Dependency order:
2 precedes 3 (which reuses 2.2's process-crash arm) and 9; 3–8 are
otherwise independent; 10 runs ahead of 5.

- [x] 1. `stipulator check` green: the fleet-sweep reds diagnosed per
      requirement (stale pins re-consented with every bound body
      read, never blanket), every violation row dispositioned; the
      witness classification the sweep also flagged is chunk 7's.
      Folds check-red-fleet-sweep and check-stale-pins-fleet-sweep by
      their own trigger.
- [ ] 2. DST disk-fault axes, defect first:
  - [x] 2.1 triage gate.
  - [x] 2.2 the demonstrations, two schedules, each landing as a pin
        whatever its verdict: (a) anchored — Updates published
        unsynced, FailWriteback, a Checkpoint that fails,
        HealWriteback, a Checkpoint that succeeds, CrashHost, reopen;
        a recovered meta naming pages that never reached the platter
        demonstrates the fault. (b) every-commit — a data barrier
        that succeeds, a slot barrier that fails, Abort, then a
        same-boot reopen (Close+Open, and a process-crash variant —
        this introduces the DST tier's process-crash arm) that adopts the page-cached slot as durable, a further commit
        over units that state frees, CrashHost, reopen; recovery on
        an overwritten older state demonstrates the fault.
  - [x] 2.3 the fix, if demonstrated: Diagnosis over the schedules;
        candidates enumerated on correctness, robustness, efficiency,
        quality — fail closed after a failed barrier (refuse
        Checkpoint and Update until reopen), re-dirty every unit
        written since the last successful barrier before the next
        one (one mechanism also covering Commit's window-page skip on
        retry, whose documented retry contract is unsound under a
        dropped writeback), or fail the anchor alone while
        publication continues — under the constraint that a same-boot
        reopen inherits the page cache and is not a clean restart
        point; the chosen one landed through the loop with the
        schedules as regression pins. REQ-format-crash-model's
        rationale amended for the failed-barrier case (a meta in the
        page cache is not an early commit).
  - [x] 2.4 the remaining axes: crash schedules composed with FailDisk
        / FailFile / LimitDisk / SlowDisk / CorruptFile under both
        sync modes and both crash policies. Harness cap stated:
        LimitDisk charges logical bytes and never fails a write into
        a hole, and windows are compiled out under the dst tag, so it
        cannot reach the slab path's ENOSPC (raised upstream to godst
        at the chunk; the edge itself is pinned in chunk 5 through
        the vfs seam). The Commit comment claiming space failures
        surface at the grow is corrected (the grow is sparse; the
        disk refuses at a window's fallocate, a slab pwrite, or the
        data barrier on delalloc filesystems); the data-barrier
        failure arm of every-commit mode demonstrated and its verdict
        pinned (the claim under test: no durable meta names an
        unsynced page), a fault routing to 2.3.
- [x] 3. Single-open refusal: a root requirement that Open refuses,
      with a typed error, while another open of the store file is
      live in any process — held for the open's lifetime, released by
      Close and by process death; the overview's non-goal reworded to
      "no cross-process sharing; open-time exclusion only". The lock
      kind is contract (an exclusive advisory lock of the flock kind
      on the store file, no sidecar — observable by other tools); an
      Open that cannot take the lock for any reason refuses. Same-
      process and cross-process refusal tests; a schedule on 2.2's
      process-crash arm (a crashed process's lock releases, the
      restart reopens).
- [x] 4. Tree enumeration: a root requirement that a transaction can
      enumerate, in byte order, the consumer-openable tree names in a
      name range, from the same state its reads observe — its own
      creates and drops included under both registry modes (serial
      and deferred parallel-apply). Shape decided by enumeration at
      the chunk (bounded `[lo, hi)` range over the registry cursor as
      the candidate that serves a span walk in O(matching trees);
      total scan; seekable cursor) on every transaction kind; the
      maintenance loop's private walk collapses onto it. The handle
      reads its persisted config back (`(*Tree).Config()`, the record
      as persisted, which is the creation-normalized form — defaults
      filled at CreateTree, never the caller's zero values), so a
      consumer's declared width and the tree's agree by check, not by
      discipline. The
      history-store spec's reserved-name clause promotes whole, since
      enumeration is the first code resting on the namespace:
      CreateTree refuses names carrying the `0x00` byte, Tree refuses
      direct access to a reserved-form name, and Open fails on a
      non-paired reserved-form record. Public-surface break flagged
      (names containing `0x00` are refused; no consumer uses one).
- [ ] 5. The Stats contract frozen: write pressure in concurrency.md
      (WriteBacklog and a new WriteWaiters, both instantaneous at the
      call, never monotonic; the saturation edge is a caller blocked
      on queue admission, and the engine's own response to
      saturation is to block the sender); the reclaim backlog in
      reclamation.md (ReclaimBacklogUnits at the last published state,
      pin-blocked included; its hard edges are the frontier's growth
      refused by the disk (ENOSPC at a window's fallocate, a slab
      pwrite, or the data barrier) and by MaxSize — both named, their
      typing decided at the chunk, the disk edge pinned through the
      vfs seam — and its engine-side response is the maintenance loop's objectives; consumer-side
      levers are pin cadence, churn pacing, loop sizing). The other
      comment-only contracts join the same freeze (folds three
      spec-tier bullets of consolidation-candidates.md): the reuse
      counter's served-not-acquired denomination, the
      write-attribution decomposition, and the read-only refusal of
      a View closure's writes. Stats doc restated from the spec;
      deterministic tests per clause; box pair for the Update-path
      counter.
- [ ] 6. Clone — the physical backup verb: a consistent copy of a
      LIVE store is producible only by the engine (copy-on-write
      reuse overwrites units in place while the meta slots advance;
      an external copy is sound only of a closed store). Root
      requirement: from any pinned state, write a fresh store file
      that opens to exactly that state or fails, never torn, under
      the full commit protocol (data barrier, meta, barrier,
      directory sync), every unit the pinned root's registry reaches
      by the complete structural walk, per-tree config carried over.
      The clone's persisted shape (relocated-compact versus verbatim
      unit ids with holes; the retirement-history and frontier the
      clone opens with) is decided by enumeration at the chunk and
      specced where it is observable (file-format.md / reclamation.md).
      Crash schedule on chunk 2's axes (source untouched; destination
      unopenable or complete); scrub verifies a clone. Perf slot:
      clone cost versus live pages, and source-side space growth
      under the clone's lagging pin.
- [ ] 7. The witness pass (docs/issues/witness-pass.md): every gapped
      requirement walked once — the existing suite bound where it
      witnesses the clause (bodies read), property drivers or analyzer
      proofs landed for property-class kinds where the for-all claim
      is checkable, attested downgrades recorded where example
      anchors demonstrably suffice, gaps retracted or re-reasoned
      with a checkable trigger; `stipulator check` green with no
      false gap reason left.
- [ ] 8. Race-build handle allocation (docs/issues/handle-reuse-
      poisoning-window.md): under the race build tag every reuse site
      allocates fresh — `allocHandle`, `allocTree`, runView's pool
      take, the serial write transaction every unscoped Update
      shares, and the parallel-apply group transaction, which today
      stays live across a group's closures and releases only after
      the group (per-closure allocation or per-closure release under
      race) — so a handle retained past its closure panics on every
      use where tests run; production keeps the pooling. A retained-handle test
      that asserts the panic survives a later closure under race, and
      the bounded window without it; the race-tagged root suite runs
      in the chunk's gate.
- [ ] 9. The consumer simulation contract + close-out: the spec states
      that a consumer's simulation drives the real engine through the
      host-level machinery with no engine hooks — what it may assume
      over the durable image (REQ-core-recovery, the anchored bound),
      under injected faults (chunk 2's fault-response contract), over
      a clone (chunk 6), and over an offline copy of a closed store;
      the build-tag pattern documented for consumers. Plan
      close-out for the plan's own residue: consolidation scan, the
      crash-seam issue promoted then deleted (each earlier chunk's
      close-out deletes its own issue), every chunk-numbered `Lands:`
      retargeted, plan deleted.
- [ ] 10. The consolidation ledger's code collapses landed, each its
      own change set through the loop (docs/issues/
      consolidation-candidates.md, Code collapses): the registry
      surface (one layout mapping, one registry walk, one served
      record, a one-pass record walk, one registry construction, the
      reach walk's own run length, the entry-built tree); the tree
      writer (one weighted-median pivot, the run searches and the
      branch split's feasibility bisection on the standard search,
      the two-run merges and the chain drain's ordered merge on one
      primitive, the spill's tail append (measured first),
      kindOfType's unknown-type policy, the
      behind-cursor refusal's single encoding); the branch layouts
      (the foreign-page guard predicate, DeleteSep's vestigial
      return, one bufGeom, the plain branch as a prefixless
      segregated page — measured before it lands); the pager
      (ensureGate, maintWindow's frontier clamp, the reclaim
      counters' verdict-site discipline, the shard reuse verdict, the
      slot-forging test idiom); the test harness (dirtyWindow,
      forceSlab); the region walks; the two tiers of read-only
      refusal (with 5's clause). A candidate retired by measurement
      stays documented as deliberate duplication.
