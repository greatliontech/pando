# protodb consumption asks — plan

Source: the closed docs/issues entries single-open-enforcement,
consumer-tree-enumeration, tree-config-readback,
consumer-health-signal-contract, consumer-corruption-sentinel,
consumer-crash-fault-seam and consumer-create-exclusive (recovery:
`git log --all -- docs/issues/<name>.md`; the engine-side entries
protodb's consumption contract filed), plus
the engine-derived clone verb, unified with the consolidation
ledger's remainder and every issue whose landing derives from first
principles. Each chunk is one change set: Spec-first, the loop, DST
gate, perf pair + profile slot where a production path moves.
Order, derived bottom-up: the consolidation remainder (5) and the
race-build harness (6) are foundations the later chunks' code and
tests rest on; the scrub's registry-leaf defect (7) precedes the
contract freeze (8) that types every failure mode a consumer sees;
the simulation contract (9) rests on chunk 2's landed fault axes and
records its clone clause for 11; the exclusive create verb (10) is
the fresh-store mechanism clone (11) rests on; the witness pass (14)
walks the specs once they stop moving — after the two derived
consumer chunks (12, 13) that still add clauses; close-out (15) ends
the plan.
protodb's hard blocks are 8 and 9; 11 shapes a protodb decision.

- [x] 1. `stipulator check` green: the fleet-sweep reds diagnosed per
      requirement (stale pins re-consented with every bound body
      read, never blanket), every violation row dispositioned; the
      witness classification the sweep also flagged is chunk 11's.
      Folds check-red-fleet-sweep and check-stale-pins-fleet-sweep by
      their own trigger.
- [x] 2. DST disk-fault axes, defect first:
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
        at the chunk; the edge itself is pinned in chunk 8 through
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
- [x] 5. The consolidation ledger's remainder, each item its own
      change set through the loop (docs/issues/consolidation-candidates.md,
      Code collapses — the earlier collapses landed under this chunk's
      first numbering): the merged run's counting walk (measured
      against a collection that grows the scratch); the plain branch
      as a prefixless segregated page (measured — the decode twins'
      duplication stays deliberate if the unification loses); one
      required-writer accessor behind the tree's write entry points
      (the relocation family guarded by construction); the branch
      split's lower pivot bound reached by a fixture and its
      empty-interval refusal shown unreachable on a sound page. A
      candidate retired by measurement stays
      documented as deliberate duplication. Close-out: the
      consolidation scan, and the close-out mutation campaigns the
      unit re-denomination deferred (docs/issues/deferred-close-out-
      campaigns.md) resumed here in increments, the remainder of the
      two packages measured at the plan's close-out (15) so the
      consumer-blocking chunks land first.
- [x] 6. Race-build handle allocation: under the race build tag every reuse site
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
- [x] 7. The scrub trusts no leaf its own verdict rejected (a
      defect): a registry leaf rotted after the open verified it is
      decoded by the scrub's record walk past the scrub's own frame
      fault — a decode failure ends the pass short of the trees under
      the later leaves, anything else serves garbage records. The
      record walk reports the rejected leaf's records as the leaf's
      fault, never served, and continues over the leaves after it —
      the scrub walking the registry's branch structure with each
      leaf its own verification unit, chosen by enumeration over the
      cursor's failure contract (sticky, relied on by every consumer,
      kept). Regression: the rot planted in a non-final registry leaf
      within the open that verified it; the later trees' faults
      surfaced, the rotten leaf's records reported as its fault. A
      rotted leaf refusing the open stays the open's walk.
- [x] 8. The Stats contract frozen: write pressure in concurrency.md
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
      levers are pin cadence, churn pacing, loop sizing); the
      corruption verdict's typing decided with those edges — one
      public sentinel every corruption verdict (read, open, scrub
      fault) wraps, reachable by errors.Is, the digest-versus-
      structure distinction beneath it or documented as not offered
      (the closed consumer-corruption-sentinel entry; new public
      surface, proposed to the user at the chunk), the head-rot test
      and the bit-rot schedule retargeted onto it. The other
      comment-only contracts join the same freeze (folds three
      spec-tier bullets of consolidation-candidates.md): the reuse
      counter's served-not-acquired denomination, the
      write-attribution decomposition, and the read-only refusal of
      a View closure's writes. Stats doc restated from the spec;
      deterministic tests per clause; box pair for the Update-path
      counter.
- [x] 9. The consumer simulation contract: the spec states that a
      consumer's simulation drives the real engine through the
      host-level machinery with no engine hooks — what it may assume
      over the durable image (REQ-core-recovery, the anchored bound),
      under injected faults (chunk 2's fault-response contract), and
      over an offline copy of a closed store; the clause over a clone
      recorded as a spec-tier invariant landing with chunk 11; the
      build-tag pattern documented for consumers
      (the closed consumer-crash-fault-seam entry).
- [x] 10. The exclusive create verb
      (the closed consumer-create-exclusive entry): a root requirement
      that Create makes a fresh store at a path that does not exist —
      the file created exclusively, the store lock taken, an
      initializing closure run as the store's first committed Update
      under the full commit protocol, the directory synced — and
      returns the open handle; a path that exists is refused with a
      typed error (the caller opens it); a crash anywhere before the
      first commit is durable leaves nothing a later Open accepts as
      a store, pinned on chunk 2's crash schedules; REQ-core-single-
      open's exclusion covers the create. The verb's shape decided by
      enumeration at the chunk (Create beside Open; an Open option;
      the initializer's contract when it fails — the file removed or
      left unopenable). The consumer's temp-name dance has nothing
      left to re-derive.
- [ ] 11. Clone — the physical backup verb: a consistent copy of a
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
      under the clone's lagging pin; the destination made by chunk
      10's exclusive create. Lands chunk 9's recorded clone clause.
- [x] 12. The lenient drop (the closed lenient-drop-of-a-damaged-tree
      entry):
      a Drop option under which whatever the drop walk refuses — a
      run the retirement refuses (past the readable extent, or
      without checksums a head disagreeing with its reference) or a
      node frame the walk's judge rejects — is skipped and reported
      as a scrub-style fault instead of refusing the tree: the drop
      succeeds, nothing is retired the walk could not vouch for,
      everything under a skipped frame and every skipped run is left
      to the sweep, and the skipped units arm the loop's sweep (a
      leak signal the tick reads as it reads the quarantine count;
      today the loop sweeps on quarantine alone, so an unarmed skip
      would leak until an explicit SweepLeaked). Specced on
      REQ-reclaim-drop-tree with the report's shape and the sweep's
      arming; pinned over the real pager on a store with and without
      checksums, the leak reclaimed by the loop. New public surface,
      flagged for audit.
- [x] 13. Admission-level denominators
      (the closed consumer-admission-level-signals entry): Stats gains
      the write queue's slots beside WriteBacklog — stating the bound
      WriteBacklog obeys, queued plus the applying batch, each at
      most the slots, so a level is a quotient of engine-served
      numbers — and the allocation frontier in units at the last
      published state beside the MaxSize bound in units (MaxSize over
      the unit size, rounded down), matching REQ-reclaim-backlog's
      state; and a write-pressure read of WriteBacklog and
      WriteWaiters that takes no mutex and builds no map, for the
      saturated poll. Specced beside REQ-batch-write-pressure and
      REQ-reclaim-backlog; pinned (each denominator against the
      number it bounds; the read equal to Stats' two counts at every
      instant a test can compare). New public surface, flagged for
      audit.
- [ ] 14. The witness pass (docs/issues/witness-pass.md): every gapped
      requirement walked once — the existing suite bound where it
      witnesses the clause (bodies read), property drivers or analyzer
      proofs landed for property-class kinds where the for-all claim
      is checkable, attested downgrades recorded where example
      anchors demonstrably suffice, gaps retracted or re-reasoned
      with a checkable trigger; `stipulator check` green with no
      false gap reason left.
  - [ ] 14.1 triage gate.
  - [ ] 14.2 the executed-witness binds: the behavior and wire
        clauses (zero-copy, quarantine, sync modes; the thirteen
        wire-tier clauses) bound to the suite per clause, bodies
        read, their gaps retracted; the simulation-seam gap's
        condition restated as the checkable trigger it awaits.
  - [ ] 14.3 the structural pair: analyzer proofs where the
        structural library expresses the clause; a clause it cannot
        express keeps its gap with the true reason and the trigger
        that lands it, or has its kind corrected where the kind is
        the fault.
  - [ ] 14.4 property witnesses, node tier: the page-layout
        invariants (buffer window, group contiguity, key-extent cut,
        overflow singleton, value-offset entry order, tail-compare
        park) as fuzz targets with committed seeds.
  - [ ] 14.5 property witnesses, tree tier: tree structure, write
        completeness, extent conservation.
  - [ ] 14.6 property witnesses, pager tier: block cohort, anchor,
        conservation, consume, interval, pin.
  - [ ] 14.7 property witnesses, engine tier: commit atomicity and
        order, copy-on-write, reclaim safety, snapshot isolation,
        exactly-once, failure isolation, scope order, serial
        equivalence.
  - [ ] 14.8 close-out gate: every gap reason true, `stipulator
        check` green, the issue promoted and deleted.
- [ ] 15. Plan close-out for the plan's own residue: the full
      mutation campaign over the pager and root packages under the
      xxh3 vouch, run after the plan's last test lands and triaged
      whole (docs/issues/deferred-close-out-campaigns.md); the
      consolidation scan; every chunk's issue promoted then deleted
      (each earlier chunk's close-out deletes its own); every
      chunk-numbered `Lands:` retargeted to a checkable condition or
      `user decision`; plan deleted.
