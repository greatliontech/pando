# Engine build plan

Derived from docs/specs/overview.md and docs/specs/file-format.md.

- [x] 1. Triage gate; module bootstrap and package skeleton along the
      node-algebra seam (node byte-pure, tree format-blind, pager owns
      windows).
- [x] 2. Page tier: promote the spike leaf and branch layouts into
      byte-pure page packages; property tests and deterministic
      fixtures.
- [x] 3. Pager: mmap reservation model, allocation bitmap, meta slots,
      durable commit (root swap + fsync).
- [x] 4. Plain COW B+tree: descent, insert with splits, delete, point
      get, atomic multi-tree commit; map oracle and property tests.
- [x] 5. Cursors and reads: ordered scans, SeekGE,
      predecessor/successor seeks, prefix operations, zero-copy
      borrowed values, per-tree suffix declaration.
- [x] 6. Snapshots and reclamation: pinned roots, epoch accounting,
      retired-page log, free-page reuse.
- [x] 7. Epsilon buffering with the plain tree as its differential
      oracle.
- [x] 8. Map-write windows and bulk load: the mprotect fresh-region
      write path (four soundness conditions, spec-amend for the
      overview design-table weakening), the bottom-up bulk-load
      builder as its first customer (zone-transfer receive, backfill/
      snapshot-install/PITR ingest), and the overflow-run writer as
      its second (multi-MB values bypass the slab and its budget —
      the transactions accounting touchpoint); relocation batches
      ride chunk 12.
- [x] 9. Engine-tier range delete: subtree/range retirement within one
      tree (prefix form for zone purge and changelog pruning),
      O(boundary + depth^2) with extent retirement.
- [x] 10. Parallel apply inside group commit (concurrency rung 2):
      Batch contract specced first (exactly-once closures, failure
      isolation), leader fans independent closures over workers, one
      root swap + one fsync; sequential engine as the differential
      oracle.
- [x] 11. Flush-policy surface: sidecar arming (completes the format
      reader), buffer-fence plumb, drain variants beyond full-drain,
      right-edge bias under drains; defaults picked at the composed
      pass, mechanisms complete here.
- [x] 12. Maintenance loop: quarantine leak-reclaim sweep, checksum
      scrub, incremental compaction (relocation batches through
      map-write windows).
- [x] 13. Snapshot surface: epoch per-P sharding, open-snapshot
      accounting in Stats, drain-gate close.
- [x] 14. Composed-engine pass: profiling and benchmarks under the
      Hetzner protocol on consumer-shaped corpora (full mindns query
      traces, protodb apply batches) — cross-tier interactions only;
      per-tier performance lands with its tier, never parked here.
      Carries the madvise/prefetch measurement, the engine-native
      health signal, and flush-policy defaults.
- [ ] 15. Pebble comparison per docs/issues/pebble-comparison.md; swap
      decision reasoned from the numbers (measurements complete; the
      decision clause follows chunk 16 by user ordering).
- [x] 16. Pin-aware reclamation: the r1-m2 pin numbers' design
      response (during-pin retention at ~13x trend — every COW'd
      page held while a snapshot lives; target: bounded pin cost
      with post-release convergence to trend). Spec-first through
      docs/specs/reclamation.md; benchmark slot = the paired
      pre/post A/B on the box (landed the space/median wins; the
      slot surfaced the residue chunks 16b/16c carry).
- [x] 16b. Pin-path performance residue: diagnose and fix the
      measured always-on −10% pin0 throughput regression and the
      during-pin p99 inflation (~200ms vs 38ms) from the chunk-16
      A/B pairs; profiling-driven (tmpfs discriminator + pprof),
      fix at the located cause.
- [x] 16c. Defragmenting maintenance step (REQ-maint-defrag): spec
      the run-packing relocation (interval-rule-safe), implement
      under the maintenance budget. The convergence-to-trend target
      was falsified at scale — absorption is blocked at the
      allocator, not by packing — and routed to chunk 16f (landed:
      marker-recorded targeted reclaim); what landed here:
      packs at zero steady-state cost (pin=0 parity), pin=1m
      throughput +36%, and the diagnosis.
- [x] 16e. Fresh composed-engine profile/attribution pass on the
      current engine; re-rank the optimization targets and settle
      the during-pin p99 question.
- [x] 16g. Maintenance-walk reference scan: a node-tier fast path
      enumerating page references from entry headers without full
      DecodeAll (oracle: identical refs, property-tested) +
      allocation reuse in remapExtents.
- [x] 16g2. Circuit walks: visit-bounded resumable relocation slices
      over the tree, packing the chooser's top-M windows per circuit
      — one traversal amortized across many packs; circuit
      completion semantics specced (verification per window, bar for
      the circuit's duration, abandonment).
- [x] 16f. Targeted reclaim (folded reclaim-size-index.md): spec and
      implement the marker-recorded targeted consumption of runs the
      FIFO chase cannot reach (the blocked-budget shadow), keeping
      the unbounded chase as the no-pin coalescer; target: the pin
      residual absorbs during and after the pin at no pin=0 cost.
- [x] 16h. Typed-scan completion (folded typed-scan-completion.md):
      the header-only kid walk (Branch per-separator accessor) and
      Reach's conversion — CPU-only, no amp effect, so it cannot
      invalidate anything after it.
- [ ] 16i. Maintenance objective predicate (folds
      maintenance-objective-predicate.md and
      oversized-run-relocation.md): one attainability surface and
      cadence over the maintenance objectives — auto-cadence with
      acceleration against observed stranded lumps, the defaults
      gap, and oversized-run budget escalation. After 16f: its
      attainability signals include the targeted-reclaim surface
      (blocked-backlog depth, candidate availability).
- [ ] 16j. Post-program profile re-rank: one instrumented pass on
      the settled engine; index amp (~95x local) proceeds here iff
      still ranked — decided by the profile, not deferred by filing.
- [ ] 16d. Final collection on the settled engine (one spend, after
      EVERY engine-changing chunk above) + results corpus rewrite
      (README, JOINT.md). Per-chunk bench gates remain regression
      gates only, never collections.
- [ ] 17. Close-out gate: disposition every open item, retarget
      `Lands:` lines, delete this plan. Chunk 15's swap-decision
      clause reads the 16d numbers (user ordering: swap after all
      fixes and optimizations).
