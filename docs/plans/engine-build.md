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
- [x] 15. Pebble comparison per docs/issues/pebble-comparison.md; swap
      decision. DECIDED (user, 2026-08-21): pando is protodb's
      storage engine and the ONLY one. The comparison corpus's role
      shifts from decision evidence to the reference baseline —
      Pebble's numbers remain the external sanity check for
      shape-optimal work (a shape-optimal tree losing to a
      general-purpose LSM on that shape's home turf means the
      reasoning is wrong somewhere). The charter and consumer-contract
      issue docs close at the corpus rewrite / plan close-out.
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
- [x] 16i. Maintenance objective predicate (folded
      maintenance-objective-predicate.md and
      oversized-run-relocation.md): REQ-maint-loop — per-objective
      attainability/progress scheduling, lagging-pin-release-armed
      progress-sustained expiry-bounded acceleration (the defaults
      gap: days to under an hour), and REQ-maint-compact's
      once-per-step budget escalation with the pool-only placement
      pre-flight; cross-circuit rotation.
- [x] 16j. Post-program profile re-rank: one instrumented pass on
      the settled engine (pin0/pin1m/read arms + CPU tops, all in
      comparebench/results/16j-*). Verdict: the pool scan is the
      CPU #1 on every arm — poolTake's clip-independent residual is
      a stable ~15 points cum across arms; the maintClip share on
      top of it (up to 34 points at pin1m) is cadence-dependent
      (defrag circuits in flight at the bench's 50ms interval, a
      start every 400ms vs every 8min at defaults) — proceeds as
      16k, which also beats the same-axis alternative of declining
      the release duty when unattainable (poolTake sits on the
      DEMAND path too; a duty decline cuts only the maintenance
      share). Acceleration's own KPI read from the pin1m arm:
      reclaim-to-trend ~104s after release. Index amp stayed the
      write-volume #1 (43% of physical bytes — pre-index-churn-era
      figures, superseded) with its built remedy
      (index-only high epsilon, commit a1d7512) adopted by 16d —
      which measures the shipped DEFAULT alongside it, the
      corpus-bias guard — and the residual wire-design headroom
      routed into chunk 16l (the structural buffering response;
      resolved there).
- [x] 16k. Pool structure: the batch free pool becomes sorted with
      in-pool coalescing (adjacent pulled runs merge immediately,
      not at re-list), ordinary demand served front-to-back with
      early exit — kills the O(pool) scan-with-clip per allocation
      AND stops chases sooner (merged contiguity satisfies poolHas
      earlier). EXCEPTION: the maintBestFit path keeps
      smallest-fit (REQ-maint-defrag pins it — never break a larger
      run while a smaller serves) via full scan or a size index.
      Conservation and the interval rule untouched (pooled runs
      cleared the gate at pull; merging eligible runs frees nothing
      new). (Landed with the lazy serving invariant and the shared
      servable-subrange walk; gate: pin0 +73%, pin1m +122% at
      write-amp parity, the pool scan gone from the profile tops.)
- [x] 16l. Index write-amp structural redesign (folds the index
      write-amp residual; resolved here): deep index-tree buffering —
      multi-page sidecar chains / subtree write-staging (the spec
      today caps spill at one sidecar page). Scope rationale: leaf
      density cannot reduce leaf-COW count — the write volume
      follows buffer capacity over fanout, and encoding cannot
      raise capacity past the gap the fanout leaves in a shared
      page. Sequenced inside the chunk: the trace's index model
      gains the contract's diff-based update maintenance (nothing
      for unchanged entries; tombstone + new-key insert for churned
      ones — converting same-key version re-insert into scattered
      inserts over a growing key population) before the design is
      evaluated; then the chain design
      is specced (file-format §Message buffers), implemented, and
      gated on the re-measured decomposition. (Gate, faithful trace,
      churn 0.5: index write volume divides with depth — leaf COWs
      723k/426k/252k at depths 1/4/8, whole-arm amp-content
      11.85/10.33/9.49, write p50 improving monotonically and
      throughput within the box's jitter band — while
      the index-scan read tax steps ~5x at any depth above 1 and
      collapses past 8 (d16: p50 649µs, p99 21ms — the scan path
      materializes every run per touched branch); depth 8 is the
      knee and the tuned arm. The depth dial is per-tree,
      registry-persisted, default 0; both sides priced, the default
      settled by consumer workload mix like the epsilon dial.)
- [x] 16d. Final collection on the settled engine (one spend, after
      EVERY engine-changing chunk above, 16l included) + results
      corpus rewrite (README, JOINT.md). Pando index arms: the
      shipped DEFAULT (epsilon off — the corpus-bias guard),
      index-high depth 1 (the pre-chain remedy, the chain's marginal
      contribution), index-high depth 8 (the tuned arm the 16l gate
      picked). Per-chunk bench gates remain regression gates only,
      never collections. (Landed: 41 legs, zero failures; the r2
      corpus is the reference baseline — tuned-arm amp 9.49 vs
      pebble 6.53, during-pin growth at 0.65-0.81x trend at 5m/15m
      with reclaim-to-trend at release, point reads up to 10x, bulk
      parity; JOINT.md carries the synthesis.)
- [ ] 17. Close-out gate: disposition every open item, retarget
      `Lands:` lines, delete this plan. The successor plan opens
      under the first-principles charter: the storage-strategy seam
      spec (shape vocabulary, per-shape floor analyses, composition
      rules) as its first chunk, the research-program ledger entries
      as its candidate chunks.
