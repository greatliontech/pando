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
- [ ] 16. Pin-aware reclamation: the r1-m2 pin numbers' design
      response (during-pin retention at ~13x trend — every COW'd
      page held while a snapshot lives; target: bounded pin cost
      with post-release convergence to trend). Spec-first through
      docs/specs/reclamation.md; benchmark slot = the r1-m2 pin
      schedule re-run against the r1-m2 baseline.
- [ ] 17. Close-out gate: disposition every open item, retarget
      `Lands:` lines, delete this plan.
