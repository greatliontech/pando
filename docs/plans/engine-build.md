# Engine build plan

Derived from docs/specs/overview.md and docs/specs/file-format.md.

- [x] 1. Triage gate; module bootstrap and package skeleton along the
      node-algebra seam (node byte-pure, tree format-blind, pager owns
      windows).
- [x] 2. Page tier: promote the spike leaf and branch layouts into
      byte-pure page packages; property tests and deterministic
      fixtures.
- [ ] 3. Pager: mmap reservation model, allocation bitmap, meta slots,
      durable commit (root swap + fsync).
- [ ] 4. Plain COW B+tree: descent, insert with splits, delete, point
      get, atomic multi-tree commit; map oracle and property tests.
- [ ] 5. Cursors and reads: ordered scans, SeekGE,
      predecessor/successor seeks, prefix operations, zero-copy
      borrowed values, per-tree suffix declaration.
- [ ] 6. Snapshots and reclamation: pinned roots, epoch accounting,
      retired-page log, free-page reuse.
- [ ] 7. Epsilon buffering with the plain tree as its differential
      oracle.
- [ ] 8. Optimization rounds: profiling and benchmarks under the
      Hetzner protocol on consumer-shaped corpora (mindns query
      shapes, protodb apply batches), gmdb-referenced tuning.
- [ ] 9. Pebble comparison per docs/issues/pebble-comparison.md; swap
      decision reasoned from the numbers.
- [ ] 10. Close-out gate: disposition every open item, retarget
      `Lands:` lines, delete this plan.
