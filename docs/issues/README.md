# Issues

Deferred follow-ups. Each carries a `Lands:` trigger saying when it should
be pulled in; a bare number names a chunk of the active plan
(docs/plans/engine-build.md).

- **[compact-step-drain-cost](compact-step-drain-cost.md)** — the
  release design's per-step whole-log drain prices steady churn at
  1.32ms/op on the quiet box (5.4x the pre-rework figure recorded in
  the chunk-12 message; this doc is the correction of record); the
  composed pass picks a drain-bounding direction. *Lands: 14.*
- **[maintenance-walk-unification](maintenance-walk-unification.md)** —
  three parallel structural walks (the drop path, the sweep/scrub
  Reach, the relocation walk) enumerate pages, extents, and sidecars
  independently; one visitor primitive could serve all three. *Lands:
  14.*
- **[consumer-contracts](consumer-contracts.md)** — condensed digests of
  what both consumers require of the engine API: protodb's MVCC-layer
  needs (inverted-HLC version suffix, range-tombstone support, GC/lease
  machinery as layer logic, change feed), mindns's operation set with
  its latency targets, and tree-mapping guidance (wholesale drops map to
  trees); range delete landed, the maintenance loop is scheduled at
  chunk 12. *Lands: 15.*
- **[pebble-comparison](pebble-comparison.md)** — the protodb-shaped
  comparison suite, run after build-out and optimization to inform the
  swap decision (not a build gate): write amplification under the raft
  apply-batch pattern and space amplification under a long-lived pin,
  pando vs Pebble on identical traces; further comparisons and the swap
  acceptance parked alongside. *Lands: 15.*
- **[mmap-reservation-model](mmap-reservation-model.md)** — one contiguous
  mapping at MaxSize, ftruncate growth, remap forbidden by the borrowed-
  slice contract; segments retired to platform fallback; PROT_NONE
  reserve-and-fix-in as the escape hatch; the madvise strategy
  (POPULATE_READ/HUGEPAGE/COLD/WILLNEED, opt-in Linux-gated). *Lands: 14.*
- **[merge-cursor-backward-cost](merge-cursor-backward-cost.md)** — the
  buffered tree's backward cursor steps (Prev, Last, SeekLT) re-run a
  predecessor search from the root each step: ~1.4 ms/step measured on
  a depth-3 tree vs ~25 ns forward; unbuffered trees unaffected.
  *Lands: 14.*
- **[subset-persistence-crash-model](subset-persistence-crash-model.md)**
  — both crash harnesses (memVFS, simulation host) model unsynced writes
  as all-lost; real power loss persists arbitrary subsets. The engine's
  safety under subset persistence is analytic, tested nowhere. *Lands:
  when the simulation host models subset persistence.*
