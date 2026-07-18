# Issues

Deferred follow-ups. Each carries a `Lands:` trigger saying when it should
be pulled in; a bare number names a chunk of the active plan
(docs/plans/engine-build.md).

- **[consumer-contracts](consumer-contracts.md)** — condensed digests of
  what both consumers require of the engine API: protodb's MVCC-layer
  needs (inverted-HLC version suffix, range-tombstone support, GC/lease
  machinery as layer logic, change feed), mindns's operation set with
  its latency targets, tree-mapping guidance (wholesale drops map to
  trees), and the decisions parked for consumer evidence: engine-tier
  range delete, background maintenance loop. *Lands: 9.*
- **[pebble-comparison](pebble-comparison.md)** — the protodb-shaped
  comparison suite, run after build-out and optimization to inform the
  swap decision (not a build gate): write amplification under the raft
  apply-batch pattern and space amplification under a long-lived pin,
  pando vs Pebble on identical traces; further comparisons and the swap
  acceptance parked alongside. *Lands: 9.*
- **[map-write-windows](map-write-windows.md)** — fresh-region builders
  (bulk load, large overflow runs, compaction relocation) may write
  through an mprotect window instead of the slab; four mandatory soundness
  conditions, two contract touchpoints, win unmeasured. Bulk load
  (bottom-up, slab-bypassing, with the indexed merge-sort variant as
  consumer-side reference) rides this trigger. *Lands: when the first
  fresh-region builder is implemented.*
- **[mmap-reservation-model](mmap-reservation-model.md)** — one contiguous
  mapping at MaxSize, ftruncate growth, remap forbidden by the borrowed-
  slice contract; segments retired to platform fallback; PROT_NONE
  reserve-and-fix-in as the escape hatch; the madvise strategy
  (POPULATE_READ/HUGEPAGE/COLD/WILLNEED, opt-in Linux-gated). *Lands: 8.*
- **[write-concurrency-ladder](write-concurrency-ladder.md)** — rung 1
  (single writer + group commit + its five obligations) is complete and
  measured; rung 2 is parallel apply inside group commit, built when
  apply time crowds the fsync window; publication never relaxed.
  *Lands: when apply time crowds the fsync window.*
- **[bepsilon-branch-format](bepsilon-branch-format.md)** — the buffered
  tree landed (full-drain, differential-oracle-verified, with measured
  write-amplification numbers); what remains parked is the flush-policy
  surface: sidecar arming, the buffer fence plumb, drain-variant
  selection, right-edge bias under drains. *Lands: when
  write-amplification or drain counters demand a policy beyond
  full-drain.*
- **[subset-persistence-crash-model](subset-persistence-crash-model.md)**
  — both crash harnesses (memVFS, simulation host) model unsynced writes
  as all-lost; real power loss persists arbitrary subsets. The engine's
  safety under subset persistence is analytic, tested nowhere. *Lands:
  when the simulation host models subset persistence.*
