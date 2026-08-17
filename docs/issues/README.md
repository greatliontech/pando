# Issues

Deferred follow-ups. Each carries a `Lands:` trigger saying when it should
be pulled in; a bare number names a chunk of the active plan
(docs/plans/engine-build.md).

- **[consumer-contracts](consumer-contracts.md)** — condensed digests of
  what both consumers require of the engine API: protodb's MVCC-layer
  needs (inverted-HLC version suffix, range-tombstone support, GC/lease
  machinery as layer logic, change feed), mindns's operation set with
  its latency targets, and tree-mapping guidance (wholesale drops map to
  trees); the once-parked decisions are now scheduled chunks (range
  delete at 9, maintenance loop at 12). *Lands: 15.*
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
- **[write-concurrency-ladder](write-concurrency-ladder.md)** — rung 1
  (single writer + group commit + its five obligations) is complete and
  measured; rung 2 is parallel apply inside group commit, sequential
  engine as its differential oracle; publication never relaxed. The
  adjacent epoch-sharding item lands with chunk 13's snapshot surface.
  *Lands: 10.*
- **[bepsilon-branch-format](bepsilon-branch-format.md)** — the buffered
  tree landed (full-drain, differential-oracle-verified, with measured
  write-amplification numbers); what remains is the flush-policy
  surface: sidecar arming, the buffer fence plumb, drain-variant
  selection, right-edge bias under drains. *Lands: 11.*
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
