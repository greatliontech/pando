# Issues

Deferred follow-ups. Each carries a `Lands:` trigger saying when it should
be pulled in; a bare number names a chunk of the active plan
(docs/plans/engine-build.md).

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
- **[madvise-willneed-prefetch](madvise-willneed-prefetch.md)** — the
  per-read MADV_WILLNEED companion to the landed MapHints set: prefetch
  on overflow runs and scan-ahead, worthwhile only where reads are
  random over a partially resident file. *Lands: when a consumer-shaped
  read benchmark shows fault-bound multi-page reads under partial cache
  residency.*
- **[merge-cursor-backward-cost](merge-cursor-backward-cost.md)** — the
  buffered tree's backward cursor steps (Prev, Last, SeekLT) re-run a
  predecessor search from the root each step: ~1.4 ms/step measured on
  a depth-3 tree vs ~25 ns forward; unbuffered trees unaffected.
  *Lands: when a consumer contract requires backward iteration over a
  buffered tree — re-check when the per-keyspace default flush policy
  is settled (protodb specifies WithReverse; the deciding fact is
  whether a reverse-scanned keyspace defaults buffered).*
- **[subset-persistence-crash-model](subset-persistence-crash-model.md)**
  — both crash harnesses (memVFS, simulation host) model unsynced writes
  as all-lost; real power loss persists arbitrary subsets. The engine's
  safety under subset persistence is analytic, tested nowhere. *Lands:
  when the simulation host models subset persistence.*
