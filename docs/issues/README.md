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
  chunk 12. *Lands: 17 (consumed at the corpus rewrite / plan
  close-out).*
- **[pebble-comparison](pebble-comparison.md)** — the protodb-shaped
  comparison suite, run after build-out and optimization to inform the
  swap decision (not a build gate): write amplification under the raft
  apply-batch pattern and space amplification under a long-lived pin,
  pando vs Pebble on identical traces. The swap decision is DECIDED
  (pando, sole engine); the charter's measurement definitions feed
  the corpus rewrite, then the doc closes. *Lands: 17 (consumed at
  the corpus rewrite / plan close-out).*
- **Storage-strategy research program** (user direction, 2026-08-21:
  per-tree strategies under one commit/snapshot/reclamation plane,
  under the first-principles charter — pando maximally optimal per
  declared tree shape, consumers declare shapes and comply; the swap
  decision is DECIDED, pando is protodb's sole engine; every
  direction runs the spike-first method with pre-stated kill
  criteria; all sequenced behind the final collection and plan
  close-out):
  - **[storage-strategy-seam](storage-strategy-seam.md)** — the one
    specced contract any per-tree strategy implements (COW, walk
    completeness, conservation, isolation, registry config, DST) plus
    the composition rules; the prerequisite chunk of any strategy
    plan. *Lands: user decision.*
  - **[per-tree-page-geometry](per-tree-page-geometry.md)** — small/
    variable pages against COW granularity itself; measurement-first
    spike, kill vs the depth-8 chain baseline. *Lands: user decision.*
  - **[index-leaf-encodings](index-leaf-encodings.md)** — trie and
    posting-run leaf layouts for space and scan locality (not
    COW-count). *Lands: user decision.*
  - **[leaf-delta-consolidation](leaf-delta-consolidation.md)** —
    durable leaf-attached delta runs with a consolidation-length
    dial; competes with deep chains for the same budget. *Lands:
    user decision.*
  - **[log-structured-index-tree](log-structured-index-tree.md)** —
    the LSM shape adopted per-tree for the keyspace class it wins;
    the largest lift, the decisive-number bar. *Lands: user
    decision.*
  - **[page-transforms](page-transforms.md)** — per-tree compression
    and encrypt-at-rest at one transform seam; the opt-in axis that
    trades zero-copy for owned-bytes reads. *Lands: user decision.*
  - **[history-store-split](history-store-split.md)** — cold version
    migration out of hot trees; retires without a prototype if the
    measured hot-leaf cold fraction is small. *Lands: user decision.*
- **[wedge-starvation-fixture](wedge-starvation-fixture.md)** — the
  defrag wedge path's rotation recording (+1 past the stuck tree)
  has no enforcing fixture; needs a deterministic
  placement-starvation harness. *Lands: with the first such harness
  (checkable at triage).*
- **[subset-persistence-crash-model](subset-persistence-crash-model.md)**
  — both crash harnesses (memVFS, simulation host) model unsynced writes
  as all-lost; real power loss persists arbitrary subsets. The engine's
  safety under subset persistence is analytic, tested nowhere. *Lands:
  when the simulation host models subset persistence.*
