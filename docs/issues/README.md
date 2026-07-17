# Issues

Deferred follow-ups. Each carries a `Lands:` trigger saying when it should
be pulled in; a bare number names a chunk of the active plan
(docs/plans/engine-build.md).

- **[consumer-contracts](consumer-contracts.md)** — condensed digests of
  what both consumers require of the engine API: protodb's MVCC-layer
  needs (inverted-HLC version suffix, range-tombstone support, GC/lease
  machinery as layer logic, change feed) and mindns's operation set with
  its latency targets. *Lands: 4 — commit/write-shape items; the
  read-path set redeferred there.*
- **[gmdb-backports](gmdb-backports.md)** — the prioritized mechanism
  ledger from the multi-process sibling (anchored reclaim bound, RPL
  hardening, commit headroom, corruption bounds, madvise, bulk load,
  subtree retirement, maintenance loop, savepoints), with the
  not-carried list. *Lands: 3 — pager-tier items; every later-binding
  item redeferred there.*

- **[pebble-comparison](pebble-comparison.md)** — the protodb-shaped
  comparison suite, run after build-out and optimization to inform the
  swap decision (not a build gate): write amplification under the raft
  apply-batch pattern and space amplification under a long-lived pin,
  pando vs Pebble on identical traces; further comparisons and the swap
  acceptance parked alongside. *Lands: 9.*
- **[cursor-and-page-tier-lessons](cursor-and-page-tier-lessons.md)** —
  cursor full-key materialization needs one choke point whose failure
  cannot present as a valid entry; page packages stay pure over one page's
  bytes with extent access injected by the tree tier. *Lands: 2 — the
  cursor choke point redeferred there.*
- **[format-spec-debt](format-spec-debt.md)** — wire encodings the
  build discovered that the file-format spec does not yet pin: the
  node-page header section, the flags-byte vocabulary, and the buffer
  sidecar's linkage encoding (amend before implementing). *Lands:
  before chunk 2 closes; sidecar linkage before its sub-chunk.*
- **[page-read-validation](page-read-validation.md)** — the read-side
  rejection duties of the page frame: type-byte rejection, digest
  verification on first access, structural corruption bounds at the
  pager/file boundary. *Lands: 3.*
- **[map-write-windows](map-write-windows.md)** — fresh-region builders
  (bulk load, large overflow runs, compaction relocation) may write
  through an mprotect window instead of the slab; four mandatory soundness
  conditions, two contract touchpoints, win unmeasured. *Lands: when the
  first fresh-region builder is implemented.*
- **[append-aware-splits](append-aware-splits.md)** — ascending-key trees
  (change feed, changelogs) strand half-full pages under balanced splits;
  lopsided right-edge splits + a rightmost-leaf hint; sequential-insert
  corpus gap noted. *Lands: 4.*
- **[descent-hints](descent-hints.md)** — DNS queries make 4-8 spatially
  correlated gets per snapshot; a last-leaf containment hint skips most
  branch descents. *Lands: 5.*
- **[next-logical-skip](next-logical-skip.md)** — version-run skipping
  from delta headers alone (length equality + shared >= len−w); collapse
  scans approach plain-scan cost. *Lands: 5.*
- **[mmap-reservation-model](mmap-reservation-model.md)** — one contiguous
  mapping at MaxSize, ftruncate growth, remap forbidden by the borrowed-
  slice contract; segments retired to platform fallback; PROT_NONE
  reserve-and-fix-in as the escape hatch; WILLNEED prefetch companion.
  *Lands: 3.*
- **[write-concurrency-ladder](write-concurrency-ladder.md)** — rung 1
  single writer + group commit + pipelining; rung 2 parallel apply inside
  group commit, designed for via five rung-1 obligations, built when
  apply time crowds the fsync window; publication never relaxed.
  *Lands: 3 — allocator/commit-boundary obligations; the rest
  redeferred there.*
- **[consumer-tree-mapping](consumer-tree-mapping.md)** — wholesale-drop
  groupings map to trees (drop = subtree retirement); registry must treat
  tens of thousands of trees as the sizing target. *Lands: when the tree
  registry is designed.*
- **[package-architecture](package-architecture.md)** — the
  operation-set sketch and flow walkthroughs for the page and tree
  tiers, plus the open items (cursor POD shape, epoch seam placement,
  registry placement); boundary and dispatch rationale now live in the
  package doc comments. *Lands: 2 — the remainder redeferred there.*
- **[dst-verification](dst-verification.md)** — crash-schedule verification
  rides the godst DST tier (protodb-proven: dst build tag, bubble tests);
  pager effects stay behind fault-injectable seams; the anchored reclaim
  bound gets adjudicated in-model. *Lands: 3.*
- **[bepsilon-branch-format](bepsilon-branch-format.md)** — the format
  work is done (spike + wire requirements landed); what remains parked is
  the sequencing obligation: plain tree first as the buffered tree's
  differential oracle, flush policy workload-gated behind counters.
  *Lands: 7.*
