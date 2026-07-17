# Issues

Deferred follow-ups. Each carries a `Lands:` trigger saying when it should
be pulled in; a bare number names a chunk of the active plan
(docs/plans/engine-build.md).

- **[consumer-contracts](consumer-contracts.md)** — condensed digests of
  what both consumers require of the engine API: protodb's MVCC-layer
  needs (inverted-HLC version suffix, range-tombstone support, GC/lease
  machinery as layer logic, change feed) and mindns's operation set with
  its latency targets. *Lands: 5 — the read-path operation set; the
  commit/write-shape items landed.*
- **[gmdb-backports](gmdb-backports.md)** — the prioritized mechanism
  ledger from the multi-process sibling (anchored reclaim bound, RPL
  hardening, corruption bounds, madvise, bulk load, subtree retirement,
  maintenance loop), with the not-carried list. *Lands: 6 —
  reclamation-tier items; pager- and tree-tier items landed.*
- **[pebble-comparison](pebble-comparison.md)** — the protodb-shaped
  comparison suite, run after build-out and optimization to inform the
  swap decision (not a build gate): write amplification under the raft
  apply-batch pattern and space amplification under a long-lived pin,
  pando vs Pebble on identical traces; further comparisons and the swap
  acceptance parked alongside. *Lands: 9.*
- **[cursor-and-page-tier-lessons](cursor-and-page-tier-lessons.md)** —
  cursor full-key materialization needs one choke point whose failure
  cannot present as a valid entry; the cursor position POD's shape waits
  for its call sites. *Lands: 5.*
- **[map-write-windows](map-write-windows.md)** — fresh-region builders
  (bulk load, large overflow runs, compaction relocation) may write
  through an mprotect window instead of the slab; four mandatory soundness
  conditions, two contract touchpoints, win unmeasured. *Lands: when the
  first fresh-region builder is implemented.*
- **[descent-hints](descent-hints.md)** — DNS queries make 4-8 spatially
  correlated gets per snapshot; a last-leaf containment hint skips most
  branch descents; the rightmost-leaf hint is the append-side sibling.
  *Lands: 5.*
- **[next-logical-skip](next-logical-skip.md)** — version-run skipping
  from delta headers alone (length equality + shared >= len−w); collapse
  scans approach plain-scan cost. *Lands: 5.*
- **[mmap-reservation-model](mmap-reservation-model.md)** — one contiguous
  mapping at MaxSize, ftruncate growth, remap forbidden by the borrowed-
  slice contract; segments retired to platform fallback; PROT_NONE
  reserve-and-fix-in as the escape hatch; WILLNEED prefetch companion.
  *Lands: 8.*
- **[write-concurrency-ladder](write-concurrency-ladder.md)** — rung 1
  (single writer + group commit + its five obligations) is complete and
  measured; rung 2 is parallel apply inside group commit, built when
  apply time crowds the fsync window; publication never relaxed.
  *Lands: when apply time crowds the fsync window.*
- **[consumer-tree-mapping](consumer-tree-mapping.md)** — wholesale-drop
  groupings map to trees (drop = subtree retirement); the registry's
  tens-of-thousands sizing target holds structurally since it is itself
  a tree. *Lands: 6.*
- **[package-architecture](package-architecture.md)** — the remaining
  open decisions: the epoch/snapshot seam placement and the buffered
  layout's join of the Branch contract. *Lands: 6.*
- **[read-path-overheads](read-path-overheads.md)** — the first
  composed-engine profile: per-View digest re-verification (with a
  per-page-version cache as a flagged spec-amend candidate), the
  18-allocation View shape, the batch Run lookup. *Lands: 8.*
- **[dst-verification](dst-verification.md)** — crash-schedule verification
  rides the godst DST tier (protodb-proven: dst build tag, bubble tests);
  pager effects stay behind fault-injectable seams; the db-tier crash
  hook and the anchored reclaim bound get adjudicated in-model.
  *Lands: 6.*
- **[bepsilon-branch-format](bepsilon-branch-format.md)** — the format
  work is done (spike + wire requirements landed); what remains parked is
  the sequencing obligation: plain tree first as the buffered tree's
  differential oracle, flush policy workload-gated behind counters.
  *Lands: 7.*
