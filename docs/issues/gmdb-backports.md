# gmdb backport ledger

Lands: 6 — the reclamation, RPL, and maintenance items bind there; the
pager-tier items (commit headroom, compose-after-barrier, corruption
bounds' reachability half) landed with the pager, and the tree/commit
tier landed savepoints (items 9: pager savepoints with frozen-frontier
rollback, per-closure isolation in group commit), the byte-balanced
split regression test (item 10), and the read-path corruption bounds'
cross-check half (item 4's overflow cross-checks and type rejection);
bulk load rides the fresh-region-builder condition in
map-write-windows.

Mechanisms from the multi-process sibling worth carrying into the
single-process engine, from a full spec walk plus its overflow-landing
lessons (the format-tier lessons — extent conservation, version-gate
rule, page-tier purity — already landed in the file-format spec; the
cursor materialization choke point lives in the cursor's doc
contract). Priority order:

1. **Anchored durable epoch in the reclaim bound** — reclamation floor =
   min(oldest reader, anchored durable root), the term the overview's
   reclaim-safety requirement already pins; grove's bound lacks it and is
   the suspected lazy-sync fault (adjudicated in-model per
   dst-verification).
2. **RPL tail-pointer authority + corrupt-segment quarantine** — the
   head-to-tail chain walk is fragile once a reclaimed segment page is
   reused; quarantine counts instead of halting.
3. **Commit-headroom reserve + payload-composition ordering** — commit
   never fails mid-flight for slab space; meta composed after the data
   fsync so the anchor never forward-promises.
4. **Structural corruption bounds on the read path** — page-id
   reachability vs file extent, overflow-run cross-checks; corrupt input
   yields an error, never SIGBUS/OOM.
5. **madvise strategy** — POPULATE_READ at open, HUGEPAGE, COLD on read
   close, all opt-in Linux-gated; plus the WILLNEED prefetch companion
   (mmap-reservation-model issue).
6. **Bottom-up bulk load, slab-bypassing** — with the indexed
   merge-sort variant as consumer-side reference; composes with
   map-write windows.
7. **Range-delete subtree retirement** — O(boundary + depth^2) interior
   retirement; retire value runs AND key extents (the demonstrated leak
   class).
8. **Incremental compaction + background maintenance loop** — leak
   reclaim, checksum scrub, compaction passes; cross-process
   coordination dropped.
9. **Nested transactions / savepoints** — portable child-txn model.
10. **Byte-balanced split regression test** (the mechanism exists in both
    engines; the test is the asset) — landed with the tree tier, which
    also carries the right-edge split policy for append-shaped trees.

Not carried: cross-process machinery (reader tables, takeover, lock
file), per-page Version byte (versioning lives at the meta tier), branch
prefix truncation (measured dominated in the branch spike), engine-level
secondary indexes (consumers maintain their own).
