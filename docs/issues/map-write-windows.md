# Map-write windows for fresh-region builders

Lands: 8 — the window mechanism, bulk load (its first customer), and
the overflow-run writer (its second) land together; relocation batches
ride chunk 12's incremental compaction.

Proposal: paths that write substantial data into pages unreachable until a
later publish step may write through the mapping directly — `mprotect` a
window over the fresh region, build in place, protect back before
publishing — bypassing the slab and its copy. Unreachability is what makes
it sound: torn pages, mid-build kernel writeback, and crashes are all
invisible until the meta swap, and the commit `fdatasync` flushes
map-dirtied pages along with pwritten ones.

Customers, in likely implementation order: bulk load (zone-transfer
receive; index backfill, collection migration, replication snapshot and
data-movement ingest, and point-in-time-restore rebuilds in the layered
consumer); large overflow-run writes in ordinary transactions (multi-MB
values stop paying a user-to-slab copy and stop consuming transaction
buffer budget; the run digest computes over final bytes in place);
incremental compaction and copy-style rebuild relocation batches.

Soundness conditions, all mandatory:

1. The window covers only the fresh region — never the whole mapping.
   Committed bytes stay unwritable; a stray write can corrupt only the
   in-flight build, which fails visibly.
2. `fallocate` the region before the first map write. A write fault on an
   unallocatable hole is SIGBUS — an unrecoverable crash in Go — where
   pwrite returns ENOSPC as an error.
3. Protect the window back to read-only before the durability fsync and
   the publish step, so nothing reachable is ever writable.
4. Per-OS divergence is contained to this path (mmap-write durability
   semantics differ off Linux); gating the mechanism Linux-only is
   acceptable.

Two contract touchpoints when this lands:

- The overview design table records "never write through the map;
  stray-pointer corruption impossible by construction." This weakens
  deliberately to: pages reachable from any committed root are never
  writable through the map; in-flight fresh regions are writable with
  blast radius bounded to the build. Route through the spec-amend channel.
- The overflow-run customer changes transaction memory accounting (large
  values bypass the slab budget); the transactions spec must own that
  semantic when authored, not inherit it silently from an optimization.

The claimed win (copy elimination, slab-budget relief) is unmeasured;
benchmark both paths against the same builder when implementing — the
fsync will dominate, so expect the gain concentrated in large-input
builds and large-value puts.
