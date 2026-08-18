# Merge cursor: backward steps re-derive the predecessor per step

Lands: when a consumer contract requires backward iteration over a
buffered tree — re-check when the composed engine's per-keyspace
default flush policy is settled (that determination decides which
keyspaces default buffered). The
chunk-14 composed pass walked both consumer contracts: protodb's hot
paths are forward (newest-first MVCC reads and HLC-descending GC scans
are forward seeks under the reversed suffix comparer —
engine-interface.md §Comparer.Split; mvcc.md §version ordering), but
its engine interface DOES specify a reverse scan option
(engine-interface.md WithReverse() ScanOpt), so the deciding fact is
whether any keyspace protodb scans in reverse is configured buffered.
mindns's one backward shape (NSEC adjacent-name prev) runs on its
read-dominated, bulk-loaded trees, which are unbuffered (epsilon=1;
buffering measured net-negative for DNS burst-local workloads).

The buffered tree's merge cursor walks forward incrementally (a level
stack with a frontier bound) but backward statelessly: every Prev,
Last, and SeekLT runs a fresh predecessor search from the root —
decoding each branch page on the path, cloning every separator key,
and re-positioning forward to resolve newest-wins. Measured while
sizing the loader's differential harness: a full reverse scan of 6000
entries over a depth-3 buffered tree with 900-byte values takes ~8 s
(≈1.4 ms per step, 60% in branch decode + separator cloning, the rest
allocation), against ~25 ns per step forward. The forward path is
unaffected; unbuffered trees are unaffected.

Direction when it lands: an incremental backward form of the level
stack (predecessor frontier + per-level message cursors stepping
down), or at minimum a per-descent cache of decoded branch children
so consecutive backward steps inside one leaf reuse the path. On
sidecar-extended buffers the stateless walk additionally
re-materializes the merged two-run view per branch per step — the
same fix (incremental stack or per-descent cache) covers it.
