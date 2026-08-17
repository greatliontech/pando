# Merge cursor: backward steps re-derive the predecessor per step

Lands: 14 — measured against the consumer read shapes at the composed
pass (mindns strict-predecessor seeks, protodb reverse scans) and fixed
there if any consumer shape reaches a buffered tree.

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
