# History-store split: cold version migration

Lands: user decision (scheduling the build against the paper
design — docs/specs/history-store.md).

The WiredTiger direction: old MVCC versions migrate from the hot
tree into a per-tree cold companion (append-friendly, compressible),
keeping hot pages dense with newest versions. Interacts with
protodb's own GC layer (which already prunes versions) — the engine-
side split changes WHERE surviving old versions live, not retention
policy. Pairs naturally with page-transforms on the cold side.

MEASUREMENT RUN (comparebench/trace/density_test.go; numbers in its
chunk's commit message). The gate passes, and the deciding
parameter is RETENTION: the non-newest fraction of hot doc-tree
bytes follows retained-writes over live keys (frac ~= 1 - K/R) —
far above the 40% gate at any retention of roughly a minute of
applied traffic or more, and below it only when the retained window
shrinks to a few seconds. The second clause (>= 25% projected
hot-page reduction) is ENTAILED by the fraction under the
equal-fill projection model, not independently measured. protodb's
realistic retention (PITR windows, GC intervals) is minutes and up,
so the direction is NOT RETIRED: per the original gate, a paper
design against the strategy-seam contract
(docs/specs/storage-strategies.md) precedes any code — user-
scheduled. The design must treat retention as its sizing input: the
hot/cold boundary tracks the GC watermark, so the split's win is
exactly the retained-history mass the watermark leaves behind.
Caveat carried from the trace: doc-keyspace deletes are unmodeled
(the fraction reads low on delete-heavy workloads).

Composition: two trees under one logical config
(docs/specs/storage-strategies.md's composition rules); transforms
apply per side.
