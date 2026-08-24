# The joint table — pando vs Pebble at protodb's MVCC workload

The r2 collection: the REFERENCE BASELINE. The swap decision is
decided (pando is protodb's storage engine, the only one); this
table's role is the external sanity check for shape-optimal work —
a shape-optimal pando tree losing to a general-purpose LSM on that
shape's home turf means the reasoning is wrong somewhere. Both arms
under production fidelity on the identical trace: per-arm encoders,
Pebble's split comparer + prefix bloom + HLC collector at
FormatNewest, the intent lifecycle, the diff-based index-maintenance
model (index-churn 0.5: unchanged entries write nothing, churned
ones write a one-byte tombstone version + a new-key insert), the
covering-value model (index-val 24; the empty-value contract default
bracketed), read funnels skipping index tombstones per the contract.
Every cross-arm oracle — content denominators, visible-entry counts,
intent/txn residues — matched byte-identically in every paired run.
Pando runs with maintenance on (its compaction analog to Pebble's
always-on background work) in three index configurations: the
shipped DEFAULT (epsilon off), index-high depth 1 (the pre-chain
buffering remedy), and index-high depth 8 (the tuned arm — the
measured knee of the sidecar-chain dial).

## Writes (content-denominator amp | throughput | batch p50), tf09 30k

| config | amp | b/s | p50 |
|---|---|---|---|
| pando default | 13.75 | 422 | 620µs |
| pando index-high d1 | 11.86 | 401 | 456µs |
| pando index-high d8 (tuned) | 9.49 | 508 | 396µs |
| pando d8, empty index values | 9.12 | 529 | 393µs |
| pebble wal-nosync | 6.53 | 481 | 113µs |
| pebble wal-nosync, empty index values | 6.56 | 481 | 113µs |
| pebble wal-disabled | 6.91 | 380 | 101µs |

(The empty-index-value rows share their own, smaller content
denominator — read them against each other, not across.) Steady
state (120k): pando default 15.60 @224 | pando d8 10.72 @304 |
pebble nosync 8.49 @362 (+1.61GB compaction debt at end) | pebble
disabled 9.35 @299 (+1.33GB debt). The
structural amp gap at the tuned arm is ~1.3-1.5x (was ~2x before
the deep-buffering redesign); batch p50 remains ~3.5x (COW page
writes inline vs memtable appends). Durable-floor sync posture:
pando 13.90 @89 (p50 10.9ms) vs pebble 13.12 @146 (p50 3.8ms) —
near amp parity when Pebble must fsync per batch. Checkpoint
barrier (pando d8): p50 52ms / p99 94ms per 64-batch anchor, inside
the triggering batch's sample.

## Pins (P1/P2 — GC pass / backup cut / snapshot sender), r2-m2

| arm | during-pin slope vs own trend | during-pin p50 | whole-run b/s |
|---|---|---|---|
| pando default 1m | 1.11x (68.5 vs 61.8 KB/b) | 3.5ms | 205 |
| pando d8 1m | 1.90x (83.9 vs 44.2 KB/b) | 2.4ms | 258 |
| pando default 5m | 0.65x (40.6 vs 62.6 KB/b) | 4.3ms | 147 |
| pando default 15m | 0.81x (42.7 vs 52.9 KB/b) | 4.0ms | 92 |
| pebble plain 1m/15m | ~1.0x (20.0/20.9 vs 21.6/20.6 KB/b) | unmoved | 354/248 |
| pebble EFOS 1m/15m | 1.4x/1.3x | unmoved | — |

THE TRANSFORMED AXIS. The r1 baseline measured pando's during-pin
retention at 13x trend with reclaim-to-trend never reached in-run;
the reclamation program (pin-aware interval reuse, targeted
reclaim, the objective predicate, the pool structure) brings the r2
during-pin slope to 0.65x/0.81x of the pre-pin trend at 5m/15m and
1.11x (default) / 1.90x (d8) at 1m, with reclaim-to-trend arriving
essentially AT release for the 5m and 15m pins (batches 79000/78593
and 160000/159998). Denominator honesty: the pre-pin window runs
steeper than steady state — against the post-release slope the same
rows read 0.94x/0.95x at 5m/15m and 1.56x/2.05x at 1m; both
framings are a different world from r1's 13x. Pebble's
plain-snapshot slope advantage narrows to parity at the long
durations (its 1m plain runs 0.93x vs pando's 1.11-1.90x); its
unmoved during-pin p50 remains. The remaining pando pin cost is
write-path latency while pinned (p50 5.5-6.5x, p99 up to 592ms at
15m — was 3.3s at r1). The d8 arm's 1m reclaim-to-trend was not
reached in-run (386MB residual over trend at end) — the buffered
arm defers more churn into drains; its 5m/15m behavior is
unmeasured in r2.

## Reads (tf09, warm, production per-call shapes), r2-m3 span50

| class | pando default | pando d8 | pebble | best ratio |
|---|---|---|---|---|
| point hit p50 (now) | 2.9µs | 2.4µs | 23.7µs | 10.0x pando (d8) |
| point hit p50 (past 50%) | 4.0µs | 3.7µs | 28.6µs | 7.7x pando (d8) |
| logical-scan p50 (now) | 112µs | 111µs | 196µs (p99 7.0ms) | 1.8x pando |
| logical-scan p50 (past) | 233µs | 231µs | 916µs (p99 25ms) | 4.0x pando |
| index-scan p50 (now) | 9.6µs | 131µs | 41.8µs | pando default 4.3x; d8 pays 3.1x vs pebble |
| index-scan p50 (past) | 76µs | 179µs | 537µs | 7.0x pando default |
| changed-since feed | (leg discarded) | 32.6M entries/s | 6.1M | 5.4x pando (d1 agrees: 32.3M) |

Visible-entry counts identical across arms per class (the tombstone
skip is contract-faithful on both). The chg tree is identically
configured across all pando index arms, so changed-since is one
pando number; the default leg's point-past and changed-since
classes are depressed (a partial read-phase disturbance — its
write phase, scans, and index-scan are normal, and the d1 leg
shows a similar point-now anomaly), so the changed-since cell reads
from the healthy legs, which agree; the point-past p50 is
unaffected (the disturbance is confined to the reads/s columns the
point rows do not use). The index-scan column is the tuned arm's priced trade:
depth 8 buys the write side (amp 13.75 → 9.49, -31%) at an
index-scan tax the depth dial tunes per tree.

## Bulk install (S2/S7), 5M sorted pairs

| | ns/pair | amp (content) |
|---|---|---|
| pando 4K pages | 1505 | 1.12 |
| pando 16K pages | 1437 | 1.04 |
| pebble v7 (production) | 1651 | 1.04 |
| pebble v3 | 1390 | 1.04 |

Near parity; pando 16K beats Pebble's production format by ~13%
ns/pair at equal content amp (pando 4K pays 1.12); readback
verified both arms.

## Where the write gap lives (per-tree attribution, tf09 30k)

Default arm: index 1,604,947 of ~3.88M attributed tree pages (~41%
of physical) — the scattered-tiny-entry shape. The tuned d8 arm
cuts it to 412,212 (~15% of a 2.68M total; whole-arm amp -31%).
The residual gap to Pebble is the remaining index share plus the
COW page floor on data versions — the shape classes the
storage-strategy research program targets (leaf encodings, the
log-structured index shape; per-tree small-node geometry RAN its
gate and RETIRED — the byte and scan-tax clauses have an empty
conjunction, GEOMETRY.md), each gated by a pre-stated kill
criterion against this baseline.

## Standing caveats (carried in every results file)

Pebble's flush/compaction runs on background threads no latency
sample sees (a Pebble-side caveat its files carry); pando pays all
work inline (its maintenance loop runs during these measurements). Short-run LSM amps are deflated by
outstanding debt (reported per run). The trace is a contract-derived
stand-in until protodb's recording wrapper produces real traces;
index-churn, index-val, txn-frac, and txn-writes are bracket knobs —
runs differing on any are not comparable on the affected axes. The
unmodeled axes (backstop resolve, grouped 1PC burst, PR1 read
filter) are named in comparebench/results/README.md's "Unmodeled
axes" section.
