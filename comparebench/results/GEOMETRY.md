# Per-tree geometry adoption measurement (the r3 collection)

One box session (Hetzner, taskset -c 2), the canonical d8 comparison
workload (30k batches, batch-ops 16, txn-frac 0.9, index-churn 0.5,
index-val 24, maintenance on, anchored + checkpoint-every 64,
trace-seed 48879), per-tree geometry via -pagesize / -node-size /
-index-node-size. Raw runs: the c9m-*/c9v-*/c9f-* files IN THIS
DIRECTORY (one file per run, every knob echoed inside, per the
corpus contract); the reclaim series (-reclaim-series) rides the c9m/c9v write arms
and the d12 write arm as c9*.csv (the remaining c9f write arms ran
without it). SINGLE run per arm — no repetitions: the
verdict's margins are wide (the failing clause misses its bar by
>= 40% in every case) and the figures mutually corroborate (d8's
1.78x node-write inflation at half size predicts -11% bytes; -10.9%
measured), but these are one-run numbers, not distributions.

## The criterion (the direction's pre-stated kill rule; ledger
recovery: git log --all -- docs/issues/per-tree-page-geometry.md)

Adopt 2K iff index physical bytes win >= 20% at <= 2x the d8
index-scan tax; the byte clause explicitly subject to the packing
term (device-blocks denominator).

## Write arms

| arm | b/s | p50 | phys GB | amp-content | index GB | log MB |
|---|---|---|---|---|---|---|
| base: unit 4096, all trees 4K, d8 | 509 | 356µs | 10.53 | 9.27 | 1.673 | 178 |
| 2K index @ d8 (HALF buffer capacity — the confound) | 280 | 553µs | 10.47 | 9.22 | 1.490 (-10.9%) | 410 |
| 2K index @ d12 | 394 | 496µs | 10.00 | 8.80 | 1.095 (-34.6%) | 352 |
| 2K index @ d16 (capacity parity: 16x2K = 8x4K bytes) | 364 | 501µs | 9.94 | 8.75 | 0.984 (-41.2%) | 392 |

Non-index direct attribution moves -2.4% across arms (the data
tree alone -2.3%: 6.04 vs 6.18 GB — sub-block packing effects), and
the unattributed residual (phys minus index minus log) sits within
1.3% of base; neither moves toward the index, and the byte clause
reads the directly attributed index figures only. The 2K arms' unit counts double as
units halve; only the index tree's geometry differs.

## The byte clause: PASSES at capacity parity

-41.2% index physical bytes (0.984 vs 1.673 GB), and the whole-file
device denominator improves with it: total phys -5.6%, content
write-amp 8.75 vs 9.27 — the packing term nets positive globally.
The d8-at-2K confound (node-sized sidecar chains halve the tuned
buffer capacity; index node writes 1.78x) accounts for the entire
gap between -10.9% and -41.2%.

## The tax clause: index-scan p50 vs the 4K baseline

| arm | now | past-50% | p99 (now) |
|---|---|---|---|
| base d8 | 92µs | 157µs | 329µs |
| 2K d8 | 153µs (1.66x) | 222µs (1.41x) | 329µs |
| 2K d12 | 410µs (4.46x) | 466µs (2.97x) | 812µs |
| 2K d16 | 382µs (4.15x) | 439µs (2.80x) | 20.6ms |

Visible-entry counts identical across every arm (the cross-arm
correctness oracle over the full geometry stack). The d16 p99
(20.6ms vs d12's 812µs and base's 329µs) matches the corpus's
recorded maintenance-interference signature (results/README.md's
geomtax controls collapsed identical ~20ms stalls to sub-1.3ms with
maintenance off); these arms run maintenance on, and the p50 rows —
which the tax clause reads — are unaffected either way.

## VERDICT: the conjunction is empty — the direction RETIRES

d8 passes the tax (1.66x) but fails the bytes (-10.9%: half the
tuned buffer capacity inflates index node writes 1.78x); d12 and
d16 pass the bytes (-34.6% at 1.095 GB, -41.2% at 0.984 GB) but
fail the tax (4.46x / 4.15x now-p50; 2.97x / 2.80x past) — the
depth that restores byte-winning buffer capacity is exactly what
index reads then traverse, half-size page by half-size page. No 2K
configuration satisfies ">= 20% bytes AT <= 2x tax"; the middle
does not cross. Per the direction's own pre-stated rule, per-tree
small-node geometry for the index shape is RETIRED.

What survives the retirement: the geometry MACHINERY (registry
NodeSizeExp, node-run serving, whole-run walks, sub-block units
1024-4096) is landed, correct, DST-proven public capability — the
retirement is of the 2K-index ADOPTION, not the axis; large-node
shapes and future consumers keep the vocabulary. The sub-block
serving-cost record above stands for any consumer that opens
sub-4K units.

## The cost the criterion did not price

The production reclaim backlog at unit 2048 plateaus (measured in
the d8 arm: ~44k listed entries, segments ~330, flat over the final
10k batches; the d16 arm's log lands smaller still at 392 MB) and
the per-commit O(chain) walks over that deeper steady backlog tax
throughput ~28% at d16 (364 vs 509 b/s). Mechanism, the three
measured-and-rejected pairing alternatives, and the optimization
surface are recorded in the sub-block production-tax ledger entry
(a tracking artifact; recovery if closed: git log --all --
docs/issues/subblock-production-tax.md).

## 1K: retired

The 1K tax projection straddled the bar ([0.81, 2.11]x, the spike's
controlled legs); at unit 1024 every fragment-economy term above is
strictly worse (4 sub-block units per device block), and the 2K
evidence prices that direction: 1K is retired without a further arm.


