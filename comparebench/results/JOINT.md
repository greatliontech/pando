# The joint table — pando vs Pebble at protodb's MVCC workload

Factual synthesis of the r1 collection (box, both arms under
production fidelity: per-arm encoders, Pebble's split comparer +
bloom + HLC collector at FormatNewest, intent lifecycle, wal-mode
bracket, MVCC read funnel, logical bulk corpus). Every cross-arm
correctness oracle — read fingerprints across five classes,
intent/txn residues — matched byte-identically between arms in
every paired run. Per the charter, acceptance criteria are settled
by the user against these numbers; this file carries no verdict.

## Writes (content-denominator amp | throughput), tf09 30k

| config | amp | b/s | batch p50 |
|---|---|---|---|
| pando (epsilon off) | 13.68 | 516-529 | 603µs |
| pando (high index-only — tuned) | 12.23 | 534-561 | 461µs |
| pebble wal-nosync | 6.41 | 614 | 121µs |
| pebble wal-disabled | 6.77 | 483 | 105µs |

Steady state (120k): pando 15.37 @475 | pebble nosync 12.98 @490
(+1.5GB unconverted debt) | pebble disabled 7.40 @997 (+1.5GB debt).
Pebble leads amp ~2x structurally (byte-granularity flush + bounded
compaction vs 4K-page COW on scattered small entries); throughput is
near parity under production configs. The intent tail moves the two
arms' amps in OPPOSITE directions (bracket knobs, never constants).
Durable floors: pando checkpoint p50 83ms; pebble-disabled Flush
p50 78ms (both barrier-pure; cadence is a bracket axis for disabled
— ~5.6x amp swing across cadences 16→1024); pebble-nosync Sync
commit p50 11ms (apply-inclusive, not comparable to the other two).
Standalone sync posture: pando 10.6ms p50 @98 b/s vs pebble 3.9ms
@200.

## Reads (tf09, warm, production per-call shapes), r1-m3 + eps

| class | pando | pebble | ratio |
|---|---|---|---|
| point hit p50 (now) | 2.2µs | 23.3µs | 10.6x |
| collapse scan (now) | 457k keys/s | 197k | 2.3x |
| collapse scan (past 50%) | 222k keys/s | 45k | 4.9x |
| changed-since feed | 33.6M entries/s | 6.5M | 5.2x |

Byte-identical results proven per run (fingerprint columns).
Caveats: neither arm exercises PR1 read-side pruning (faithful to
protodb today); the index tree is never read by the harness (named
M3 gap — index buffering's read tax unmeasured); point hit rates
depend on run length.

## Pins (P1/P2 — GC pass / backup cut / snapshot sender), r1-m2

| | during-pin slope vs trend | during-pin p50 | p99 |
|---|---|---|---|
| pando (1/5/15m) | 13x (582-626 vs 45-48KB/b) | 2.5-5.7x | up to 3.3s |
| pebble plain | 1.0x (== trend) | unmoved | mildly up |
| pebble EFOS | 1.4-1.8x (pins files) | unmoved | mildly up |

The suite's starkest structural contrast: under the MVCC encoding a
Pebble seqnum snapshot retains almost nothing (versions are distinct
keys) while a pando pin retains every COW'd page. pando's
post-release maintenance does reclaim (frontier releases fire; the
15m run's 11.2GB bulge trimmed to 230MB residual) but reclaim-to-
trend was not reached in-run at any duration, and whole-run
throughput fell to 21-93 b/s. The charter's named design response:
pin-aware reclamation. EFOS inverted expectations (worse on space
than plain — it retains obsolete sstables).

## Bulk install (S2/S7), 5M sorted pairs

| | ns/pair | amp |
|---|---|---|
| pando 4K pages | 997 | 1.04 |
| pando 16K pages | 1309 | 1.12 |
| pebble v7 | 1802 | 1.04 |
| pebble v3 | 1891 | 1.04 |

pando ~1.8x faster at equal amp; readback validity verified on both
arms; the v3-vs-v7 ordering flipped between laptop and box (why the
format bracket exists).

## Where the write gap lives (per-tree attribution, tf09 30k)

SUPERSEDED for index reading (pre-index-churn era: the trace then
modeled index maintenance as same-key version re-insert; the faithful
diff-based stream — charter §The write stream — changes the index
shape, not just the level):

index 42.5% of physical bytes (~2.3% of logical — local amp ~125x,
hash-scattered 24B entries on 4K COW pages) | data 38% | intent
12.6% | chg 2.5% | meta+registry exactly 1+1 pages per batch (the
per-commit floor) | rpl 1.3%. Index-only high buffering recovered
25% of index pages (the eps experiment); index amp after buffering
is still ~95x — the optimization pass's remaining headroom.

## Standing caveats (carried in every results file)

Pebble's flush/compaction runs on background threads no latency
sample sees, while pando pays all work inline — latency columns are
read beside the physical columns. Short-run LSM amps are deflated by
outstanding debt (reported per run). The trace is a contract-derived
stand-in until protodb's recording wrapper produces real traces.
Named unmodeled axes live in the charter's Unbuilt list (backstop
resolve, grouped 1PC burst, PR1 filter, index-read classes).
