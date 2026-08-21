# Comparison-suite results

Raw arm outputs, one file per run; every knob that shaped a run is
echoed inside its file (self-describing per the harness contract).
Collected on the quiet box (Hetzner AMD Ryzen 5 3600, /root/pando-git
at the engine commit named in each collection's commit message).
JOINT.md carries the synthesis; the swap decision is decided (pando
is protodb's sole engine), and the corpus is the reference baseline.

## r2-* — THE REFERENCE BASELINE (final collection, engine decided)

The final collection on the settled engine (41 legs, both arms,
zero failures). The swap decision is DECIDED — pando is protodb's
storage engine, the only one — so this corpus's role is the
reference baseline: the numbers the storage-strategy research
program measures against, with Pebble as the external sanity check
for shape-optimal work. JOINT.md carries the synthesis. New axes vs
r1: the diff-based index-maintenance model (index-churn), the
covering-value bracket (index-val), contract-faithful tombstone
skipping in the read funnels, pando maintenance ON in every batch
leg, and the three pando index arms (shipped default / index-high
depth 1 / index-high depth 8 — the sidecar-chain dial's measured
knee). Headlines: pando d8 amp-content 9.49 @508 b/s vs pebble
nosync 6.53 @481 (the gap ~1.5x, was ~2x); during-pin growth at
0.65-0.81x trend at 5m/15m and 1.1-1.9x at 1m (was 13x at r1) with
reclaim-to-trend at release for the long pins; point reads up to
10x pando; bulk ~parity.
Era marks: every r2 BATCH-trace leg echoes index-churn/index-val
(bulk-mode legs run no batch trace and carry neither knob); batch
runs without those echoes predate the axes.

## Pre-reframe collections (m*/j1 — superseded, twice over)

(Everything in this section predates BOTH the MVCC reframe and the
index-churn era; its headline numbers describe a retired trace and a
pre-reclamation engine — nothing here reads as r2.)

EVERY run in this section is SUPERSEDED by the MVCC reframe (charter
§Superseded runs): they predate the encoding-fidelity arms (default
comparer, unframed keys, minimum-format store, WAL-on-only) and the
logical-op trace (per-op HLC, shared denominator, collapsed index
hash), and all ran the direct tail only (txn-frac 0 — the intent
lifecycle did not exist). They remain as committed history with
their configs echoed in-file; the reframed matrix replaces them.


- m1-*: pando alone, Measurement 1 (write amplification,
  durable-semantics commit latency, throughput) across the epsilon
  dial and the sync posture.
- m2-*: pando alone, Measurement 2 (space amplification under a
  long-lived pin) at the charter's 1/5/15-minute schedule,
  maintenance active.
- m3-*: pando alone, read phase (point/scan/chg-horizon) after the
  write trace.
- m4-*: pando alone, bulk build (fresh-region loader).
- j1-*: the first joint matrix — both arms, identical traces
  (seed 0xBEEF, 30k batches), both durability postures, plus the
  120k-batch Pebble steady-state run.

Headline (pando, 4K pages, anchored/64 unless named):
write amp 16.0-19.4 across the epsilon dial at 90% version-append;
fsync-per-commit costs 8.8x throughput vs anchored; a pin costs the
full write rate in growth (~400KB/batch vs ~45KB trend) and slows the
write path 3-7x while held; post-release the engine returns to trend
with sub-GB residual still being trimmed.

### The superseded joint headline (pre-reframe)

Headline (joint M1, identical 30k-batch trace, ~90% version-append):

| | amp (with WAL) | amp (no WAL) | p50 | p99 | batches/s | file |
|---|---|---|---|---|---|---|
| pebble raft | 6.94 | 5.93 | 27.8µs | 4.0ms | 2084 | 618MB |
| pando raft | 16.86 | — | 355µs | 50.6ms | 813 | 1.33GB |
| pebble sync | 12.70 | 11.69 | 2.81ms | 11.3ms | 245 | 623MB |
| pando sync | 16.79 | — | 10.4ms | 14.9ms | 94 | 1.28GB |
| pebble 120k | 9.53 | 8.52 | 27.6µs | 13.3ms | 975 | 2.39GB |

Read the table with its own caveats (each carried inside the files):
Pebble's latency columns exclude ALL flush/compaction work (background
threads) while pando pays every page write inline — the 30k Pebble
raft run also ends with 503MB of compaction debt outstanding, and the
120k run with 1.76GB, i.e. the debt does NOT plateau at this write
rate under the default single compactor: amp climbs (6.94 → 9.53 and
rising as debt converts) and throughput halves (2084 → 975) as the
LSM deepens, while pando's numbers are already steady-state (its
growth slope is flat and reclaim is live). pando's p99 in the raft
row is the checkpoint (~51ms every 64 batches) landing inside the
triggering batch; Pebble's equivalent cost is invisible to sampling.
The durable-commit comparison is the sync rows: 2.8ms vs 10.4ms p50.

## r1-* — the reframed collection (superseded as baseline by r2)

(Pre-index-churn era: the trace then modeled index maintenance as
same-key version re-insert, and pando's m1 AND m3 legs ran
maintenance-off — index columns, read numbers, and
cross-collection deltas are not comparable with r2. Retained as
committed history.)

Both arms under production fidelity: per-arm encoders, Pebble split
comparer + bloom + HLC collector at FormatNewest, intent lifecycle
(tf09 = -txn-frac 0.9), wal-mode bracket, MVCC read funnel, logical
bulk corpus. Every cross-arm oracle (read fingerprints, intent/txn
residue) verified identical between arms in-file.

Headline (r1, content-denominator write amp — the cross-arm one):

| run (30k, with-chg) | amp | batches/s | p50 |
|---|---|---|---|
| pando tf0 | 22.40 | 610 | — |
| pebble nosync tf0 | 9.17 | 354 | — |
| pebble disabled tf0 | 8.16 | 454 | — |
| pando tf09 | 13.68 | 511 | 575µs |
| pebble nosync tf09 | 6.41 | 614 | 121µs |
| pebble disabled tf09 | 6.77 | 483 | 105µs |
| steady 120k: pando tf09 | 15.37 | 475 | — |
| steady 120k: pebble nosync tf09 | 12.98 (+1.5GB debt) | 490 | — |
| steady 120k: pebble disabled tf09 | 7.40 (+1.5GB debt) | 997 | — |

The intent tail moves the arms' amps in opposite directions (pando
22.4→13.7, pebble 9.2→6.4 at 30k) — bracket knobs, per the charter.
Pebble's write throughput under its production config (comparer +
bloom + v7 + chg) is far below the superseded strawman numbers
(354-614 b/s vs 2084). Barrier columns are posture-labeled: the
disabled-mode Flush barrier ran p50 78ms / p99 793ms at cadence 64.

Reads (r1-m3, tf09, span 50): point hits pando 2.2µs vs pebble
23.3µs p50 (10.6x); collapse scans now 457k vs 197k keys/s (2.3x),
past-ts 222k vs 45k (4.9x); changed-since 33.6M vs 6.5M entries/s
(5.2x); bloom evidenced (2880 filter hits). Bulk (r1-m4, 5M pairs):
pando 997ns/pair amp 1.04 (4K pages) vs pebble 1802ns v7 / 1891ns
v3 amp 1.04 — the v3-faster laptop result flipped on the box, why
the format bracket exists.

### r1-m2 — pins (tf09, maintenance on for pando)

The axis with the starkest structural contrast in the whole suite:

| pin | pando slope during/trend | pebble plain | pebble EFOS |
|---|---|---|---|
| 1m | 582KB/b vs 45KB (13x) | 21.2 vs 21.1KB (1.0x) | 27.9 vs 20.5KB |
| 5m | 609KB/b vs 47KB (13x) | 20.7 vs 20.3KB (1.0x) | — |
| 15m | 626KB/b vs 48KB (13x) | 20.9 vs 20.2KB (1.0x) | 35.9 vs 20.3KB |

pando: a pin retains every COW'd page — full write rate in growth,
during-pin p50 2.5-5.7x, p99 up to 3.3s, whole-run throughput
21-93 b/s; post-release maintenance reclaims below trend (frontier
releases fire; the 15m run's 11.2GB bulge trimmed to 230MB residual)
but reclaim-to-trend was not reached in-run in any of the three.
Pebble: a plain seqnum snapshot is nearly FREE under the MVCC
encoding — every version is a distinct key, so the snapshot retains
almost nothing, slopes stay at trend and p50 is unmoved; EFOS is
WORSE on space here (it pins files, retaining obsolete sstables) —
the best-case bracket inverted. The charter's named design response
(pin-aware reclamation) is now backed by decision-grade numbers.

### eps-* — the attribution-guided epsilon-scoping experiment

(Pre-index-churn era: index columns superseded for index reading —
the faithful diff-based stream changes the index shape. Era is
machine-detectable: post-axis runs echo index-churn in-file; every
run below predates it. The rt-* index-read figures below share the
era: their key population is ~5x smaller than the faithful one.)

Interleaved on the box, tf09 30k, two reps (amps rep-identical —
the engine is deterministic on the fixed trace):

| config | content amp | index pages | p50 | b/s |
|---|---|---|---|---|
| off | 13.68 | 1,653,524 | 603µs | 516-529 |
| mid all-trees | 12.69 | 1,447,709 | 650µs | 526-553 |
| mid index-only | 12.95 | 1,447,709 | 630µs | 530 |
| high index-only | **12.23** | **1,244,717** | **461µs** | 534-561 |

high index-only wins every axis (amp -10.6%, index pages -25%, p50
-24%, throughput +5%): the r1 finding that "high" regressed was an
artifact of paying sidecar costs on ALL trees — scoped to the
hash-scattered index tree, sidecars pay. Read funnel under the
winning config: unchanged vs baseline with byte-identical
fingerprints (eps-highidx-reads.txt). Index amp after buffering is
still ~95x — remaining headroom for the optimization pass.

The rt-* set closes the trade study with the index-scan read class:
high index-only buffering costs 3.5x on index-scans at read_ts=now
(20.9 -> 72.9µs p50, rep-consistent) and 1.19x at past-ts (76 ->
90µs) — but even taxed, pando beats Pebble on every index-read
cell (Pebble: 94.9µs now, 953µs past). The full trade per config:

| | write amp | batch p50 | idx-scan now | idx-scan past |
|---|---|---|---|---|
| pando eps off | 13.68 | 603µs | 20.9µs | 76µs |
| pando high index-only | 12.23 | 461µs | 72.9µs | 90µs |
| pebble nosync | 6.41-6.60 | 121µs | 94.9µs | 953µs |

Whether the 3.5x index-read tax buys the -10.6% amp / -24% batch
p50 is a workload-mix question — both sides of the trade are now
measured.
