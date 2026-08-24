# Comparison-suite results

Raw arm outputs, one file per run; every knob that shaped a run is
echoed inside its file (self-describing per the harness contract).
Collected on the quiet box (Hetzner AMD Ryzen 5 3600, /root/pando-git
at the engine commit named in each collection's commit message).
JOINT.md carries the synthesis; the swap decision is decided (pando
is protodb's sole engine), and the corpus is the reference baseline.

## Method (the comparison contract)

Both arms run the identical logical trace under identical
methodology with per-engine physical-byte accounting: pando reports
its own Stats.WrittenBytes (pages incl. map windows, meta slots),
Pebble its own Metrics columns (WAL + flush + compaction + ingest),
reported WITH AND WITHOUT the WAL column — the stack-view guard:
under the consensus substrate the engine WAL duplicates work
tugboat's log already did. txn-frac, txn-writes, index-churn, and
index-val are BRACKET knobs, never constants — read cross-arm
numbers only across matching brackets.

### Workload authority

The trace derives from protodb's kept-current substrate contracts,
not priors: kv-contract.md (the seam both arms fill; the K/B/D/P/S/
PR requirement keys cited below), consensus-contract.md (the
consensus substrate is tugboat, whose WAL is the system's durable
log — C2 batched applies, C7/C8 durability barrier before log
truncation), and mvcc.md (§Snapshot reads, §Scan reads, §Intents —
the exact read-funnel and intent-lifecycle shapes). The synthetic
trace is the stand-in until protodb's recording wrapper produces
real traces; its named gaps are the "Unmodeled axes" section below.

### Encoding fidelity

kv-contract K2: protodb owns the encoding per engine, so each arm
runs protodb's production encoding for its engine class — anything
else measures a strawman. Pebble arm: the replicated split comparer
(`protodb.mvcc-comparer.v1`: versioned keys framed
`logical ∥ 0x00 ∥ HLC(12B, plain) ∥ 0x0d`, Split-aware compare with
reversed suffix ordering), prefix bloom filters (10 bits/key), the
HLC block-property collector, store created at FormatNewest; plain
keyspaces unframed. pando arm: bare bit-inverted fixed-width
12-byte HLC suffix (the byte-lex route K2 licenses), per-keyspace
trees. Logical-byte accounting is PER-ARM: each engine is charged
the bytes its own production encoding makes it carry; a delete
contributes its key bytes only.

### Durability postures

kv-contract D1/D2 under tugboat: engine durability may lag applied
batches (D1); the one hard requirement is the durability barrier
(D2) — one call after which every applied batch is crash-durable —
run on the -checkpoint-every cadence (standing in for tugboat's
log-truncation cadence). pando: anchored commits; barrier = the
anchored root sync. Pebble, both contract-licensed modes measured:
wal-mode=nosync (today's protodb shape — WAL on, NoSync batches,
barrier = cadence Sync commit; cadence-invariant amp) and
wal-mode=disabled (the D1-exploiting shape — DisableWAL, barrier =
cadence Flush; crash loses the memtable and recovery replays
tugboat's log above the recovered durable lastApplied). The two are
NOT interchangeable: the disabled amp is a function of the
cadence×memtable interplay (a measured ~5.6x amp swing across
cadences 16→1024 with the flush column constant — the whole swing
is compaction), so -checkpoint-every is a bracket axis for that
mode, never a constant. Caveats carried per run: under DisableWAL
Pebble's Metrics.WAL.BytesWritten is a DERIVED number, so the arm
zeroes the column by construction; under nosync the wal column is
likewise Pebble's derived estimate, not measured device bytes.
Barrier-latency columns are posture-labeled (the nosync barrier is
a full Sync commit, batch apply included; the disabled and pando
barriers are barrier-pure). -sync (fsync per commit) is the
standalone embedded posture, both engines.

### The measurements

- Measurement 1 — write amplification under the apply-batch
  pattern: amp per accounting above, batch p50/p99 with barrier
  cost attributed to its triggering batch, steady-state throughput
  with compaction debt-at-end reported (a short LSM run's amp is
  deflated by deferred work).
- Measurement 2 — space amplification under a long-lived pin (P1's
  consumers: version-GC pass, backup cut, snapshot sender): pin at
  t0, hold {1, 5, 15} minutes, release; growth slope during the pin
  vs trend, post-release reclaim, write-path latency while pinned.
  Rival: Pebble plain seqnum snapshots (what protodb takes today)
  plus an EFOS arm as the best-case bracket.
- Measurement 3 — the MVCC read funnel: version-filtering reads at
  a read_ts under each engine's production per-call shape, warm
  store. Point reads at now and a past read_ts, per OUTCOME (a
  bloom-pruned miss and a block-read hit are different operations);
  version-collapse scans in two classes — logical-scan over doc/
  and index-scan over idx/ (the class that prices index buffering's
  read tax); changed-since over chg/.
- Measurement 4 — bulk build vs ingest: pando fresh-region Load vs
  Pebble external-sstable build + Ingest on the identical LOGICAL
  sorted corpus, per-arm production encodings, both durable on
  return, write amp on both denominators, readback verified.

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

## c9* — the r3 geometry adoption collection (GEOMETRY.md)

The in-engine adoption measurement that RETIRED the small-node index
direction: per-tree geometry arms (base 4K, 2K index at depths
8/12/16, the pairing variants) at the canonical d8 workload, single
run per arm, reclaim series riding the write arms. The verdict and
its analysis: GEOMETRY.md in this directory.

## geomtax-* — the page-size scan-tax legs (post-r2)

The engine-tier read-tax measurement for the page-geometry
direction: the r2 d8 index-high arm re-run at supported page sizes
{4096, 8192, 16384}, two reps each, identical trace (tf09 30k,
read phase), in TWO regimes — maintenance on (geomtax-ps*) and the
maintenance-off CONTROL (geomtax-nomaint-ps*), because the
maintenance loop's page-budgeted ticks do byte-work ∝ page size
through the read phase. Every leg pair carries byte-identical
read fingerprints; configs differ on pagesize (and maintenance)
alone.

The taxed class (index-scan, now) p50 is MONOTONE INCREASING in
page size and maintenance-invariant — controls ~125/~157/~973µs at
4K/8K/16K vs ~128/~154/~974 with maintenance on — so the p50 trend
is geometry, not background load. The ~20ms p99 stalls in the
maintenance-on 8K/16K legs collapse to sub-1.3ms in the controls:
those stalls were maintenance interference, recorded here, not
geometry. Mechanism, stated as bounded rather than resolved: the
cost grows with the buffered window (∝ page size) and the
leaf-boundary term is bounded above by the 4K→8K step (halving the
leaves a span touches while cost RISES 26% caps the per-page
term); the 16K
point is super-linear (a chain-capacity regime — its
released-pages column also jumps ~2 orders, a reclamation-regime
change recorded alongside). The unbuffered logical-scan moves the
opposite way (~110/89/78µs), the split between merge-bearing and
boundary-bearing scans.

Write side: content amp 9.49/13.9/22.9 on (9.38/13.33/22.06 off) —
the 4K cells reproduce r2's tuned arm byte-for-byte on amp
(a determinism observation), and bigger pages worsen the amp with
index bytes x1.47-1.48 at 8K maintenance-on (x1.435 in the
controls, null x1.420; 16K controls x2.452) — inside the drain
model's 8K projection band (1.34-2.01, interleaved row), stated as
NOT CONTRADICTED rather than validated: the null model lands at
the same place. At 16K the model overpredicts (band 2.66-4.00 vs
measured ~2.45-2.47), which admits both a favorable-quantization
and a model-oversensitivity reading — undecided by one point.

## Unmodeled axes (the trace's named gaps)

These bound what the synthetic trace models, until protodb's
recording wrapper produces real traces:

- Late/backstop intent resolution (mvcc.md's periodic backstop for
  cold/abandoned intents): a resolve landing a version BELOW newer
  existing versions of its key — the out-of-order insert shape that
  most separates a COW B+tree from an LSM; the current model's
  resolves are always newest (TS monotone with apply order).
- Grouped 1PC resolve burst: protodb's commit entry resolves ALL of
  a txn's intents in one batch (an N-delete + N-version burst); the
  current model resolves per-write, spread over batches — txn-writes
  amortizes the record only.
- PR1 read-side pruning: the HLC block-property FILTER on past-ts
  reads — unwired in protodb production today, so both arms honestly
  omit it; wiring it would measure Pebble's time-travel pruning
  ceiling rather than today's shape.
- Document deletes: the trace writes no doc-keyspace tombstone
  versions (its deletes live in the intent/txn lifecycle only), so
  delete-heavy document workloads — a tiny tombstone newest over
  full-payload history — are unmodeled; version-density
  measurements read low on that axis.

## Pre-reframe collections (m*/j1 — superseded, twice over)

(Everything in this section predates BOTH the MVCC reframe and the
index-churn era; its headline numbers describe a retired trace and a
pre-reclamation engine — nothing here reads as r2.)

EVERY run in this section is SUPERSEDED by the MVCC reframe: they
predate the encoding-fidelity arms (default
comparer, unframed keys, minimum-format store, WAL-on-only) and the
logical-op trace (per-op HLC, shared denominator, collapsed index
hash), and all ran the direct tail only (txn-frac 0 — the intent
lifecycle did not exist). They remain as committed history with
their configs echoed in-file; the reframed matrix replaces them.


- m1-*: pando alone, Measurement 1 (write amplification,
  durable-semantics commit latency, throughput) across the epsilon
  dial and the sync posture.
- m2-*: pando alone, Measurement 2 (space amplification under a
  long-lived pin) at the 1/5/15-minute pin schedule (§The
  measurements), maintenance active.
- m3-*: pando alone, read phase (point/scan/chg-horizon) after the
  write trace.
- m4-*: pando alone, bulk build (fresh-region loader); additionally
  predates the logical bulk corpus — its logical= column carries
  the old encoded key widths.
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
22.4→13.7, pebble 9.2→6.4 at 30k) — bracket knobs, never constants
(§Method).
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
the best-case bracket inverted. The design response these numbers
demanded — pin-aware reclamation — landed in the reclamation
program; the r2-m2 tables measure the result.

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
