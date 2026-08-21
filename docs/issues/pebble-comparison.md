# Pebble comparison suite: the protodb-shaped measurements

Lands: 15.

Framing: pando is a product in its own right; this comparison informs
the protodb-swap decision, it is not a build gate. The engine is built
and optimized first (benchmarks, profiling, gmdb as reference); these
measurements then put pando and Pebble on identical traces so the swap
decision rests on numbers rather than architecture priors.

## Workload authority

The workload is derived from protodb's kept-current substrate
contracts, not from priors:

- `~/repos/github.com/greatliontech/protodb/docs/substrate/kv-contract.md`
  — what any storage engine backing protodb must provide (the seam
  both arms fill). Keyed requirements cited below as K/B/D/P/S/T/PR/G/H.
- `~/repos/github.com/greatliontech/protodb/docs/substrate/consensus-contract.md`
  — what the consensus layer provides above it. The consensus
  substrate is tugboat (`../tugboat`), whose custom raft store — the
  tugboat WAL (`tugboat/docs/specs/wal.md`) — is the system's durable
  log. C2 (batched applies, lastApplied atomic with batch effects),
  C7/C8 (durability barrier before snapshot/compaction floor).
- protodb's `docs/specs/mvcc.md` (§Snapshot reads, §Scan reads,
  §Intents) for the exact read-funnel and intent-lifecycle shapes.

The shared input is a synthetic trace matched to those contracts; a
re-run against protodb's real recorded trace replaces it when their
recording wrapper lands.

## Encoding fidelity (K2 — protodb owns the encoding per engine)

Each arm runs protodb's production encoding for that engine class —
anything else measures a strawman:

- Pebble arm: the split comparer (replicating
  `protodb/internal/storage/kv/pebblekv/comparer.go`,
  `protodb.mvcc-comparer.v1` semantics): versioned keys framed
  `logical ∥ 0x00 ∥ HLC(12B, plain) ∥ 0x0d`, Split-aware compare with
  reversed suffix ordering (newest first), prefix bloom filters
  (10 bits/key), the HLC block-property collector, store created at
  FormatNewest. Plain keyspaces (meta/txn/intent/chg) unframed.
- pando arm: bare bit-inverted fixed-width 12-byte HLC suffix
  (SuffixWidth 12 — the byte-lex route K2 licenses), per-keyspace
  trees (data/index/meta/chg/intent — pando's native idiom).

Same logical ops, per-arm key encoders; logical-byte accounting uses
each arm's own encoded lengths (each engine is charged the bytes its
production encoding makes it carry).

## Durability postures (D1/D2 under tugboat)

The tugboat WAL is the system's log: engine durability may lag
applied batches (D1); the one hard requirement is the durability
barrier (D2) — one call after which every applied batch is
crash-durable — invoked before tugboat truncates its log. The
`-checkpoint-every` cadence stands in for the truncation cadence.

- pando: anchored commits; barrier = the anchored root sync it
  already runs on that cadence.
- Pebble, two contract-licensed configurations (both measured):
  - `wal-mode=nosync` — today's protodb shape: Pebble WAL on, NoSync
    batches, barrier = Sync commit on the cadence. The stack view
    reports write amp with and without the WAL column (under tugboat
    the engine WAL duplicates work the log already did).
  - `wal-mode=disabled` — the D1-exploiting shape: DisableWAL, crash
    loses the memtable and recovery replays tugboat's log above the
    recovered durable lastApplied; barrier = Flush on the cadence.
    Measures directly what the no-WAL column estimates — and the two
    are NOT interchangeable: review measured the disabled amp above
    the estimate even at cadence 0, from at least two interacting
    drivers (the cadence Flush reshaping the LSM into small L0
    tables, and the WAL-less path's higher write rate driving more
    background compaction per batch); no single mechanism explains
    the gap, so neither column substitutes for the other.
    `-checkpoint-every` is a BRACKET axis for this mode, never a
    constant: the disabled amp is a function of the cadence×memtable
    interplay (review measured a ~5.6x amp swing across cadences
    16→1024 on one collection, flush column constant — the whole
    swing is compaction), while nosync is cadence-invariant. Caveats
    carried per run: with DisableWAL, Pebble's
    Metrics.WAL.BytesWritten is a DERIVED number (flush input + WAL
    size) and would report nonzero — the arm zeroes the column by
    construction and marks the with/no-wal columns intentionally
    equal; under nosync the wal column is likewise Pebble's derived
    estimate, not measured device bytes. Barrier-latency columns are
    posture-labeled: the nosync barrier is a full Sync commit (batch
    apply included), the disabled and pando barriers are
    barrier-pure — the report names which.
- Secondary: fsync-per-commit (`-sync`) for the standalone embedded
  (non-consensus) mode, both engines.

## The write stream (B1/B2, mvcc.md §Intents)

Apply batches: one atomic multi-keyspace batch per applied entry —
data versions + index entries + change-feed entries (+ lastApplied),
exactly B1's unit. The replicated tail's intent lifecycle is part of
the stream: a txn-fraction of logical writes go through intent-set
(plain `intent/` key, an IntentValue-sized envelope) in one batch
and resolve `resolve-delay` batches later — version write + index
entries (+ chg) at the RESOLVE batch's commit TS, intent delete
(deferred while a newer intent on the same key is pending), and at a
txn's last write its txn-record set, cleaned another delay later.
The set-then-delete churn is a real engine differentiator (LSM
tombstones + compaction vs in-place tree deletes) and it moved the
two arms' write-amps in OPPOSITE directions when measured — so
txn-frac and txn-writes (writes per txn record) are BRACKET knobs,
never constants: read cross-arm amp only across the bracket.
Index maintenance is diff-based per indexes.md (an update that
changes an indexed value tombstones the stale entry's key —
a one-byte sentinel version, protodb's own marker — and inserts
under the new value's key; unchanged entries write nothing),
modeled by index-churn: the per-slot probability a repeat write
changed that value, a bracket knob with no contract constant
(default 0.5). Runs differing on index-churn are not
index-volume-comparable. Every run collected before this axis
modeled index maintenance as SAME-KEY version re-insert on a fixed
key population — precisely the version-append adjacency shape a
suffix-ordered tree is tuned for; the faithful stream converts
that into scattered inserts over a growing key population (~5.3x
keys at default churn, ~43% fewer index value bytes, no setting
reproduces the retired stream). Prior index columns (the 42-43% /
~95x-~125x attribution figures, the eps-*/rt-* index tables) are
superseded for index reading — the shape changed, not merely the
level. Era is machine-detectable: post-axis runs echo index-churn. The
end-of-run intent/txn residue is a cross-arm oracle (deterministic
trace ⇒ identical residue; both arms print it). Version-append
share, batch sizes, doc sizes as echoed per run.

## Measurement 1 — write amplification under the apply-batch pattern

Question: physical-bytes-per-logical-byte, durable-floor latency, and
steady-state throughput on the contract write stream, per posture
above, epsilon dial {off, mid, high} on the pando side.

Measure, per config: (a) write amp (per-engine physical accounting:
pando WrittenBytes; Pebble WAL/flush/compact/ingest metric columns,
stack view); (b) batch latency p50/p99 plus the barrier cost
attributed to its triggering batch; (c) steady-state throughput over
a run long enough for the LSM to hold a stable compaction-debt
plateau (report debt-at-end; a short run's amp is deflated by
deferred work).

## Measurement 2 — space amplification under a long-lived pin (P1/P2)

Question: what does a pinned consistent view cost while writes
continue? (P1 consumers: version-GC pass, movement/backup cut,
consensus snapshot sender. P3: the read path itself takes no pins.)

Setup: the contract write stream; pin at t0, hold {1, 5, 15} minutes,
release. Rival: Pebble plain seqnum snapshots (what protodb takes
today) plus an EFOS arm as Pebble's best case. Measure: growth slope
during pin vs trend, post-release reclaim to baseline, write-path
latency while pinned.

## Measurement 3 — the MVCC read funnel (K4/K5, P3, mvcc.md reads)

Reads are version-filtering at a read_ts, no snapshots. Both arms,
warm store after the write phase:

- Point reads at read_ts = now and at a past read_ts (version-depth
  sensitivity): seek `K ∥ suffix(read_ts)`, newest version ≤ read_ts.
  Pebble: SeekPrefixGE (prefix bloom, K5). pando: tree seek.
- Version-collapse scans at read_ts over logical spans: one version
  per logical key, skip the version run (K4 — Pebble NextPrefix;
  pando cursor seek-skip). Span sizes {50, 500}. Two scan classes:
  logical-scan over the doc keyspace and index-scan over the index
  keyspace (probes derive term hashes through the trace's own
  IndexLogical — one home, so probes cannot drift from the corpus).
  The index class prices index-tree buffering's read tax — a
  pando-vs-pando question (cross-arm index columns are dominated by
  the 24B values); note its keyspace coverage per probe count
  differs from the doc class's. Point reads remain doc-keyspace
  only.
- changed-since-T over chg/ (K3: byte order = time order, no engine
  help).

Measure: p50/p99 per op class (point reads per OUTCOME — a
bloom-pruned miss and a block-read hit are different operations, and
the hit rate is a function of run length, so point columns are not
comparable across different -batches), keys/s, entries/s. Point-read
postures are each engine's production per-call Get shape (protodb's
Pebble Get opens and closes a bounded iterator per call — nothing is
pooled), stated in the report. PR1's read-side pruning (the HLC
block-property FILTER on past-ts reads) is exercised by NEITHER arm —
faithful to protodb today, whose read paths do not wire the filter;
the past-ts numbers are today's-protodb numbers, not Pebble's
pruning ceiling (the filter is a named unbuilt axis below).

## Measurement 4 — bulk build vs ingest (S2/S7 — snapshot install)

pando fresh-region Load vs Pebble external-sstable build + Ingest on
the identical LOGICAL sorted corpus, each arm encoding with its
production encoding (the same K2 rule as the batch trace); the
Pebble bulk arm runs the mvcc engine configuration (split comparer,
bloom, HLC collector) with the store format bracketed by
-bulk-format. Both durable on return. Write amp (both denominators),
ns/pair, install placement (clean bottom-level or not), readback
validity.

## Unbuilt (named unmodeled axes — tracked here)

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

## Superseded runs

results/ runs collected before the encoding-fidelity and wal-mode
sections above (m1/m2/m3/m4/j1: default comparer, unframed keys,
minimum-format store, WAL-on-only; m4 additionally predates the
logical bulk corpus — its logical= column carries the old encoded
key widths) are superseded by the re-run under
the corrected arms; they remain committed history with their configs
echoed in-file. The supersession also covers the trace's semantic
changes in the reframe: one commit HLC per apply batch (was one per
op), per-arm encoded logical-byte denominators (was one shared
column), and the joint (logical, entry) index-term hash — the old
runs' logical= columns are not comparable with the new ones.

## The swap acceptance (DECIDED)

Decided by the user, 2026-08-21: pando is protodb's storage engine
and the only one. The remainder of this section is the historical
ordering record; the corpus's role is now the reference baseline.

Ordering (user decision, 2026-08-20): the acceptance call is
deferred until pin-aware reclamation (the active plan's chunk 16)
lands — the decision then reads final numbers including the pin
axis's design response. The index-buffering dial stays a documented
per-tree choice with both sides priced (write -10.6% amp / -24%
batch p50 vs 3.5x index-scan tax at now — pre-index-churn-era
figures, superseded per §The write stream; the final collection
re-prices both sides); its default is settled by
protodb's real workload mix when recorded traces exist.


pando adapter passes protodb's kv conformance + full bench suite at
the seam vs the frozen Pebble baseline + DST green, judged against
acceptance criteria settled once the numbers exist (regression
budgets + accepted losses, stack-view).
