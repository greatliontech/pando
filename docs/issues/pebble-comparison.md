# Pebble comparison suite: the protodb-shaped measurements

Lands: when the write path, snapshots, and reclamation exist to
measure — after build-out and first-principles optimization, not
before.

Framing: pando is a product in its own right; this comparison informs
the protodb-swap decision, it is not a build gate. The engine is built
and optimized first (benchmarks, profiling, gmdb as reference); these
measurements then put pando and Pebble on identical traces so the swap
decision rests on numbers rather than architecture priors.

The shared input is the protodb workload trace produced by protodb's
kv-seam recording wrapper (their plan chunk 1.5); until that lands, a
synthetic generator matched to the distributions below stands in, with
a re-run against the real trace when it exists.

## The workload shape being modeled (from protodb's structure)

- Writes arrive as raft-apply BATCHES: one atomic multi-tree batch per
  Update, touching data + index + meta trees (protodb: one kv batch per
  applied entry, lastApplied included).
- Keys are HLC-version-suffixed: a logical key's versions are
  byte-adjacent; new versions are inserts NEXT TO existing keys (high
  key locality — B-epsilon's best case, LSM's least-advantaged case).
- Reads: point-gets at a version floor, ordered scans (index walks, FK
  probes), and changed-since-T scans over the chg tree. The read path
  takes no snapshots (HLC filtering plus readhorizon leases) — pins come
  only from the maintenance-class consumers below.
- Long-lived pinned snapshots: backups/exports/movement cuts, full
  version-GC passes, and consensus snapshot streams to slow followers
  hold a consistent view for minutes while writes continue.
- Value sizes: small-to-medium documents plus tiny index entries (real
  distributions come from the trace).

## Measurement 1 — write amplification under the apply-batch pattern

Question: where does COW + B-epsilon buffering + batch commit land on
physical-bytes-per-logical-byte and commit latency on protodb's write
shape, vs Pebble on the identical trace?

Setup: the engine accepting the trace's batch stream; epsilon dial at
{off, mid, high}; page sizes {4K, 16K}. Rival: Pebble with a WAL, same
trace, same box.

Measure, per config: (a) write amp = physical bytes written / logical
bytes committed (count root-path copies, buffer flushes, meta swaps;
Pebble side: WAL bytes + flush + compaction bytes from its metrics);
(b) commit latency p50/p99 at trace batch sizes; (c) steady-state
throughput over a long run (LSM compaction debt vs COW steady behavior —
run long enough for Pebble to reach compaction steady state).

Interpretation guard: report the STACK view too — Pebble's WAL bytes are
work the raft log already does in protodb (protodb's needs analysis
already fixes the no-double-WAL posture: under raft, engine durability
may lag committed applies, recovery replays entries strictly above the
durable lastApplied, and the truncation floor is the durable applied
root); show write amp with and without the WAL column so the
double-durability elimination is visible, not asserted.

## Measurement 2 — space amplification under a long-lived pin

Question: what does a pinned snapshot cost while writes continue?
(Epoch reclamation cannot reclaim pages reachable from a live root;
protodb pins for backups/exports/movement cuts and GC passes.)

Setup: steady overwrite/version-append at trace rates; pin a snapshot
at t0, hold for {1, 5, 15} minutes, release; measure file growth during
the pin and reclaim behavior after release. Rival: Pebble under the
identical schedule using the plain seqnum snapshots protodb actually
takes — its substrate audit (@ 10b0ea09) found EFOS wired nowhere,
parked as a pure optimization — with an EFOS arm added as Pebble's best
case so the comparison brackets both.

Measure: (a) bytes-on-disk over time (growth slope during pin);
(b) post-release reclaim time-to-baseline; (c) any write-path latency
effect while pinned. A bad slope feeds a design response (e.g.,
pin-aware reclamation) and the swap decision's loss budget either way.

## Further comparisons, same posture

Scan/changed-since-T quantification (the gains side), bulk fresh-region
build vs Pebble ingest at snapshot-install sizes, fsync-per-commit vs
group commit for the embedded (non-raft) mode. The eventual swap
acceptance: pando adapter passes protodb's kv conformance + full bench
suite at the seam vs the frozen Pebble baseline + DST green, judged
against acceptance criteria settled once the numbers exist
(regression budgets + accepted losses, stack-view).
