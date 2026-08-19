# Comparison-suite results

EVERY run below is SUPERSEDED by the MVCC reframe (charter
§Superseded runs): they predate the encoding-fidelity arms (default
comparer, unframed keys, minimum-format store, WAL-on-only) and the
logical-op trace (per-op HLC, shared denominator, collapsed index
hash), and all ran the direct tail only (txn-frac 0 — the intent
lifecycle did not exist). They remain as committed history with
their configs echoed in-file; the reframed matrix replaces them.

Raw arm outputs, one file per run; every knob that shaped a run is
echoed inside its file (self-describing per the harness contract).
Collected on the quiet box (Hetzner AMD Ryzen 5 3600, /root/pando-git
at the engine commit named in each collection's commit message). The
swap decision is reasoned from the joint table per
docs/issues/pebble-comparison.md.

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
