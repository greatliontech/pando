# CompactStep's per-step whole-log drain dominates steady churn

Lands: 14 — the composed pass owns cross-tier perf; this is its
opening maintenance item, measured on the quiet box.

The release design drains the entire floor-eligible retired-page log
into the pool before every CompactStep commit (the release computes
its boundary over pool-held pages; demand-driven pulls never surface
the tail), and full accounting re-retires the unused remainder at
that commit. Per step that is O(eligible log) pull + re-list work.

Quiet-box measurement (Ryzen 3600, BenchmarkMaintenance/steady-churn:
per op = one 40-key band delete + 40 puts + CompactStep(64)):
245.8µs/op measured mid-rework (before the drain landed), 1.322ms/op
at the landed design — the chunk-12 commit message's 246µs figure is
the stale pre-rework number; this doc is the correction of record.
sweep-healthy (239.9µs), scrub (323.6µs), and compact-converged
(2.087ms, fsync-bound) are unchanged.

Directions when it lands (whichever the box numbers pick):
- gate the pre-commit drain on a cheap release-feasibility probe (a
  live page at the frontier top makes the whole drain useless for
  release that step);
- bound the drain to the contiguity actually needed (pull until the
  top-of-pool run reaches the frontier or a live gap proves it
  cannot);
- amortize: drain every K steps, or only when the armed release's
  previous attempt made progress.
The correctness invariants (pool-coverage release, FIFO remainder
re-retirement) are untouched by any of these — they bound WHEN the
drain runs, not what it means.
