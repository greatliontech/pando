# Sub-block units: the production throughput tax and its backlog plateau

Lands: user decision (the 2K-index adoption RETIRED by its
criterion — comparebench/results/GEOMETRY.md — but sub-4K units
remain public capability; this record prices their serving cost for
any consumer that opens them, gathered on the box at the canonical
d8 comparison workload, 30k batches, unit 2048, index tree at 2K
nodes, other trees at 4K).

The steady configuration (no pairing; the peel's servable-block
demand): throughput 280 b/s vs the 4K baseline's 509 (a ~1.8x tax;
whole-run p50 553µs vs 356µs, and 677µs in the final plateau
window per the reclaim series), physical bytes at parity (10.47 vs
10.53 GB; content write-amp 9.22 vs 9.27), index physical bytes
-10.9% (1.49 vs 1.67 GB — BELOW the direction's >= 20% criterion),
retired-page log ~410 MB vs 178 MB. The listed backlog RAMPS to a
plateau of ~44k entries (segments ~330) over ~20k batches and holds
flat thereafter — the stranded sub-block fragment population
saturating where mate-completion (a fragment serves when its
block-mate's node is next rewritten) balances production.

The tax's mechanism: several per-commit walks are O(chain) —
sumListed at publish, the defrag candidate pass, the pull chase's
traffic over a 4-5x deeper steady backlog — all fine at the 4K
baseline's ~10k-entry chain, priced at the 2K plateau's ~44k.

Alternatives measured and REJECTED at the same workload/horizon
(both re-listed churn faster than they closed the phase gap, at a
~0.2% mate-hit rate — a fragment's mate retires uniformly any time
in the future, not phase-locally): compose-time mate pairing with a
bounded scan (56 b/s, backlog 105k and climbing, log 1.24 GB, phys
+7.5%) and with an exact-match unit index (40 b/s, log 695k units —
the whole pool cycles through the chain per commit, so the index
churns its full population each commit).

If a consumer adopts sub-4K units: the walk costs are the
optimization surface (an incremental listed-units account for the
publish stat; the forward chain walks already share one iterator —
walkChain in internal/pager/rpl.go). The capacity-parity re-judgment RAN
(d12/d16 at 2K): the byte clause passes there (-34.6%/-41.2%) but
the scan tax fails (comparebench/results/GEOMETRY.md — the
retirement's record). The reclaim series (-reclaim-series on the
pando arm) is the instrument; raw runs: comparebench/results/c9*.
