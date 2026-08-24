# Sub-block units: the production throughput tax and its backlog plateau

Lands: user decision (whether the 2K geometry direction proceeds —
this record is chunk 9's measurement of record for the serving cost,
gathered on the box at the canonical d8 comparison workload, 30k
batches, unit 2048, index tree at 2K nodes, other trees at 4K).

The steady configuration (no pairing; the peel's servable-block
demand): throughput 280 b/s vs the 4K baseline's 509 (a ~1.8x tax,
p50 677µs vs ~370µs at plateau), physical bytes at parity (10.47 vs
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

If the direction proceeds despite the byte clause: the walk costs
are the optimization surface (an incremental listed-units account
for the publish stat; the walkFromCursor collapse in
consolidation-collapses.md), and the d8-at-2K buffering-capacity
confound (sidecar chains are node-sized — half the tuned capacity;
index node writes 1.78x) wants a capacity-parity arm (d16 at 2K)
before the byte clause is re-judged. The reclaim series
(-reclaim-series on the pando arm) is the instrument; raw runs:
box /root/c9v-nopair.{txt,csv}, /root/c9m-*.
