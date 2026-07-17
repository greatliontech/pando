# Per-transaction descent hints for correlated point reads

Lands: 8 — the found-fast-path half landed with the cursor tier
(probe the remembered leaf, hits are proof-positive by routing
uniqueness, adaptive miss gate erases the scattered-workload cost:
correlated 273ns vs 519ns baseline, scattered unchanged); what remains
is the containment variant below — covering misses too — and the
rightmost-leaf write hint, both measurement-gated on the optimization
pass.

One DNS query is 4-8 point gets within one snapshot against one tree, and
the keys are spatially correlated by construction: under the
reversed-label codec, the ancestor walk produces keys that are prefixes
of each other, so their leaves are adjacent or identical; the node-info
and glue gets land nearby.

A per-transaction hint — remember the last visited leaf and its key
range, check containment before descending — turns gets 2..n of a query
into a range check plus the in-leaf search, skipping branch descents
almost every time. Cost when the hint misses: one comparison against the
leaf bounds.

The write-side sibling rides along: a rightmost-leaf hint, so inserting
a new maximum skips the descent entirely. The right-edge split policy
it pairs with landed with the tree tier (append detection rides the
descent today); the hint is the remaining latency half for
append-shaped trees (change feeds, changelogs).

Measure with the DNS query shapes (the grove reference PoC carries
bench_dns_test.go traces): the consumer's whole-query budget is ~1µs, and
each skipped descent saves depth × ~85ns of branch probes.

Rejected sibling, recorded so it is not re-proposed: bloom filters or
negative-lookup caches. A B-tree miss costs the same descent as a hit
(measured 114-145ns), the DNS nonexistence path is already point lookups
on the node index, and filters would add maintenance and memory for a
read-amplification problem this engine does not have.
