# Buffered (B-epsilon) branch format: spike and spec

Lands: before buffered-tree implementation begins.

Buffered interior nodes are in pando's identity (overview, first
paragraph) — in, not optional. This issue exists because the file-format
spec pins only the two unbuffered branch layouts and does not yet
represent the buffered form; that gap is declared here rather than
carried silently.

**What must happen, in order.** A layout spike with the same method as
the leaf and branch rounds — candidates: message buffer as append log vs
sorted mini-run; one buffer vs per-child partitions; buffer in the
branch's free gap vs sidecar pages; message encoding (op, key, value);
composition with the segregated branch's regions and with overflow
separators. Corpora are synthesizable today from the layered consumer's
own contracts (fulltext postings: one insert per unique token per
document; geo cell covers; multi-emit index entries) — no production
data needed for the format decision. Then the file-format spec gains the
buffered variant's wire requirements, superseding the branch-variants
clause to admit it.

**Sequencing is epistemic, not scope.** The unbuffered tree is the
buffered tree's differential oracle — its correctness claim is
observable equivalence with applies deferred — so implementation follows
the plain tree. The algebra already carries the buffered operations
(append-message, drain-buffer), so no package boundary moves.

**What stays workload-gated**: flush policy tuning only (when messages
move, which child drains first), instrumented by counters like every
other production-observable in this corpus.
