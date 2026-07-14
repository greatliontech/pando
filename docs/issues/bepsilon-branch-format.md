# Buffered-tree implementation sequencing

Lands: when the tree implementation is planned.

The buffered-branch format work this issue originally declared is done:
spike (three stages, reviewed) and wire requirements in the file-format
spec (message buffers, buffer window, fence, sidecar, suffix bounds).

What remains parked is the sequencing obligation: the unbuffered tree is
the buffered tree's differential oracle — observable equivalence with
applies deferred — so buffered-tree implementation follows the plain tree,
and its correctness harness is the two-sided comparison, not unit tests
alone. Flush policy (when messages move, which child drains first) stays
workload-gated behind counters; the tree-tier model bounds it (full-drain
semantics were modeled; drain-fullest-child variants unexplored).
