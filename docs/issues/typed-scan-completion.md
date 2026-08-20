# Complete the typed-scan collapse: Reach and the child walk

Lands: 16g2.

The relocation walk's ref enumeration moved to the node tier's
header-only typed scan (ExtentRefs/SepExtentRefs); two enumeration
paths still pay full DecodeAll per node:

- `Tree.Reach` (the sweep's mark phase, the scrub's itinerary)
  enumerates refs through `nodeRefs`/DecodeAll — whole-tree per
  invocation, but low duty (sweeps are quarantine-gated, scrubs run
  at ScrubEvery), which is why it did not make the steady-state cut.
- The relocation walk's CHILD enumeration (`nodeRefs(wbuf, false,
  nil, nil, kid)`) runs `branch.DecodeAll` — full key reconstruction
  — purely for the pointers; branch nodes are ~fanout⁻¹ of the walk
  volume. A header-only kid walk needs a `Branch` accessor for
  per-separator pointers (only Ptr0/SetChild exist).

Both collapse the same way as the landed half: a visit-offset walk
per layout, remap/read/enumerate as consumers, refs-vs-decode
differentials as the divergence guard. 16g2's circuit-walk redesign
rebuilds `reloWalk.node`'s traversal anyway — the kid fast path
belongs in that change; Reach converts mechanically once the Branch
accessor exists. Completing the collapse also lets `nodeRefs` shrink
to (or vanish into) a child enumerator, restoring visit.go's
one-enumeration claim without the carve-out its preamble now states.
