# Per-tree page geometry

Lands: 9 (the adoption measurement closes this direction).

Small pages for scattered-write trees attack COW granularity itself —
the index residual's root (a 4K page rewritten per ~24B entry).

KILL CRITERION CLEARED at 2K — both clauses (spike:
spike/idxleaf/geometry_test.go; engine-tier tax legs incl.
maintenance-off controls: comparebench/results/geomtax-* and
geomtax-nomaint-*; recovery if the spike is deleted:
git log --all -- spike/; numbers in the chunk commit messages):
byte clause met on every scattered-arm bracket at 2K (worst-case
tree-size quantization; clustered flat at 2K — per-tree choice
confirmed); tax clause bounded to [0.87, 1.24]x of the 4K baseline
by the controlled page-size legs; 1K FAILS TO CLEAR by projection
([0.81, 2.11] crosses the 2x bar) — the adoption measurement
decides it. Large pages measured as the anti-recommendation (16K:
~2.4x amp, ~7.8x scan on a deep-chained scattered tree).

MECHANISM DECIDED: unit-denominated allocation (specced —
file-format.md §"Allocation units and node geometry",
reclamation.md REQ-reclaim-log, overview.md terms). Candidates
enumerated and scored on correctness/robustness/efficiency/quality
(effort excluded, per the Method rule this decision minted):

- Naive control — a globally smaller page size, no per-tree axis
  (what the geomtax legs measured directly): rejected — a global
  2K taxes the clustered/burst trees the per-tree charter exists
  to protect (the spike's clustered arm measured flat-to-negative
  at small geometry).
- Sub-page slotting: keeps the single-unit durability core but
  manufactures a half-dead-page waste class whose ONLY repair is
  bespoke compaction — rejected: the unit design's analogous class
  (a partially-live block holds its free remainder out of service
  under the block-cohort rule) is bounded the same way but heals
  through ordinary interval coalescing and the existing defrag,
  with no mechanism added for it.
- Buddy/variable pages: dissolves the waste class but introduces
  size-class structure (split/merge states, class-aware
  conservation) into the tier where a fault is data loss —
  RETIRED BY SUBSUMPTION, with two named caveats: (1) external
  fragmentation under mixed run lengths is real but buddy does not
  bound it either — the defrag circuits are the bound in both
  designs; (2) buddy's aligned classes would supply intrinsically
  the alignment the unit design imposes as a serving predicate
  (the block-cohort rule and the window path) — the residue buddy
  keeps, priced and accepted.
- Unit denomination (chosen; the aligned-serving hybrid of it
  adopted via the block-cohort rule): every reference and
  reclamation interval in a fixed 1-4 KiB unit; a node is a
  contiguous unit run sized per tree (registry NodeSizeExp);
  writes are whole owned blocks (REQ-format-block-cohort — device-
  level COW preserved exactly); vacated nodes retire as ordinary
  intervals and adjacent frees coalesce in the existing pool
  algebra. Single-unit invariant preserved at a finer grain; the
  partially-live-block class bounded and healed by ordinary
  coalescing/defrag (no bespoke repair); per-tree geometry fully
  general. Breaking wire
  change (clean break, pre-v1, no installed base; format version
  2; the public Options/stats surface renames at implementation).
  The cleared 2K byte clause now carries a PACKING TERM: a commit's
  sub-block nodes save device bytes only insofar as the batch packs
  several of its own into each owned block — the adoption
  measurement prices it (chunk 9's device-blocks denominator) and
  the criterion's standing is subject to it.
  Efficiency note carried to chunk 7: contiguity demand moves from
  the rare extent path to EVERY node allocation, and mixed
  geometry is run-length interleaving — the servable-fit /
  targeted-reclaim / defrag load re-measures on the hot path, and
  block-granular serving of sub-block frees rides the same
  predicate.

What remains — the active plan's implementation chunks: pager unit
re-denomination with the reclamation invariants re-verified at the
finer unit (DST re-run); per-tree node size through node/tree/
registry; the adoption measurement confirming the 2K bracket
in-engine and deciding 1K.

Composition: orthogonal to encodings and transforms; subsumed by
the log-structured shape for any tree that adopts it.
