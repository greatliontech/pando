# Per-tree page geometry

Lands: user decision.

Small pages for scattered-write trees attack COW granularity itself —
the index residual's root (a 4K page rewritten per ~24B entry).
Options, smallest lift first: per-tree page SIZE (registry field;
the pager's mapping/allocation is globally page-granular today — the
honest hard part), sub-page slotting (several logical nodes per
physical page — no pager change, node-tier addressing change),
variable-size pages (Umbra-style buddy classes — the largest pager
redesign).

KILL CRITERION CLEARED at 2K — both clauses (spike:
spike/idxleaf/geometry_test.go; engine-tier tax legs incl.
maintenance-off controls: comparebench/results/geomtax-* and
geomtax-nomaint-*; recovery if the spike is deleted:
git log --all -- spike/; numbers in the chunk commit messages):

- Byte clause MET: the drain-model projection from a consistent
  half-loaded buffered page state, worst tree-size quantization
  across the sampled 1e5-1e7 band, clears >= 20% on every value
  bracket of both scattered corpus arms at 2K (1K roughly doubles
  it; clustered at the 24B bracket is flat at 2K — scattered-shape
  trade, per-tree choice confirmed). Upward validation is stated
  weakly and honestly: the 8K engine index-byte ratio is NOT
  CONTRADICTED by the model band (a null model lands at the same
  place). At 16K the model overpredicts, which admits two
  readings — a favorable engine quantization band (the 2K win
  understated) or general model P-oversensitivity (the 2K win
  overstated, and the byte margin is 2 points) — one point cannot
  separate them; the adoption measurement does.
- Tax clause MET at 2K by a bracket, not a point: the
  maintenance-off control legs put the d8 index-scan p50 at
  ~125/~157/~973 microseconds for 4K/8K/16K (the trend is
  maintenance-invariant and therefore geometry). Fitting the
  three-term family a/P + b*P + c (leaf-boundary / window / fixed,
  all nonnegative) to the controlled 4K->8K step bounds the 2K tax
  to [0.87, 1.24]x of the 4K baseline — inside the <= 2x bound
  even at the adversarial corner (the per-page term is capped by
  the step itself: halving the leaves a span touches while cost
  rises 26%). The 16K point is super-linear — the sidecar-page
  column collapses ~71.8k/26.1k/9.4k across 4K/8K/16K, the
  chain-capacity regime shifting with the window — and is excluded
  from the linear fit; the same family mispredicts 16K by ~4x at
  4x the page size, which is exactly why the verdict is a bracket
  over a one-octave extrapolation and never a point.
- 1K FAILS TO CLEAR by projection: the same family gives
  [0.81, 2.11]x — the bracket crosses the 2x bar, so 1K requires
  an in-engine adoption measurement before any 1K claim.

Measured anti-recommendation recorded alongside: LARGE pages on a
deep-chained scattered tree are severely taxed on both sides (16K:
amp ~22 vs ~9.4, index-scan ~7.8x, maintenance-off controls) — the
geometry dial matters in both directions, per tree. The 16K legs
also run a visibly different reclamation regime (released-pages
jumps ~2 orders), recorded with them.

What remains, user-scheduled: the mechanism choice among the three
options above, designed against the strategy-seam contract
(docs/specs/storage-strategies.md — geometry that varies per tree
moves page size under REQ-strat-registry-config at adoption), with
the adoption measurement confirming the 2K bracket in-engine and
deciding 1K.

Composition: orthogonal to encodings and transforms; subsumed by the
log-structured shape for any tree that adopts it.
