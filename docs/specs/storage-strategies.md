# Per-tree storage strategies

Scope: the contract any per-tree storage strategy must satisfy, the
composition rules over the per-tree configuration axes, the shape
vocabulary consumers declare trees against, and the per-shape floor
analyses that state every optimization target as distance from a
first-principles lower bound. This spec governs the strategy seam;
the mechanisms behind each strategy live in their own specs
(file-format for wire tiers, reclamation for maintenance) once
adopted.

The engine's stance (the first-principles charter): pando is
maximally optimal per declared tree shape. A tree is a
workload-shape contract — the consumer declares the shape, the
engine owns what optimal means for it, and every trade (zero-copy,
read tax, space) is opt-in per tree and priced. Consumers comply
with declared shapes; shapes never absorb regressions.

## Terminology

**storage strategy** (term): the complete per-tree configuration of
how a tree's content is laid out and written — its structure, leaf
and branch encodings, write-path amortizer, geometry, and
transforms — bound at tree creation and persisted in the tree's
registry record, except database-immutable file-head state (the
allocation unit, digest enablement).

**shape** (term): a named workload contract a consumer declares for
a tree — the statistical write/read pattern (key entropy, entry
size, version behavior, arrival order, read mix) the engine
optimizes that tree against. A shape is a premise about the
workload, never a configuration; the strategy is the configuration
chosen for it.

**write-path amortizer** (term): a mechanism that batches a tree's
scattered small writes into fewer page writes by buffering them
durably inside the tree — today the buffered-branch message tier
with its fence, drain, and sidecar-chain axes.

**transform** (term): a per-tree function applied to stored bytes at
write and inverted at read — compression, encryption — changing the
read-return contract for that tree from borrowed to owned bytes.

**floor** (term): the first-principles lower bound on a shape's
write, read, or space cost under this engine's root contract —
copy-on-write pages, single root swap, group commit — assuming
nothing about mechanism quality. Where a cost depends on a
workload premise rather than the contract alone, the floor analysis
says so and states the expected cost under the premise.

**distance-from-floor** (term): the ratio of a measured cost to its
shape's floor; the form write/read/space optimization targets and
kill criteria are stated in.

## The seam checklist

A strategy is an implementation against a known checklist, not an
ad-hoc integration. Each clause cites its standing requirement;
where a consequence is entailed rather than stated by the cited
clause, the entailment is marked:

- Copy-on-write discipline (REQ-core-cow): no in-place mutation of
  any page reachable from a committed meta; the write seam enforces
  this structurally — a committed page has no writable buffer.
- Commit atomicity and total order (REQ-core-commit-atomic,
  REQ-core-commit-order): a strategy publishes through the same
  single root swap. Entailed: a strategy-private publication step
  would be a second observable commit boundary, violating the
  single-swap clause.
- Snapshot isolation (REQ-core-snapshot-isolation): every page a
  strategy writes is versioned by root pinning. Entailed:
  strategy-private versioning would let a pinned view observe
  post-pin change.
- Recovery (REQ-core-recovery): the last durable meta denotes a
  complete state. Entailed: a strategy requiring replay, repair, or
  side state at open would make the durable meta incomplete.
- Retirement on unlink (REQ-reclaim-drop-tree,
  REQ-reclaim-range-delete, REQ-maint-sweep): every page a strategy
  unlinks is retired, never dropped; once retired, the reclamation
  ledger's conservation clause (REQ-reclaim-conservation) governs
  it.
- Structural-walk completeness (REQ-strat-walk-complete, below).
- Registry-persisted configuration (REQ-strat-registry-config,
  below).

> These clauses bind mechanically at the tree/pager interface seam:
> layouts are per-tree bound values, optional capabilities are
> detected by interface extension, and every linkage kind surfaces
> through enumeration the structural walks consume. A strategy
> introducing a new linkage kind extends that enumeration surface;
> one that cannot is unimplementable against this contract.

## Requirements

**REQ-strat-walk-complete** (invariant): Every page a tree's
strategy links — through child pointers, sidecar chains, extent
runs, delta chains, or any linkage a future strategy introduces —
MUST be enumerable by each structural walk: liveness reach (the
sweep), scrub, tree drop, range delete, and relocation — and
enumerated as its WHOLE unit run, never a head id alone (a
head-only enumeration classifies a live run's tail as leaked). A
linked
page a walk cannot enumerate fails that walk's own contract: the
sweep reclaims it while referenced, scrub leaves it unverified,
drop and range delete leak it, relocation strands a stale pointer
to it.

**REQ-strat-registry-config** (invariant): Every axis of a tree's
strategy configuration that can vary between the trees of one
database MUST be persisted in the tree's registry record and
honored from the record alone at open; no such axis may live only
in memory. A tree's pages are readable only under the exact
configuration that wrote them.

> Database-immutable configuration — the allocation unit and digest
> enablement of REQ-format-file-head and REQ-format-page-digest —
> is file-head state, not per-tree state; the per-tree node size is
> exactly an axis this requirement governs (the registry record's
> NodeSizeExp, file-format.md §"Allocation units and node
> geometry"). The record (REQ-format-registry-record) has six
> reserved `Policy` bits of headroom; a
> strategy whose configuration exceeds it forces a record-format
> widening — a wire-tier decision belonging to that strategy's
> adoption spec, gated like any format change
> (REQ-format-version-gate).

**REQ-strat-amortizer-exclusive** (structural): A tree MUST carry at
most one write-path amortizer. Two amortizers on one tree hold the
same write in two orderings — a branch-buffered message and a
second, leaf-attached drain in different orders than they arrived —
and a read can return the older value while every commit and
snapshot clause holds.

**REQ-strat-structure-replace** (structural): A tree adopting a
log-structured structure MUST replace its B+tree structure axes —
branch and leaf encodings, write-path amortizer — wholesale;
transforms and maintenance participation still apply. Half-tree,
half-log configurations are unrepresentable, not validated.

**REQ-strat-read-return** (behavior): The read-return contract MUST
be per-tree: a tree whose strategy applies no transform serves
borrowed slices per REQ-core-zero-copy; a transform-bearing
strategy declares owned-byte returns for its tree, and the
declaration is part of the tree's registry-persisted configuration.
A consumer can always tell, from configuration alone, which
contract a tree serves.

## The shape vocabulary

The per-tree configuration is an algebra of orthogonal axes, not a
knob pile. Axes, with today's values and the specced candidates
(candidates are named for the algebra's anticipated extensions;
none is contract until adopted):

| axis | values today | candidates |
|---|---|---|
| structure | B+tree | log-structured (replaces the B+tree structure axes) |
| version suffix | fixed width 0..N (`SuffixWidth`) | — |
| leaf encoding | interleaved, segregated (`LeafType`, `GroupTarget`) | trie leaf, posting-run leaf |
| branch encoding | plain, segregated, buffered (`BranchType`) | — |
| write amortizer | none; buffered messages with fence, drain policy, sidecar chain depth 0..255 | — |
| geometry | per-tree node size over unit-denominated allocation (file-format.md §"Allocation units and node geometry") | — |
| transform | none | compression, encryption (compose in that order) |

Composition rules: axes compose freely except as the requirements
above constrain — one amortizer per tree
(REQ-strat-amortizer-exclusive), log-structured replaces the B+tree
structure axes (REQ-strat-structure-replace), any transform moves the
tree to owned-byte reads (REQ-strat-read-return). A history-store
split is not an axis: it is two trees under one logical
configuration, each with its own strategy — its contract is
history-store.md.

The declared shapes — the vocabulary consumers write tree contracts
in. Each names its statistical premise; the engine's obligation is
optimality against the premise, not against arbitrary use:

- **point-versioned**: scattered logical keys under a version
  suffix; writes are version appends adjacent to their logical
  key's run; reads are newest-≤ point lookups and version-collapse
  scans. (protodb's data tree.)
- **scattered-tiny**: high-entropy keys, entries of tens of bytes,
  heavy insert+tombstone churn; reads are collapse scans and point
  probes. (protodb's index trees — the shape the LSM structurally
  wins.)
- **scattered-ordered**: high-entropy keys with order-probe reads —
  strict predecessor and successor seeks — and batchy but scattered
  writes; borrowed-value reads on the hot path. (mindns's NSEC3
  tree, whose hashed chain order makes seeks the read primitive.)
- **append-ordered**: keys arrive in byte order at the right edge;
  reads are ordered range scans from a cursor. (protodb's change
  feed; mindns's changelog — serial-keyed IXFR deltas; logs.)
- **read-hot**: read-dominated with borrowed-value reads on the hot
  path; writes batchy and localized. (mindns record trees.)
- **small-hot**: trees small enough that height, not layout,
  dominates; point ops. (protodb's meta, txn, and intent trees;
  mindns's metadata tree.)

Bulk install is a build path, not a shape: any tree, whatever its
declared shape, may be built by the sorted bulk loader and then
served under its shape's read contract — the strategy bound at
creation governs both phases, and the build path's floor is
analyzed below alongside the shapes.

## Per-shape floor analyses

Parameters: `P` the tree's node size; `s` mean entry bytes (key + value +
per-entry overhead); `C ≈ fill·P/s` entries per leaf (the symbol
definitions here are this spec's cost vocabulary); `F` branch
fanout; `h` tree height; `W` buffer-window message capacity; `d`
sidecar chain depth; `n` writes per commit batch to the tree; `k`
distinct leaves a batch touches. Every group commit additionally
pays the publication floor: one meta write per group, plus, per
touched tree, the ancestor copy-on-writes shared by that tree's
writes in the group. For `k` leaves scattered among `L`, the
distinct-ancestor count is `≈ Σ_{j≥1} min(k, L/F^j)` pages —
approximately `k` whole ancestors at each level whose population
exceeds `k`, collapsing toward the dense limit `k/(F−1)` only as
`k` approaches the leaf count; a single write (`k = 1`) pays its
full `h`-page path. This is the shadow-paging cost the overview's
non-goals accept.

**scattered-tiny.** Unamortized floor: with `n` far below the leaf
count, each write COWs its own leaf — physical per entry `≈ P` plus
its share of the ancestor term above, amp floor `≈ P/s` leaf-only
rising toward `≈ 2·P/s` with one unshared ancestor level. At 4K
pages the trace's entry brackets (22-byte keys; values 0 or 24
bytes) put leaf-only `P/s` at ~82x (s≈50) to ~158x (s≈26). The
r1-era measurement of the unbuffered index arm — ~125x local amp —
sits between leaf-only and leaf-plus-one-ancestor at s≈50,
consistent with partial in-batch ancestor sharing: the unamortized
engine ran inside the floor band, with no mechanism-quality
headroom on that path. No direction wins on the unamortized path at
fixed geometry — amortizers close the distance to the floor,
geometry moves the floor itself. (No r2 index-local amp exists —
r2 attributes pages per tree but content per arm; the r1-era figure
is the last local-amp measurement and checks the floor's form only.
The r2 volume anchors: default-arm index 1,604,947 of ~3.88M
attributed tree pages, depth-8 arm 412,212 of ~2.68M.)

Amortized (buffered branches with sidecar chains), stated as the
expected cost under the shape's uniform-scatter premise, not a
bound: an entry descends `h` buffered levels; at each level it
pays (a) its share of the receiving children's COWs at drain —
`≈ P·F/((1+d)·W)` per entry when deliveries balance across `F`
children out of a chain-extended window of `(1+d)·W` messages —
and (b) the buffer and sidecar page production the drain term
omits — split between the append/spill path and the drain-side
rewrite of receiving interior nodes, priced by the measured
decomposition at ~42% of index pages (buffer ~32% + sidecar ~10%
against leaf ~58%). The model is directional:
deeper `d` has diminishing returns while read cost grows — but the
knee is measured, not derived. r2 measured index totals falling
1 / 0.60 / 0.39 / 0.24 across d=1/4/8/16 (slower than the model's
1/(1+d)), with the index-scan tax flat from d4 to d8 and a cliff
at d16 — the depth-8 knee is an empirical property of that
profile, and the model alone would have over-bought depth.

The log-structured comparison point for this shape is the leveled
LSM's policy cost — each entry rewritten once per level, dense in
runs, no page-granularity term — which is a mechanism cost model,
not a floor; its empirical anchor is Pebble's measured whole-arm
amp on the identical trace (the r2 baseline). The log-structured
direction's own kill criterion is stated in its ledger entry, not
here.

**point-versioned.** A batch's `n` writes touch `k` distinct
logical keys; suffix adjacency puts each version beside its run,
but distinct logical keys scatter: unamortized floor `≈ k` leaf
COWs plus the shared-ancestor term above per batch. With
cross-batch repeat locality but in-batch scatter, `k ≈ n` — this is
the COW page floor on data versions the r2 synthesis names as
residual. Amortization obeys the same algebra as scattered-tiny;
measured: buffering is net-negative for burst-local workloads, so
epsilon-off stays free — an unbuffered tree pays nothing for the
buffered option existing (REQ-format-buffered-branch's layout
separation).

**scattered-ordered.** Write floor as scattered-tiny's unamortized
form with `n` batchy (zone-update bursts); read floor as read-hot's
— the seek primitive costs one descent (`h` touches; a boundary
landing touches the adjacent leaf too). A transform forfeits the
borrow term exactly as read-hot prices it — opt-in per tree, never
foreclosed by the premise.

**append-ordered.** Right-edge arrival: a batch fills
`⌈n·s/(fill·P)⌉` fresh leaves once each plus one right-edge path
COW — amp floor `≈ 1/fill + h·P/(n·s) → 1/fill` at real batch
sizes. Any measured amp materially above `1/fill` on this shape is
mechanism overhead.

**read-hot.** Read floor: `h` page touches, zero value-byte copies
(the borrow), key reconstruction bounded by the restart group. A
transform forfeits exactly the zero-copy term: plus one decode and
one owned allocation per read — the priced trade of
REQ-strat-read-return. Write floor as point-versioned with `k`
small (batchy, localized).

**small-hot.** At heights ≤ 2 the floor is the publication floor
itself; layout choice is noise at this size. Plain branches and
interleaved leaves are already optimal; no research direction
targets this shape.

**The bulk build path (any shape).** Every page written exactly
once, packed: amp floor `= (1/fill)·F/(F−1)` — the leaf fill term
times the branch overhead of `L·F/(F−1)` total pages for `L`
leaves — measured 1.04 at 16K pages, at floor.

**Space, all shapes.** Live bytes/fill, plus a transient
retired-page inventory bounded by pin duration × write rate — the
reclamation contract's territory; r2 measures during-pin growth at
or below the write-rate trend with reclaim at release. A third
space axis is hot-tree density: the fraction of leaf bytes holding
non-newest versions, the quantity a history-store split targets —
its floor is workload-determined (the live version distribution),
so that direction's target is a measured density, not a derived
bound. Transform ratios are likewise corpus-empirical: compression
has no a-priori floor, and its criterion is a measured
ratio-versus-read-cost trade.

Write, read, and space targets for the research directions are
stated against these floors and the r2 reference baseline
(comparebench/results/JOINT.md): a direction proposes to close a
named distance-from-floor on a named shape and retires on its
pre-stated criterion if it cannot. Directions whose object is not a
floor distance — a transform's ratio trade, a split's density
projection — state their criteria as measured trades against the
same baseline.

## Design decisions

| Decision | Choice | Rationale |
|---|---|---|
| Strategy granularity | per tree, bound at creation, persisted in the registry record | trees are the shape contract; a database mixes shapes without global compromise |
| Shape authority | the engine owns what optimal means per shape; consumers declare and comply | prevents consumer-driven regressions from becoming engine contracts |
| Composition | orthogonal axes with three named constraints, illegal combinations unrepresentable where the encoding allows | a validated knob pile invites silent conflicts; an algebra makes them unbuildable |
| Targets | distance-from-floor, anchored to the r2 baseline | "faster" is unfalsifiable; a floor distance is |
| Amortizer budget | exactly one per tree | two durable reorder buffers on one keyspace cannot preserve arrival order without a merge protocol neither needs alone |
