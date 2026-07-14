# Package architecture: the node algebra and its boundaries

Lands: when the package layout is drawn.

Settled direction from the design sketch, with the dispatch question
settled by measurement.

**The seam is the operation set, not the data.** The historical
btree/page mirroring came from drawing the boundary by noun; the tree
needs search, splice, split-point, iterate, build — all format-aware — so
both packages grew shadows of each other. Pando draws the boundary as a
node algebra: the closed set of page-granular operations the tree
requires of any node implementation, including the buffered-branch
operations (append-message, drain-buffer) from day one.

**Packages and arrows.** `internal/node`: the algebra plus the layout
implementations; imports nothing; operates on one page's bytes with
extent access injected as a comparator (see
cursor-and-page-tier-lessons). `internal/tree`: descent, copy-on-write
orchestration, rebalance, cursors, buffer-flush policy; format-blind;
defines the PageReader/PageWriter interfaces it consumes. `internal/pager`:
mapping, slab, map-write windows, allocation, retired-page log, epochs,
commit I/O; satisfies tree's interfaces; wired by the root package — tree
never imports pager. `internal/file`: meta slots, recovery. Root package:
the only public surface, derived from the two consumers' call lists.

**Dispatch: interfaces, page-granular — measured, not assumed.** Same
operation (segregated skip search), four strategies, Ryzen count=10:
direct 109.9-114.7ns; interface 112.0-116.6 (+~2ns, ~1.7%); generic with
an inlinable body ±0; generic with a non-inlinable body — the honest
emulation of Tree[B, L] over a real tree package — 118.0-121.9
(+~7%, the slowest of the four: gcshape dictionary calls cost ~4x an
itab call). Go inverts the Rust trade: the generic form pays virality AND
runs slower, and per-tree layout choice is runtime data so the API must
erase to interfaces regardless. Rule: dispatch frequency never exceeds
page-operation frequency — no per-entry virtual operations in the
algebra. Escape hatches if ~2ns/op ever matters: profile-guided
devirtualization (no code change), or mechanical codegen of instantiated
trees from the algebra (the closed operation set keeps that a template
job). The benchmark lives in the spike harness for re-running against
future toolchains.

**Inner-loop sharing: duplicate, don't abstract.** The layouts share
pure helpers (lcp, compareLCP) as plain functions; the ~200-line splice
and scan bodies are duplicated per layout and kept honest by per-layout
property tests. Generics at the consumer-typed surface are deliberately
undecided (not inherited from the sibling engine yet).

**Open at design time**: the cursor position POD's shape across layouts;
whether epochs/snapshots stay in pager or split into an mvcc seam;
registry placement (see consumer-tree-mapping).
