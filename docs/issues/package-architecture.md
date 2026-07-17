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

## The sketch (design input, not contract — signatures will live in code)

`internal/node` — one `Leaf`/`Branch` value per layout, bound per tree at
open; every operation page-granular:

    type Config struct{ PageSize, GroupTarget, SuffixWidth, InlineT int }
    type Pos struct{ Off, Idx, Grp uint16 }            // opaque POD, layout-interpreted
    type ExtentRef struct{ Page PageID; Len uint64 }   // u32 for keys per spec
    type TailCompare func(ref ExtentRef, keyTail []byte) int  // injected; node never reads other pages

    type Leaf interface {
        Search(c *Config, pg, key []byte, tc TailCompare) (Pos, bool)
        Value(c *Config, pg []byte, p Pos) (val []byte, ovfl *ExtentRef)
        Insert(c *Config, pg, key, val []byte, ...) bool      // false = split needed
        Delete(c *Config, pg []byte, p Pos) (freed []ExtentRef, ok bool)
        SplitPoint / Iterate / Build(dst []byte, src EntryIter)
    }
    type Branch interface {
        Descend(c *Config, pg, key []byte, tc TailCompare) PageID
        InsertSep / DeleteSep / SplitPoint / Build
        AppendMessage(c *Config, pg []byte, m Message) bool   // false = drain needed
        DrainBuffer(c *Config, pg []byte, sink func(Message))
    }

Load-bearing signature choice: mutation ops RETURN the extent refs they
unreference — the extent-conservation invariant made structural; a caller
cannot silently drop one, it must route them to Retire.

`internal/tree` defines what it consumes (dependency inversion; pager
satisfies, root wires, tree never imports pager):

    type PageReader interface{ Page(id PageID) []byte }       // mmap slice, borrowed
    type PageWriter interface {
        PageReader
        Shadow(id PageID) (PageID, []byte)     // CoW: fresh id + writable slab bytes
        AllocRun(pages int) (PageID, []byte)   // contiguous; slab OR map window — tree can't tell
        Retire(ids ...PageID)                  // into the RPL at commit epoch
    }

`internal/pager` (owns everything durability):

    Open(path, Options) / Acquire() Snapshot      // epoch-pinned root set
    Writer() *WriteHandle                          // satisfies tree.PageWriter
    Window(pages int) (Win, error)                 // fallocate + mprotect region
    type Win struct{ Base PageID; Bytes []byte }   // .Seal() -> PROT_READ before publish
    Commit(roots MetaDelta, mode SyncMode) error   // ordering, group commit, pipelining

Flow walkthroughs the boundaries were tested against:

- point get: descend via PageReader + Branch.Descend per level, then
  Leaf.Search/Value — the returned slice IS pager's mmap bytes, borrowed
  until the tx releases its epoch; ~depth+2 page-granular dispatches.
- put: read-descend, Shadow the leaf, splice; on false: SplitPoint + two
  Builds into AllocRun pages, separator inserted upward recursively.
- overflow tie: Leaf.Search exhausts resident bytes and calls the
  injected TailCompare — a closure tree built over PageReader; the node
  tier stays single-page-pure.
- bulk load / AXFR / backfill: tree.BulkLoad asks AllocRun; pager decides
  slab vs Window; node Build writes bottom-up into final pages; Seal,
  then commit publishes. Map-write windows invisible above pager.
- buffered flush: AppendMessage false -> DrainBuffer -> ordinary
  descents below that node; policy in tree, encoding in node.
- commit: root collects NewRoot()s + registry delta; pager.Commit owns
  write ordering; rung-2 parallel apply would parallelize above this
  call, never inside publication.

Sketch-level knob noted: Search+Value is two dispatches per get; merging
them is a one-line algebra change if it ever shows.
