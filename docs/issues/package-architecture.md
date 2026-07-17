# Package architecture: the operation-set sketch

Lands: 4 — the page-tier portion landed with the page tier (node
algebra, layouts, freed-ref signatures); what remains is the tree/pager
seam sketch (PageReader/PageWriter, flow walkthroughs), the settled
consumer-interface move, and the open items.

The boundary and dispatch rationale (operation-set seam, byte-pure
node tier, dependency inversion at the tree/pager seam, interface
dispatch settled by measurement, duplicate-don't-abstract) is promoted
into the package doc comments at internal/node, internal/tree,
internal/pager, and internal/file. What remains parked here is the
operation-set sketch — design input, not contract; signatures live in
code once written — and the open items.

**Settled (user decision): consumer-defined interfaces at both tree
seams.** The tree declares what it consumes — `PageReader`/`PageWriter`
(pager-facing, as sketched) and also `Leaf`/`Branch` (node-facing);
node's own interface declarations are deleted when the tree's are born,
so the contract has one owner shaped by real call sites. Data
vocabulary stays below both consumers (in node, the import-free base,
or a minimal shared package once the pager's `PageID` need decides it) —
implicit satisfaction moves interfaces freely but parameter types
travel with them, and moving the types up would force node/pager to
import tree. Conformance pins at the wiring layer
(`var _ tree.Leaf = node.LeafSegregated{}` in the root package). The
`PageID` home lands with the pager; the interface move is the tree
chunk's opening step.

**Open at design time**: the cursor position POD's shape across
layouts; whether epochs/snapshots stay in pager or split into an mvcc
seam; registry placement (see consumer-tree-mapping); generics at the
consumer-typed surface — deliberately undecided, not inherited from
the sibling engine yet.

## The sketch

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
