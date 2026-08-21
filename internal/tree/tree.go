package tree

import (
	"bytes"
	"errors"
	"fmt"
	"sync/atomic"

	"github.com/greatliontech/pando/internal/node"
)

// ErrCorrupt tags every structural-corruption error the tree surfaces:
// unreadable page ids, foreign type bytes, extent cross-check failures.
// Corrupt input yields an error, never a fault.
var ErrCorrupt = errors.New("tree: corrupt structure")

// ErrReadOnly reports a mutation attempted through a read view.
var ErrReadOnly = errors.New("tree: read-only view")

// ErrPoisoned reports an operation on a tree whose write state is
// abort-only: an earlier mutating operation failed mid-flight and the
// only sound continuation is rolling the batch back.
var ErrPoisoned = errors.New("tree: write state poisoned, abort-only")

// maxDepth bounds descent so a pointer cycle in corrupt input terminates
// as an error. A tree of this depth cannot arise: fanout is at least two
// at every level.
const maxDepth = 64

// Tree is one open tree bound to one transaction: its configuration and
// layouts, the current root, and the page seam the transaction supplies.
// Not safe for concurrent use; a write transaction's trees share its
// single writer.
type Tree struct {
	cfg    node.Config
	leaf   Leaf
	branch Branch
	root   node.PageID
	r      PageReader
	w      PageWriter // nil in a read view
	// pages, when set, accumulates the pages this tree produces
	// (shadow copies, fresh allocations, extent runs) — the per-tree
	// write-attribution counter set. Counted at allocation, so it is
	// an upper bound on durably written pages: a savepoint rollback
	// or abort discards allocations already counted. Reset clears it —
	// tree objects are pooled, and a stale counter would attribute
	// one tree's pages to another.
	pages *PageCounters

	inlineT int // effective inline threshold T

	// poisoned marks the tree abort-only: a mutating operation errored
	// mid-flight, so the batch may hold half-applied state (a replaced
	// entry already removed, extents already retired, a splice done
	// under a parked comparator error). Every operation refuses until a
	// rollback rewinds the state; committing a poisoned tree would make
	// the residue durable.
	poisoned error

	sc      node.Scratch
	kb      []byte        // key-reconstruction buffer for searches
	path    []level       // write-descent scratch
	sc2kids []node.PageID // bounds-recompute scratch
	tcErr   error         // deferred extent-read error from a TailCompare

	// gen counts mutations; cursors capture it at open and refuse to
	// run once it moves — their decoded position stands on pages a
	// mutation may have rebuilt or retired.
	gen uint64

	// The descent hint: the last leaf a Get landed on. A hit in the
	// hinted leaf is proof-positive — a stored key routes to exactly one
	// leaf, so finding it anywhere IS the answer — while absence proves
	// nothing and falls through to a full descent. Correlated point
	// reads (a DNS query's ancestor walk) skip most descents this way;
	// the generation guard kills the hint on any mutation.
	hintID   node.PageID
	hintGen  uint64
	hintMiss uint8 // consecutive probe misses; the probe disarms at the cap

	// The containment upgrade: the hinted leaf's stored key range,
	// extracted lazily when correlation shows (a descent landing on the
	// hinted leaf). Within [hintLo, hintHi] the leaf's routing window
	// contains the probe, so absence in the leaf proves absence in the
	// tree — the NXDOMAIN shape needs no descent. Not armed when either
	// edge key is an overflow form: truncated resident bounds cannot
	// prove containment.
	hintBounds     bool
	hintLo, hintHi []byte

	// The rightmost write cache: after a write descent that took the
	// rightmost pointer at every level, an append (key strictly above
	// the tree's maximum) can reuse the cached path — no descent, no
	// upsert probe (the key is absent by construction). Validity is
	// structural: the root must be unchanged and the leaf still
	// writable (savepoints freeze it, rollbacks deallocate it, batch
	// ends recycle it — all fail the Writable check); deletes and
	// rollbacks clear the flag as belt.
	wcValid   bool
	wcRoot    node.PageID
	wcLeafID  node.PageID
	wcLastKey []byte
	wcPath    []level // the cache's OWN path copy: t.path is rewritten by every descent

	// bb is non-nil when branch carries the message-buffer capability:
	// the write path buffers messages at the root and drains them down
	// in batches, the read path consults buffers along the descent, and
	// the descent hint and rightmost write cache stay off (both bypass
	// interior levels, which is exactly where buffered state lives).
	// Placed with the buffered-path state, below the hot fields.
	bb BufferedBranch

	// Buffered-path state: reinjects bounds the drain/reinject cycle
	// per public operation. structGen is the structural-change signal —
	// a monotone counter bumped by pushSep-deep and removeEmpty. Every
	// drain frame snapshots it before each delivery and compares after:
	// a counter (unlike a consumed flag) lets NESTED drains observe a
	// change without blinding their ancestors' frames — an outer frame
	// holding a page whose separators moved must also re-enter its
	// residue, or it delivers through stale routing (a silently lost
	// write).
	reinjects int
	structGen uint64

	// splitEscalations counts leaf splits that had to raise the rebuild
	// group cadence above the configured target (see splitLeaf) — a
	// coverage witness for tests and a future stats-surface candidate.
	splitEscalations uint64

	dirty bool // root changed by this transaction
}

// NewReader opens a read view of a tree.
func NewReader(cfg node.Config, leaf Leaf, branch Branch, root node.PageID, r PageReader) *Tree {
	t := &Tree{}
	t.ResetReader(cfg, leaf, branch, root, r)
	return t
}

// NewWriter opens a writable view of a tree. pages is the write-
// attribution counter set (nil = unattributed).
func NewWriter(cfg node.Config, leaf Leaf, branch Branch, root node.PageID, w PageWriter, pages *PageCounters) *Tree {
	t := &Tree{}
	t.ResetWriter(cfg, leaf, branch, root, w, pages)
	return t
}

// Touch marks the tree dirty without changing it — a maintenance
// batch whose only effect is retirement still needs its commit to
// publish (the retired-page log rides the commit).
func (t *Tree) Touch() { t.dirty = true }

// ResetReader re-points t at a read view, keeping its buffers — the
// pooled-transaction path; equivalent to a fresh NewReader.
func (t *Tree) ResetReader(cfg node.Config, leaf Leaf, branch Branch, root node.PageID, r PageReader) {
	t.cfg, t.leaf, t.branch, t.root = cfg, leaf, branch, root
	t.bb, _ = branch.(BufferedBranch)
	t.r, t.w = r, nil
	t.inlineT = cfg.InlineThreshold()
	t.poisoned, t.tcErr, t.dirty = nil, nil, false
	t.wcValid, t.hintBounds = false, false
	t.pages = nil
	t.gen++ // outstanding cursors on the previous state die
}

// PageCounters is a tree's write-attribution counter set: the
// alloc-time upper bound on durably written pages, decomposed by what
// each counting site produced. There is no stored total — Total
// derives from the columns, so a total diverging from its
// decomposition is unrepresentable. The decomposition is what
// write-amplification design work reads: which page class a tree's
// physical volume actually is (leaf rewrites, interior/buffer churn,
// sidecars, overflow extents, bulk runs).
type PageCounters struct {
	Leaf     atomic.Uint64
	Branch   atomic.Uint64 // all branch layouts — a buffered tree's interior churn lands here
	Sidecar  atomic.Uint64
	Overflow atomic.Uint64
	Bulk     atomic.Uint64 // bulk-load runs (mixed content, leaf-dominated)
}

// PageKindCounts is one coherent reading of a PageCounters — the
// plain-value form surfaces hand to readers. All deriving (Total)
// happens on a single snapshot, so a total can never disagree with
// the columns it was derived from.
type PageKindCounts struct {
	Leaf     uint64
	Branch   uint64 // all branch layouts; a buffered tree's buffer churn lands here
	Sidecar  uint64
	Overflow uint64
	Bulk     uint64
}

// Total is the whole attribution count — the sum of the kind columns.
func (k PageKindCounts) Total() uint64 {
	return k.Leaf + k.Branch + k.Sidecar + k.Overflow + k.Bulk
}

// Snapshot reads the counter set once into its plain-value form. The
// columns are loaded individually while a writer may be advancing
// them, so a snapshot is a monotone-consistent reading, not an
// instantaneous one — fine for counters that only grow.
func (c *PageCounters) Snapshot() PageKindCounts {
	return PageKindCounts{
		Leaf:     c.Leaf.Load(),
		Branch:   c.Branch.Load(),
		Sidecar:  c.Sidecar.Load(),
		Overflow: c.Overflow.Load(),
		Bulk:     c.Bulk.Load(),
	}
}

// Total is the tree's whole attribution count. For a total that must
// agree with a kinds reading, take ONE Snapshot and derive both from
// it — two separate reads of a live counter set may disagree.
func (c *PageCounters) Total() uint64 {
	return c.Snapshot().Total()
}

// pageKind names what a counting site produced.
type pageKind uint8

const (
	kindLeaf pageKind = iota
	kindBranch
	kindSidecar
	kindOverflow
	kindBulk
)

// kindOfType classifies a page's wire type byte for the shadow site,
// the one counting site that handles every node kind. The map is
// total over today's page types ON PURPOSE: a NEW wire type MUST be
// added here when it lands. The branch enumeration is documentation —
// the default IS the unknown-type policy (unlisted types count as
// Branch), and the by-type census tests are the alarm: they fail the
// moment a fixture builds a type this switch does not name.
func kindOfType(t byte) pageKind {
	switch t {
	case node.PageLeafInterleaved, node.PageLeafSegregated:
		return kindLeaf
	case node.PageBufferSidecar:
		return kindSidecar
	case node.PageOverflowHead:
		return kindOverflow
	case node.PageBranchPlain, node.PageBranchSegBase, node.PageBranchSegBuffer:
		return kindBranch
	default:
		return kindBranch
	}
}

// countPages records n pages of one kind produced for this tree. The
// counting sites are exactly the PageWriter allocation calls — the
// read path never pays for attribution.
func (t *Tree) countPages(n int, k pageKind) {
	if t.pages == nil {
		return
	}
	switch k {
	case kindLeaf:
		t.pages.Leaf.Add(uint64(n))
	case kindBranch:
		t.pages.Branch.Add(uint64(n))
	case kindSidecar:
		t.pages.Sidecar.Add(uint64(n))
	case kindOverflow:
		t.pages.Overflow.Add(uint64(n))
	case kindBulk:
		t.pages.Bulk.Add(uint64(n))
	}
}

// ResetWriter re-points t at a writable view, keeping its buffers.
// pages is the write-attribution counter set (nil = deliberately
// unattributed) — a parameter rather than a follow-on setter so a
// writer with no attribution decision is unrepresentable: every
// wiring site states its choice.
func (t *Tree) ResetWriter(cfg node.Config, leaf Leaf, branch Branch, root node.PageID, w PageWriter, pages *PageCounters) {
	t.ResetReader(cfg, leaf, branch, root, w)
	t.w = w
	t.pages = pages
}

// Root is the tree's current root page (0 = empty tree).
func (t *Tree) Root() node.PageID { return t.root }

// Dirty reports whether this transaction changed the tree's root.
func (t *Tree) Dirty() bool { return t.dirty }

// SetRoot rewinds the tree to an earlier root — the savepoint-rollback
// path; the caller owns the validity of the target. Rewinding discards
// whatever poisoned the state, so the tree is usable again.
func (t *Tree) SetRoot(root node.PageID, dirty bool) {
	t.root, t.dirty = root, dirty
	t.poisoned = nil
	t.gen++ // outstanding cursors stand on discarded state
	t.wcValid = false
}

// Poisoned returns the error that made the write state abort-only, or
// nil.
func (t *Tree) Poisoned() error { return t.poisoned }

// gate opens an operation: it refuses poisoned state and clears any
// parked comparator error — a parked error belongs to the operation
// that parked it, and an error return that skipped checkTC (or a panic
// unwind) must not fail an unrelated later operation.
func (t *Tree) gate() error {
	if t.poisoned != nil {
		return fmt.Errorf("%w (cause: %v)", ErrPoisoned, t.poisoned)
	}
	t.tcErr = nil
	return nil
}

// poison marks a mutating operation's failure, making the state
// abort-only.
func (t *Tree) poison(err error) error {
	if err != nil && t.poisoned == nil {
		t.poisoned = err
	}
	return err
}

// page returns id's bytes, digest-verified (the provider dedups to once
// per committed page version per open). A nil page is corruption: the
// reference points outside the readable extent.
func (t *Tree) page(id node.PageID) ([]byte, error) {
	if t.cfg.Checksums {
		if err := t.r.VerifyPage(id); err != nil {
			return nil, fmt.Errorf("%w: %v", ErrCorrupt, err)
		}
	}
	b := t.r.Page(id)
	if b == nil {
		return nil, fmt.Errorf("%w: unreadable page %d", ErrCorrupt, id)
	}
	return b, nil
}

// typedPage is page plus type-byte rejection: the reader half of the
// page-type contract — a page whose type byte is not the expected one
// for this position is an error, never a decode attempt.
func (t *Tree) typedPage(id node.PageID, want byte) ([]byte, error) {
	b, err := t.page(id)
	if err != nil {
		return nil, err
	}
	if node.TypeOf(b) != want {
		return nil, fmt.Errorf("%w: page %d type %#x, want %#x", ErrCorrupt, id, node.TypeOf(b), want)
	}
	return b, nil
}

// nodePage is page plus this tree's two legal node types: the declared
// branch layout above the leaf level, the declared leaf layout at it.
// It reports which one the page is.
func (t *Tree) nodePage(id node.PageID) (b []byte, isLeaf bool, err error) {
	b, err = t.page(id)
	if err != nil {
		return nil, false, err
	}
	switch node.TypeOf(b) {
	case t.leaf.Type():
		return b, true, nil
	case t.branch.Type():
		return b, false, nil
	}
	return nil, false, fmt.Errorf("%w: page %d type %#x is neither the tree's leaf %#x nor branch %#x",
		ErrCorrupt, id, node.TypeOf(b), t.leaf.Type(), t.branch.Type())
}

// checkTC surfaces an extent-read failure recorded by the injected
// TailCompare during the preceding node operation. The signature of a
// comparator cannot carry an error; the tree parks it and every
// operation checks before trusting its result.
func (t *Tree) checkTC() error {
	if t.tcErr != nil {
		err := t.tcErr
		t.tcErr = nil
		return err
	}
	return nil
}

// Get returns the value stored under key, borrowed from the underlying
// view (the mapping for committed state, write buffers for the open
// batch): valid until the transaction ends. ok is false when the key is
// absent.
func (t *Tree) Get(key []byte) (val []byte, ok bool, err error) {
	if err := t.gate(); err != nil {
		return nil, false, err
	}
	if t.root == 0 {
		return nil, false, nil
	}
	if t.bb != nil {
		return t.getBuffered(key)
	}
	return t.getPlain(key)
}

// getPlain is the unbuffered point get, outlined verbatim so the
// buffered dispatch cannot perturb its code layout (inlining budget
// and block placement — the dispatch inside one big Get measured a
// few percent on the box).
func (t *Tree) getPlain(key []byte) (val []byte, ok bool, err error) {
	if t.hintID != 0 && t.hintGen == t.gen && t.hintID != t.root && t.hintMiss < 2 {
		v, ve, ok, absent := t.hintProbe(key)
		if ok {
			if ve != nil {
				ext, err := t.extent(ve.Page, ve.Len)
				if err != nil {
					return nil, false, err
				}
				return ext, true, nil
			}
			return v, true, nil
		}
		if absent {
			return nil, false, nil
		}
	}
	id := t.root
	for depth := 0; ; depth++ {
		if depth > maxDepth {
			return nil, false, fmt.Errorf("%w: descent exceeded depth %d", ErrCorrupt, maxDepth)
		}
		b, isLeaf, err := t.nodePage(id)
		if err != nil {
			return nil, false, err
		}
		if isLeaf {
			if t.hintGen != t.gen {
				// Bounds from another generation may describe a page id
				// that an in-place rebuild has since repartitioned:
				// trusting them would prove absence for keys that moved
				// to a sibling. Fresh landing, fresh extraction.
				t.hintBounds = false
			}
			if id == t.hintID {
				// The hint would have answered: a burst of correlated
				// reads re-arms a probe the miss streak had disarmed —
				// and earns the containment extraction, so repeated
				// absent probes in this leaf's range stop descending.
				t.hintMiss = 0
				if !t.hintBounds {
					t.extractHintBounds(b)
				}
			} else {
				t.hintBounds = false
			}
			t.hintID, t.hintGen = id, t.gen
			v, ve, ok := t.leaf.Search(&t.cfg, b, key, &t.kb, t.tc)
			if err := t.checkTC(); err != nil {
				return nil, false, err
			}
			if !ok {
				return nil, false, nil
			}
			if ve != nil {
				ext, err := t.extent(ve.Page, ve.Len)
				if err != nil {
					return nil, false, err
				}
				return ext, true, nil
			}
			return v, true, nil
		}
		id = t.branch.Descend(&t.cfg, b, key, t.tc)
		if err := t.checkTC(); err != nil {
			return nil, false, err
		}
	}
}

// hintProbe searches the hinted leaf. Only a positive hit is
// meaningful; every failure mode — unreadable page, foreign type, a
// comparator error, plain absence — reports a miss and the caller runs
// the full descent, which surfaces real corruption properly: a FAILED
// verification is never marked verified, so the descent's own
// VerifyPage of the same page repeats the check instead of dedup-
// skipping it.
func (t *Tree) hintProbe(key []byte) (val []byte, ve *node.ExtentRef, ok, absent bool) {
	b := t.r.Page(t.hintID)
	if b == nil || node.TypeOf(b) != t.leaf.Type() {
		t.hintMiss++
		return nil, nil, false, false
	}
	if t.cfg.Checksums {
		if err := t.r.VerifyPage(t.hintID); err != nil {
			t.hintMiss++
			return nil, nil, false, false
		}
	}
	v, ve, found := t.leaf.Search(&t.cfg, b, key, &t.kb, t.tc)
	if err := t.checkTC(); err != nil {
		t.hintMiss++
		return nil, nil, false, false
	}
	if found {
		t.hintMiss = 0
		if !t.hintBounds {
			// A probe hit is correlation evidence, and the page is in
			// hand: arm the containment bounds now.
			t.extractHintBounds(b)
		}
		return v, ve, true, false
	}
	if t.hintBounds &&
		bytes.Compare(key, t.hintLo) >= 0 && bytes.Compare(key, t.hintHi) <= 0 {
		// Contained and absent from the leaf: absent from the tree —
		// the containment proof, and a hit for the streak.
		t.hintMiss = 0
		return nil, nil, false, true
	}
	t.hintMiss++
	return nil, nil, false, false
}

// extractHintBounds copies the leaf's first and last stored keys. An
// overflow edge key leaves the bounds disarmed: its resident bytes
// cannot bound containment safely.
func (t *Tree) extractHintBounds(b []byte) {
	n := node.Groups(b)
	if n == 0 {
		return
	}
	loOK, hiOK := false, false
	first := true
	t.leaf.DecodeGroup(&t.cfg, b, 0, &t.kb, func(k, v []byte, ke *node.KeyExtentRef, ve *node.ExtentRef) {
		if first {
			t.hintLo = append(t.hintLo[:0], k...)
			loOK = ke == nil
			first = false
		}
	})
	t.leaf.DecodeGroup(&t.cfg, b, n-1, &t.kb, func(k, v []byte, ke *node.KeyExtentRef, ve *node.ExtentRef) {
		t.hintHi = append(t.hintHi[:0], k...)
		hiOK = ke == nil
	})
	t.hintBounds = loOK && hiOK
}
