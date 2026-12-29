package pando

import (
	"github.com/greatliontech/pando/internal/node"
	"github.com/greatliontech/pando/internal/tree"
)

// Tree is a handle on one named tree within a transaction, valid only
// until the transaction's closure returns or DropTree/DropTreeLenient
// drops the tree.
type Tree struct {
	tx      *Tx
	name    string
	ent     catEntry
	t       *tree.Tree
	cursors []*Cursor
}

func (tx *Tx) openHandle(name string, ent *catEntry, root node.UnitID, created bool) *Tree {
	h, _ := tx.openHandleMode(name, ent, root, false, created)
	return h
}

func (tx *Tx) openHandleMode(name string, ent *catEntry, root node.UnitID, lazyUnits, created bool) (*Tree, bool) {
	t := tx.allocTree()
	units := ent.units
	usedScratch := false
	if tx.w != nil {
		if units == nil {
			units = tx.findPendingUnitCounter(name, created)
		}
		if units == nil && (!created || tx.wasDropped(name)) {
			units = tx.db.lookupTreeUnitCounter(name, tx.seq)
		}
		if units == nil {
			if lazyUnits {
				tx.maintUnits.Reset()
				units = &tx.maintUnits
				usedScratch = true
			} else {
				units = tx.pendingUnitCounter(name, created)
			}
		}
		ent.writer(t, root, tx.w, units)
	} else {
		ent.reader(t, root, tx.r)
	}
	h := tx.allocHandle()
	cursors := h.cursors[:0]
	*h = Tree{tx: tx, name: name, ent: *ent, t: t, cursors: cursors}
	h.ent.rec.Root = root
	if !usedScratch {
		h.ent.units = units
	}
	tx.putOpen(name, h)
	return h, usedScratch
}

func (tx *Tx) finishMaintTree(name string, h *Tree, alreadyOpen, usedScratch bool) {
	if usedScratch {
		if k := tx.maintUnits.Snapshot(); k != (tree.UnitKinds{}) || h.t.Dirty() {
			c := tx.pendingUnitCounter(name, false)
			c.AddKinds(k)
			h.ent.units = c
			h.t.SetUnits(c)
		}
	}
	if !alreadyOpen && !h.t.Dirty() {
		tx.discard(name)
	}
}

const (
	errReleasedTreeMsg   = "pando: tree handle used after closure returned or tree dropped"
	errReleasedCursorMsg = "pando: cursor handle used after closure returned or tree dropped"
)

// Config returns the tree's configuration as persisted in the registry.
func (t *Tree) Config() TreeConfig {
	if t == nil || t.tx == nil || t.t == nil {
		panic(errReleasedTreeMsg)
	}
	rec := t.ent.rec
	cfg := TreeConfig{
		SuffixWidth:          int(rec.SuffixWidth),
		GroupTarget:          int(rec.GroupTarget),
		Leaf:                 t.ent.leaf.pub,
		Branch:               t.ent.branch.pub,
		BufferFence:          rec.Policy&tree.PolicyFence != 0,
		BufferReservePercent: rec.BufferReservePercent(),
		SidecarDepth:         rec.SpillDepth,
		NodeSize:             NodeSize(rec.NodeSizeExp),
	}
	if rec.Policy&tree.PolicyDrainFullest != 0 {
		cfg.Drain = DrainFullest
	}
	return cfg
}

// Get returns the value stored under key and whether key exists. The returned
// value slice is a borrowed read-only view valid until the transaction closure
// returns (and in a write transaction, only until this tree is next mutated).
// Do not modify the returned slice, and copy it if you need to mutate or retain it.
func (t *Tree) Get(key []byte) (val []byte, ok bool, err error) {
	if t == nil || t.t == nil {
		panic(errReleasedTreeMsg)
	}
	val, ok, err = t.t.Get(key)
	if err != nil {
		return nil, false, translateErr(err)
	}
	return val, ok, nil
}

// EstimateSpan estimates the fraction in [0, 1] of the tree's keyspace covered
// by half-open [lo, hi) (nil lo is unbounded below and nil hi is unbounded above).
// Uses interior branch fanout divergence and leaf restart-group positions
// without decoding leaf entries. Returns 0 for an empty tree or when lo >= hi
// (with hi != nil), and 1 for [nil, nil) on a non-empty tree.
func (t *Tree) EstimateSpan(lo, hi []byte) (float64, error) {
	if t == nil || t.t == nil {
		panic(errReleasedTreeMsg)
	}
	frac, err := t.t.EstimateSpan(lo, hi)
	if err != nil {
		return 0, translateErr(err)
	}
	return frac, nil
}

// Put inserts or overwrites key with val. Returns ErrReadOnly in a read view
// or ErrOutOfScope if this tree is outside an UpdateScoped write scope.
// Mutating the tree invalidates any open Cursors on it. A non-nil error
// returned mid-flight poisons the transaction as abort-only.
func (t *Tree) Put(key, val []byte) error {
	if t == nil || t.tx == nil || t.t == nil {
		panic(errReleasedTreeMsg)
	}
	if err := t.tx.writable("write", t.name); err != nil {
		return err
	}
	return translateErr(t.tx.poison(t.t.Put(key, val)))
}

// Load atomically replaces all entries in the tree from a strictly ascending
// stream produced by next. next returns (key, val, true, nil) for each entry,
// ok == false when exhausted, or a non-nil error to abort. key and val slices
// are copied by Load and may be reused by the caller between calls.
//
// If next yields a key less than or equal to the previous key (including
// duplicates), Load fails with ErrUnsorted. Any error from next or Load
// poisons the transaction as abort-only, and any open Cursors on this tree are
// invalidated.
func (t *Tree) Load(next func() (key, val []byte, ok bool, err error)) error {
	if t == nil || t.tx == nil || t.t == nil {
		panic(errReleasedTreeMsg)
	}
	if err := t.tx.writable("write", t.name); err != nil {
		return err
	}
	return translateErr(t.tx.poison(t.t.Load(next)))
}

// DeleteRange removes every key k satisfying lo <= k < hi in byte order.
// A nil lo is unbounded below (start of tree), a nil hi is unbounded above
// (end of tree), both nil clears the entire tree, and lo >= hi (with hi != nil)
// is a no-op. Invalidates open Cursors on this tree, and a mid-flight error
// poisons the transaction.
func (t *Tree) DeleteRange(lo, hi []byte) error {
	if t == nil || t.tx == nil || t.t == nil {
		panic(errReleasedTreeMsg)
	}
	if err := t.tx.writable("write", t.name); err != nil {
		return err
	}
	return translateErr(t.tx.poison(t.t.DeleteRange(lo, hi)))
}

// Delete removes key from the tree and reports whether key existed.
// Invalidates open Cursors on this tree, and a mid-flight error poisons the
// transaction.
func (t *Tree) Delete(key []byte) (bool, error) {
	if t == nil || t.tx == nil || t.t == nil {
		panic(errReleasedTreeMsg)
	}
	if err := t.tx.writable("write", t.name); err != nil {
		return false, err
	}
	ok, err := t.t.Delete(key)
	return ok, translateErr(t.tx.poison(err))
}

// Cursor iterates a Tree in byte-lexicographic key order. Position it with
// First, Last, SeekGE, or SeekLT, step with Next, Prev, or NextLogical, and
// optionally restrict iteration to a key range or prefix with SetBounds or
// SetPrefix and to a version-suffix window with SetSuffixBounds.
//
// Cursor is not safe for concurrent use and is valid only until the enclosing
// transaction closure returns or the tree is dropped. Mutating the tree
// invalidates open cursors on it (Valid becomes false, movement returns false,
// Value returns ErrCursorInvalidated, and Err reports ErrCursorInvalidated),
// while mutating a different tree in the same transaction does not invalidate c.
// Always check c.Err() after an iteration loop terminates to distinguish normal
// exhaustion from I/O, corruption, or invalidation errors.
//
// Key returns a cursor-owned read-only slice valid only until the next
// positioning call or closure exit. Value returns a borrowed read-only slice
// valid until the closure returns (or until the tree is mutated in a write
// transaction). Do not modify slices returned by Key or Value, and copy before
// modifying or retaining.
type Cursor struct {
	c *tree.Cursor
}

// Cursor opens a new cursor over the tree's current state.
func (t *Tree) Cursor() *Cursor {
	if t == nil || t.tx == nil || t.t == nil {
		panic(errReleasedTreeMsg)
	}
	tx, inner := t.tx, t.t
	cur := tx.allocCursor()
	tc := tx.allocTreeCursor()
	tc.Reset(inner)
	cur.c = tc
	t.cursors = append(t.cursors, cur)
	return cur
}

// First positions at the smallest key and reports whether the cursor is valid.
func (c *Cursor) First() bool {
	if c == nil || c.c == nil {
		panic(errReleasedCursorMsg)
	}
	return c.c.First()
}

// Last positions at the greatest key and reports whether the cursor is valid.
func (c *Cursor) Last() bool {
	if c == nil || c.c == nil {
		panic(errReleasedCursorMsg)
	}
	return c.c.Last()
}

// SeekGE positions at the first entry with key >= probe and reports whether
// the cursor is valid.
func (c *Cursor) SeekGE(probe []byte) bool {
	if c == nil || c.c == nil {
		panic(errReleasedCursorMsg)
	}
	return c.c.SeekGE(probe)
}

// SeekLT positions at the last entry with key < probe (the strict predecessor)
// and reports whether the cursor is valid.
func (c *Cursor) SeekLT(probe []byte) bool {
	if c == nil || c.c == nil {
		panic(errReleasedCursorMsg)
	}
	return c.c.SeekLT(probe)
}

// Next advances to the following entry and reports whether the cursor is valid.
func (c *Cursor) Next() bool {
	if c == nil || c.c == nil {
		panic(errReleasedCursorMsg)
	}
	return c.c.Next()
}

// Prev steps to the preceding entry and reports whether the cursor is valid.
func (c *Cursor) Prev() bool {
	if c == nil || c.c == nil {
		panic(errReleasedCursorMsg)
	}
	return c.c.Prev()
}

// NextLogical advances past any remaining versions of the current logical key
// (defined by TreeConfig.SuffixWidth), landing on the first entry of the next
// logical key. Equivalent to Next when SuffixWidth == 0 or when the current
// key is shorter than SuffixWidth.
func (c *Cursor) NextLogical() bool {
	if c == nil || c.c == nil {
		panic(errReleasedCursorMsg)
	}
	return c.c.NextLogical()
}

// SetBounds restricts all positioning and stepping on c (First, Last, SeekGE,
// SeekLT, Next, Prev, NextLogical) to keys within half-open [lo, hi). A nil lo
// is unbounded below, a nil hi is unbounded above, passing (nil, nil) clears
// key bounds, and lo >= hi (with hi != nil) yields an empty scan.
//
// SetBounds copies non-nil bounds into cursor-owned scratch (allocating zero
// heap memory on reused cursors once warm), unpositions c, and composes
// orthogonally with SetSuffixBounds (setting or clearing one does not affect
// the other).
func (c *Cursor) SetBounds(lo, hi []byte) {
	if c == nil || c.c == nil {
		panic(errReleasedCursorMsg)
	}
	c.c.SetBounds(lo, hi)
}

// SetPrefix restricts all positioning and stepping on c to keys carrying
// prefix (equivalent to SetBounds(prefix, PrefixEnd(prefix)), clearing key
// bounds when len(prefix) == 0 and leaving the upper bound open when prefix is
// non-empty all-0xFF) without allocating a PrefixEnd slice on the heap.
//
// SetPrefix copies prefix into cursor-owned scratch, unpositions c, and
// composes orthogonally with SetSuffixBounds.
func (c *Cursor) SetPrefix(prefix []byte) {
	if c == nil || c.c == nil {
		panic(errReleasedCursorMsg)
	}
	c.c.SetPrefix(prefix)
}

// SetSuffixBounds restricts cursor positioning and stepping to entries with
// len(key) >= SuffixWidth whose trailing SuffixWidth-byte suffix lies within
// inclusive [min, max], skipping subtrees whose per-page suffix bounds are
// disjoint. A nil min is unbounded below, a nil max is unbounded above, passing
// (nil, nil) clears the filter on any tree, and min > max yields an empty scan.
//
// Passing a non-nil bound when SuffixWidth == 0 or with len(bound) != SuffixWidth
// invalidates c and records the error on c.Err().
func (c *Cursor) SetSuffixBounds(min, max []byte) {
	if c == nil || c.c == nil {
		panic(errReleasedCursorMsg)
	}
	c.c.SetSuffixBounds(min, max)
}

// Valid reports whether the cursor currently points to an entry. Check Err()
// when Valid() is false to distinguish exhaustion from an error.
func (c *Cursor) Valid() bool {
	if c == nil || c.c == nil {
		panic(errReleasedCursorMsg)
	}
	return c.c.Valid()
}

// Err returns the error that invalidated the cursor, if any (such as
// ErrCorrupt, ErrCursorInvalidated, or an invalid SetSuffixBounds argument).
func (c *Cursor) Err() error {
	if c == nil || c.c == nil {
		panic(errReleasedCursorMsg)
	}
	return translateErr(c.c.Err())
}

// Key returns the current entry's full key as a read-only slice valid only
// until the next positioning call or closure exit. Do not modify the returned
// slice, and copy it if you need to mutate or retain it.
func (c *Cursor) Key() []byte {
	if c == nil || c.c == nil {
		panic(errReleasedCursorMsg)
	}
	return c.c.Key()
}

// Value returns the current entry's value as a borrowed read-only slice valid
// until the transaction closure returns (and in a write transaction, until the
// tree is next mutated). Do not modify the returned slice, and copy it if you
// need to mutate or retain it.
func (c *Cursor) Value() ([]byte, error) {
	if c == nil || c.c == nil {
		panic(errReleasedCursorMsg)
	}
	v, err := c.c.Value()
	if err != nil {
		return nil, translateErr(err)
	}
	return v, nil
}

// PrefixEnd returns the smallest key greater than every key carrying
// prefix — the exclusive upper bound of a prefix range (useful with
// Tree.DeleteRange, Tree.EstimateSpan, and Tx.Trees; for cursor prefix
// scans prefer Cursor.SetPrefix, which avoids allocating). nil means no
// such key exists (the prefix is empty or all 0xFF): scan to the end.
func PrefixEnd(prefix []byte) []byte {
	end, ok := tree.AppendPrefixEnd(nil, prefix)
	if !ok {
		return nil
	}
	return end
}
