package pando

import (
	"github.com/greatliontech/pando/internal/node"
	"github.com/greatliontech/pando/internal/tree"
)

// ErrUnsorted reports a bulk-load source that yielded a key not
// strictly above its predecessor.
const ErrUnsorted = tree.ErrUnsorted

// Tree is a handle on one named tree within a transaction, valid only
// until the transaction's closure returns or DropTree/DropTreeLenient
// drops the tree (REQ-batch-handle-lifetime).
type Tree struct {
	tx      *Tx
	name    string
	rec     tree.RegRecord
	leaf    leafRow
	branch  branchRow
	t       *tree.Tree
	cursors []*Cursor
}

func (tx *Tx) openHandle(name string, ent catEntry, root node.UnitID) *Tree {
	t := tx.allocTree()
	if tx.w != nil {
		ent.writer(t, root, tx.w, tx.db.treeUnitCounter(name))
	} else {
		ent.reader(t, root, tx.r)
	}
	h := tx.allocHandle()
	cursors := h.cursors[:0]
	*h = Tree{tx: tx, name: name, rec: ent.rec, leaf: ent.leaf, branch: ent.branch, t: t, cursors: cursors}
	tx.open[name] = h
	return h
}

// Config returns the tree's configuration as the registry persists it
// (REQ-strat-registry-config).
func (t *Tree) Config() TreeConfig {
	cfg := TreeConfig{
		SuffixWidth:  int(t.rec.SuffixWidth),
		GroupTarget:  int(t.rec.GroupTarget),
		Leaf:         t.leaf.pub,
		Branch:       t.branch.pub,
		BufferFence:  t.rec.Policy&tree.PolicyFence != 0,
		SidecarDepth: t.rec.SpillDepth,
		NodeSizeExp:  t.rec.NodeSizeExp,
	}
	if t.rec.Policy&tree.PolicyDrainFullest != 0 {
		cfg.Drain = DrainFullest
	}
	return cfg
}

// Get returns the value under key, borrowed: valid until the
// transaction's closure returns or, in a write transaction, until the
// tree is next mutated. ok is false when absent.
func (t *Tree) Get(key []byte) (val []byte, ok bool, err error) {
	return t.t.Get(key)
}

// EstimateSpan returns an estimated fraction in [0, 1] of the tree's
// keyspace covered by half-open [lo, hi) (nil lo unbounded below, nil hi
// unbounded above) from interior branch fanout divergence and leaf
// restart-group positions without decoding leaf entries
// (REQ-core-estimate-span).
func (t *Tree) EstimateSpan(lo, hi []byte) (float64, error) {
	return t.t.EstimateSpan(lo, hi)
}

// Put stores val under key, replacing any existing value.
func (t *Tree) Put(key, val []byte) error {
	if err := t.tx.writable("write", t.name); err != nil {
		return err
	}
	return t.tx.poison(t.t.Put(key, val))
}

// Load atomically replaces the tree's contents within the transaction
// from a strictly ascending (key, value) stream (REQ-core-bulk-load).
func (t *Tree) Load(next func() (key, val []byte, ok bool, err error)) error {
	if err := t.tx.writable("write", t.name); err != nil {
		return err
	}
	return t.tx.poison(t.t.Load(next))
}

// DeleteRange removes every key k with lo <= k < hi
// (REQ-reclaim-range-delete).
func (t *Tree) DeleteRange(lo, hi []byte) error {
	if err := t.tx.writable("write", t.name); err != nil {
		return err
	}
	return t.tx.poison(t.t.DeleteRange(lo, hi))
}

// Delete removes key's entry; ok reports whether it existed.
func (t *Tree) Delete(key []byte) (bool, error) {
	if err := t.tx.writable("write", t.name); err != nil {
		return false, err
	}
	ok, err := t.t.Delete(key)
	return ok, t.tx.poison(err)
}

// Cursor iterates a tree in key order: First/Last/SeekGE/SeekLT
// position it, Next/Prev/NextLogical move it. Key and Value views are
// valid until the next positioning call; the cursor itself dies when
// the transaction's closure returns or the tree is dropped
// (REQ-batch-handle-lifetime, REQ-core-cursor-order).
type Cursor struct {
	c *tree.Cursor
}

// Cursor opens a cursor over the tree's current state.
func (t *Tree) Cursor() *Cursor {
	tx, inner := t.tx, t.t
	if tx == nil || inner == nil {
		panic("pando: cursor opened on a released or dropped tree handle")
	}
	cur := tx.allocCursor()
	tc := tx.allocTreeCursor()
	tc.Reset(inner)
	cur.c = tc
	t.cursors = append(t.cursors, cur)
	return cur
}

// First positions at the smallest key.
func (c *Cursor) First() bool { return c.c.First() }

// Last positions at the greatest key.
func (c *Cursor) Last() bool { return c.c.Last() }

// SeekGE positions at the first entry with key >= probe.
func (c *Cursor) SeekGE(probe []byte) bool { return c.c.SeekGE(probe) }

// SeekLT positions at the last entry with key < probe — the strict
// predecessor.
func (c *Cursor) SeekLT(probe []byte) bool { return c.c.SeekLT(probe) }

// Next advances to the following entry.
func (c *Cursor) Next() bool { return c.c.Next() }

// Prev steps to the preceding entry.
func (c *Cursor) Prev() bool { return c.c.Prev() }

// NextLogical advances past the remaining versions of the current
// logical key (per the tree's declared suffix width), landing on the
// next logical key's first entry.
func (c *Cursor) NextLogical() bool { return c.c.NextLogical() }

// SetSuffixBounds restricts all positioning and stepping on c to entries
// with len(key) >= SuffixWidth whose trailing SuffixWidth-byte suffix
// lies within inclusive [min, max] (nil min unbounded below, nil max
// unbounded above; both nil clearing the filter on any tree; min > max
// producing an empty scan), failing and invalidating c if either bound
// is non-nil when SuffixWidth == 0 or len(bound) != SuffixWidth
// (REQ-core-suffix-scan).
func (c *Cursor) SetSuffixBounds(min, max []byte) { c.c.SetSuffixBounds(min, max) }

// Valid reports whether the cursor stands on an entry; Err
// distinguishes failure from exhaustion.
func (c *Cursor) Valid() bool { return c.c.Valid() }

// Err returns the error that invalidated the cursor, if any.
func (c *Cursor) Err() error { return c.c.Err() }

// Key returns the current full key, valid until the next positioning
// call.
func (c *Cursor) Key() []byte { return c.c.Key() }

// Value returns the current value, borrowed from the snapshot.
func (c *Cursor) Value() ([]byte, error) { return c.c.Value() }

// PrefixEnd returns the smallest key greater than every key carrying
// prefix — the exclusive upper bound of a prefix scan. nil means no
// such key exists (the prefix is empty or all 0xFF): scan to the end.
func PrefixEnd(prefix []byte) []byte {
	for i := len(prefix) - 1; i >= 0; i-- {
		if prefix[i] != 0xff {
			end := append([]byte(nil), prefix[:i+1]...)
			end[i]++
			return end
		}
	}
	return nil
}
