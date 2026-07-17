package tree

import (
	"bytes"
	"fmt"
	"sort"

	"github.com/greatliontech/pando/internal/node"
)

// ErrCursorInvalidated reports a cursor used after a mutation of its
// tree: the pages it stands on may no longer exist in the tree's state.
var ErrCursorInvalidated = fmt.Errorf("tree: cursor invalidated by tree mutation")

// cursorLevel is one branch on the cursor's descent: its children in
// order (index 0 is the below-first-separator child) and the index the
// descent took.
type cursorLevel struct {
	id   node.PageID
	kids []node.PageID
	idx  int
}

// cEnt is one decoded leaf entry: the key span in the cursor's key
// buffer (full key — extent tails materialized at decode) and the value
// as either a borrowed inline slice or an extent reference resolved at
// Value.
type cEnt struct {
	ko, kl int
	val    []byte
	ve     node.ExtentRef
	hasVE  bool
}

// Cursor iterates a tree in key order. Positioning decodes one leaf at
// a time; full keys — extent tails included — materialize at exactly
// one point, and a materialization failure invalidates the cursor with
// an error rather than presenting a partial entry. Key and Value views
// are valid until the next positioning call; a mutation of the tree
// invalidates the cursor. Not safe for concurrent use.
type Cursor struct {
	t      *Tree
	gen    uint64
	stack  []cursorLevel
	ents   []cEnt
	kbuf   []byte
	idx    int
	valid  bool
	err    error
	logBuf []byte // NextLogical's copy of the current logical prefix
}

// Cursor opens a cursor over the tree's current state.
func (t *Tree) Cursor() *Cursor {
	return &Cursor{t: t, gen: t.gen}
}

// Valid reports whether the cursor stands on an entry. False means
// exhausted, unpositioned, or failed — Err distinguishes the last.
func (c *Cursor) Valid() bool { return c.valid }

// Err returns the error that invalidated the cursor, if any.
func (c *Cursor) Err() error { return c.err }

// Key returns the current entry's full key, valid until the next
// positioning call.
func (c *Cursor) Key() []byte {
	if !c.valid {
		return nil
	}
	e := &c.ents[c.idx]
	return c.kbuf[e.ko : e.ko+e.kl]
}

// Value returns the current entry's value, borrowed from the underlying
// view: inline values reference the page, overflow values the extent
// run. Valid until the next positioning call.
func (c *Cursor) Value() ([]byte, error) {
	if !c.valid {
		return nil, c.err
	}
	e := &c.ents[c.idx]
	if e.hasVE {
		return c.t.extent(e.ve.Page, e.ve.Len)
	}
	return e.val, nil
}

// fail invalidates the cursor with err (sticky).
func (c *Cursor) fail(err error) {
	c.valid = false
	if c.err == nil {
		c.err = err
	}
}

// live is the per-operation gate: sticky errors and mutation
// invalidation.
func (c *Cursor) live() bool {
	if c.err != nil {
		return false
	}
	if c.gen != c.t.gen {
		c.fail(ErrCursorInvalidated)
		return false
	}
	return true
}

// decodeLeaf materializes id's entries: the choke point where full keys
// assemble. A failed extent read poisons the whole positioning — no
// partial entry ever presents as valid.
func (c *Cursor) decodeLeaf(id node.PageID) bool {
	b, err := c.t.typedPage(id, c.t.leaf.Type())
	if err != nil {
		c.fail(err)
		return false
	}
	c.ents = c.ents[:0]
	c.kbuf = c.kbuf[:0]
	failed := false
	c.t.leaf.DecodeAll(&c.t.cfg, b, &c.t.kb, func(k, v []byte, ke *node.KeyExtentRef, ve *node.ExtentRef) {
		if failed {
			return
		}
		e := cEnt{ko: len(c.kbuf), kl: len(k)}
		c.kbuf = append(c.kbuf, k...)
		if ke != nil {
			tail, err := c.t.keyTail(*ke)
			if err != nil {
				failed = true
				c.fail(err)
				return
			}
			c.kbuf = append(c.kbuf, tail...)
			e.kl += len(tail)
		}
		if ve != nil {
			e.ve, e.hasVE = *ve, true
		} else {
			e.val = v
		}
		c.ents = append(c.ents, e)
	})
	return !failed
}

// key returns decoded entry i's key bytes.
func (c *Cursor) key(i int) []byte {
	e := &c.ents[i]
	return c.kbuf[e.ko : e.ko+e.kl]
}

// pushBranch decodes a branch's children into a stack level.
func (c *Cursor) pushBranch(id node.PageID, b []byte) *cursorLevel {
	c.stack = append(c.stack, cursorLevel{})
	lv := &c.stack[len(c.stack)-1]
	lv.id = id
	lv.kids = lv.kids[:0]
	lv.kids = append(lv.kids, c.t.branch.Ptr0(&c.t.cfg, b))
	c.t.branch.DecodeAll(&c.t.cfg, b, &c.t.kb, func(s node.Sep) {
		lv.kids = append(lv.kids, s.Ptr)
	})
	return lv
}

// descend walks from id to a leaf, choosing the child by pick at every
// branch, and decodes the leaf. pick receives the branch page and the
// level; it returns the child index to take.
func (c *Cursor) descend(id node.PageID, pick func(b []byte, lv *cursorLevel) int) bool {
	for depth := 0; ; depth++ {
		if depth > maxDepth {
			c.fail(fmt.Errorf("%w: descent exceeded depth %d", ErrCorrupt, maxDepth))
			return false
		}
		b, isLeaf, err := c.t.nodePage(id)
		if err != nil {
			c.fail(err)
			return false
		}
		if isLeaf {
			return c.decodeLeaf(id)
		}
		lv := c.pushBranch(id, b)
		lv.idx = pick(b, lv)
		if lv.idx < 0 || lv.idx >= len(lv.kids) {
			c.fail(fmt.Errorf("%w: descent index %d of %d children", ErrCorrupt, lv.idx, len(lv.kids)))
			return false
		}
		id = lv.kids[lv.idx]
	}
}

// reset clears position state for a fresh seek.
func (c *Cursor) reset() {
	c.stack = c.stack[:0]
	c.valid = false
}

// First positions at the tree's smallest key.
func (c *Cursor) First() bool {
	if !c.live() {
		return false
	}
	c.reset()
	if c.t.root == 0 {
		return false
	}
	if !c.descend(c.t.root, func([]byte, *cursorLevel) int { return 0 }) {
		return false
	}
	return c.settleForward(0)
}

// Last positions at the tree's greatest key.
func (c *Cursor) Last() bool {
	if !c.live() {
		return false
	}
	c.reset()
	if c.t.root == 0 {
		return false
	}
	if !c.descend(c.t.root, func(_ []byte, lv *cursorLevel) int { return len(lv.kids) - 1 }) {
		return false
	}
	return c.settleBackward(len(c.ents) - 1)
}

// SeekGE positions at the first entry with key >= probe.
func (c *Cursor) SeekGE(probe []byte) bool {
	if !c.live() {
		return false
	}
	c.reset()
	if c.t.root == 0 {
		return false
	}
	ok := c.descend(c.t.root, func(b []byte, lv *cursorLevel) int {
		i, _ := c.t.branch.DescendIdx(&c.t.cfg, b, probe, c.t.tc)
		if err := c.t.checkTC(); err != nil {
			c.fail(err)
			return -1
		}
		return i + 1
	})
	if !ok {
		return false
	}
	i := sort.Search(len(c.ents), func(i int) bool {
		return bytes.Compare(c.key(i), probe) >= 0
	})
	return c.settleForward(i)
}

// SeekLT positions at the last entry with key < probe — the strict
// predecessor.
func (c *Cursor) SeekLT(probe []byte) bool {
	if !c.live() {
		return false
	}
	c.reset()
	if c.t.root == 0 {
		return false
	}
	ok := c.descend(c.t.root, func(b []byte, lv *cursorLevel) int {
		i, _ := c.t.branch.DescendIdx(&c.t.cfg, b, probe, c.t.tc)
		if err := c.t.checkTC(); err != nil {
			c.fail(err)
			return -1
		}
		return i + 1
	})
	if !ok {
		return false
	}
	i := sort.Search(len(c.ents), func(i int) bool {
		return bytes.Compare(c.key(i), probe) >= 0
	})
	return c.settleBackward(i - 1)
}

// Next advances to the following entry.
func (c *Cursor) Next() bool {
	if !c.live() || !c.valid {
		return false
	}
	return c.settleForward(c.idx + 1)
}

// Prev steps to the preceding entry.
func (c *Cursor) Prev() bool {
	if !c.live() || !c.valid {
		return false
	}
	return c.settleBackward(c.idx - 1)
}

// settleForward lands on ents[i], walking to following leaves while i
// runs past the current leaf's end.
func (c *Cursor) settleForward(i int) bool {
	for i >= len(c.ents) {
		if !c.nextLeaf() {
			return false
		}
		i = 0
	}
	c.idx, c.valid = i, true
	return true
}

// settleBackward lands on ents[i], walking to preceding leaves while i
// runs below the current leaf's start.
func (c *Cursor) settleBackward(i int) bool {
	for i < 0 {
		if !c.prevLeaf() {
			return false
		}
		i = len(c.ents) - 1
	}
	c.idx, c.valid = i, true
	return true
}

// nextLeaf advances the stack to the following leaf; false at the
// tree's end (or on error — Err distinguishes).
func (c *Cursor) nextLeaf() bool {
	for len(c.stack) > 0 {
		lv := &c.stack[len(c.stack)-1]
		lv.idx++
		if lv.idx < len(lv.kids) {
			return c.descend(lv.kids[lv.idx], func([]byte, *cursorLevel) int { return 0 })
		}
		c.stack = c.stack[:len(c.stack)-1]
	}
	c.valid = false
	return false
}

// prevLeaf steps the stack to the preceding leaf.
func (c *Cursor) prevLeaf() bool {
	for len(c.stack) > 0 {
		lv := &c.stack[len(c.stack)-1]
		lv.idx--
		if lv.idx >= 0 {
			return c.descend(lv.kids[lv.idx], func(_ []byte, lv *cursorLevel) int { return len(lv.kids) - 1 })
		}
		c.stack = c.stack[:len(c.stack)-1]
	}
	c.valid = false
	return false
}

// NextLogical advances past every remaining version of the current
// logical key, landing on the next logical key's first (newest under
// inverted suffixes) entry. Two entries hold versions of one logical
// key exactly when their total lengths are equal and their bytes before
// the declared suffix agree — the length equality is load-bearing: a
// longer key can share bytes past another's logical prefix. Without a
// declared suffix this is Next.
func (c *Cursor) NextLogical() bool {
	if !c.live() || !c.valid {
		return false
	}
	w := c.t.cfg.SuffixWidth
	if w == 0 {
		return c.Next()
	}
	k := c.Key()
	curLen := len(k)
	pl := curLen - w
	if pl < 0 {
		// A key shorter than the suffix width carries no suffix: it is
		// its own logical key, and no distinct key can equal it whole.
		pl = curLen
	}
	c.logBuf = append(c.logBuf[:0], k[:pl]...)
	for c.Next() {
		k2 := c.Key()
		if len(k2) != curLen || !bytes.Equal(k2[:pl], c.logBuf) {
			return true
		}
	}
	return false
}
