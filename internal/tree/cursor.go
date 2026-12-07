package tree

import (
	"bytes"
	"fmt"

	"github.com/greatliontech/pando/internal/node"
)

// ErrCursorInvalidated reports a cursor used after a mutation of its
// tree: the pages it stands on may no longer exist in the tree's state.
const ErrCursorInvalidated Error = "pando: cursor invalidated by tree mutation"

// cursorLevel is one branch on the cursor's descent: the page (borrowed
// — stable at fixed generation), the child index the descent took
// (array position: 0 is the below-first-separator child), and the
// children ids, decoded lazily — a seek that never transitions off its
// leaf never pays a sibling walk.
type cursorLevel struct {
	id       node.UnitID
	page     []byte
	kids     []node.UnitID
	haveKids bool
	idx      int
}

// Cursor iterates a tree in key order. Positioning decodes one leaf at
// a time; full keys — extent tails included — materialize at exactly
// one point, and a materialization failure invalidates the cursor with
// an error rather than presenting a partial entry. Key and Value views
// are valid until the next positioning call; a mutation of the tree
// invalidates the cursor. Not safe for concurrent use.
type Cursor struct {
	t     *Tree
	gen   uint64
	stack []cursorLevel

	// The leaf window: decoded restart groups of the current leaf,
	// materialized through the shared decodeLeafGroups choke point
	// (leaf_window.go). A whole-leaf decode priced single seeks at the
	// full page; the group is the natural window. Fields stay owned by
	// the cursor: embedding a shared window struct measured +7% on the
	// seek floor through layout effects alone.
	leafID   node.UnitID
	leafPage []byte
	grp      int // first group of the decoded window
	win      int // groups in the window
	nGrps    int
	fwdRun   int // consecutive forward window-advances (widens the window)

	ents         []wEnt
	kbuf         []byte
	plainKbuf    []byte // plain-cursor kbuf backing array retained across mc switches
	idx          int
	plainWin     int // len(ents)-1 when valid && !sfxOn && mc == nil, else 0
	valid        bool
	sfxOn        bool
	sfxEmpty     bool
	err          error
	logBuf       []byte // NextLogical's copy of the current key
	decodeFailed bool
	decodeSink   func(k, v []byte, ke *node.KeyExtentRef, ve *node.ExtentRef)
	kidLv        *cursorLevel
	kidSink      func(node.UnitID)

	// mc, when non-nil, is the buffered tree's merge implementation.
	// Only the POSITIONING methods dispatch; each mirrors the merge
	// result into the plain fields above (one synthetic entry), so the
	// hot accessors keep their original inlinable bodies — dispatching
	// inside Key() alone cost the plain scan several ns/entry on the
	// box by blowing the inline budget. Last fields on purpose: the
	// positioning dispatch must not displace the hot cache line.
	mc     *mergeCursor
	mcPool *mergeCursor
	sfx    *suffixFilter
}

// syncMC mirrors the merge cursor's position into the plain accessor
// fields: the current entry becomes a one-element window whose key
// buffer aliases the merge cursor's owned key (stable until the next
// positioning call, exactly the accessors' contract).
func (c *Cursor) syncMC(ok bool) bool {
	m := c.mc
	if m.err != nil {
		c.fail(m.err)
		return false
	}
	c.valid, c.plainWin, c.err = m.valid, 0, nil
	if !ok {
		return false
	}
	c.kbuf = m.key
	c.ents = c.ents[:0]
	e := wEnt{ko: 0, kl: len(m.key), val: m.val}
	if m.ve != nil {
		e.ve, e.hasVE = *m.ve, true
	}
	c.ents = append(c.ents, e)
	c.idx = 0
	return true
}

// Cursor opens a cursor over the tree's current state.
func (t *Tree) Cursor() *Cursor {
	c := &Cursor{}
	c.Reset(t)
	return c
}

func (c *Cursor) invalidate() {
	c.valid = false
	c.plainWin = 0
}

// Reset binds c to t's current state while retaining c's internal slice
// capacities across pooled transaction reuse.
func (c *Cursor) Reset(t *Tree) {
	if c.decodeSink == nil {
		c.decodeSink = c.onGroupEntry
		c.kidSink = c.onBranchChild
	}
	c.t, c.gen = t, t.gen&^genPoisonBit
	c.stack = c.stack[:0]
	c.leafID, c.leafPage = 0, nil
	c.grp, c.win, c.nGrps, c.fwdRun = 0, 0, 0, 0
	c.ents = c.ents[:0]
	c.idx, c.plainWin = 0, 0
	c.valid, c.sfxOn, c.sfxEmpty, c.err = false, false, false, nil
	if c.sfx != nil {
		c.sfx.clear()
	}
	if t.bb != nil {
		if c.mc == nil && cap(c.kbuf) > cap(c.plainKbuf) {
			c.plainKbuf = c.kbuf[:0]
		}
		if c.mcPool == nil {
			c.mcPool = &mergeCursor{}
		}
		c.mcPool.reset(t)
		c.mcPool.sfx = c.sfx
		c.mc = c.mcPool
	} else {
		if c.mc != nil {
			c.kbuf = c.plainKbuf[:0]
		} else {
			c.kbuf = c.kbuf[:0]
		}
		c.mc = nil
	}
}

// ReleasePages scrubs borrowed page and value slices before c returns
// to a handle pool so unmapped snapshot pages are never retained.
func (c *Cursor) ReleasePages() {
	fullStack := c.stack[:cap(c.stack)]
	for i := range fullStack {
		fullStack[i].page = nil
	}
	c.stack = c.stack[:0]
	clear(c.ents[:cap(c.ents)])
	c.ents = c.ents[:0]
	c.leafID, c.leafPage = 0, nil
	c.kidLv = nil
	c.t = nil
	c.idx, c.plainWin = 0, 0
	c.valid, c.sfxOn, c.sfxEmpty, c.err = false, false, false, nil
	if c.sfx != nil {
		c.sfx.clear()
	}
	if c.mcPool != nil {
		c.mcPool.releasePages()
	}
	if c.mc != nil {
		c.kbuf = c.plainKbuf[:0]
		c.mc = nil
	}
}

// Valid reports whether the cursor stands on an entry. False means
// exhausted, unpositioned, failed, or invalidated by a mutation (the
// accessors gate on the generation too: a write transaction's leaf
// window is a slab buffer a later Put rewrites in place, and serving
// bytes at stale offsets would be silent garbage).
func (c *Cursor) Valid() bool { return c.valid && c.gen == c.t.gen }

// Err returns the error that invalidated the cursor, if any.
func (c *Cursor) Err() error {
	if c.err != nil {
		return c.err
	}
	if c.t != nil && c.gen != c.t.gen {
		if (c.gen^c.t.gen)&^genPoisonBit != 0 {
			return ErrCursorInvalidated
		}
		return c.t.errPoisoned()
	}
	return nil
}

// Key returns the current entry's full key, valid until the next
// positioning call.
func (c *Cursor) Key() []byte {
	if !c.Valid() {
		return nil
	}
	e := &c.ents[c.idx]
	if e.kl == 0 {
		return emptyKey()
	}
	return c.kbuf[e.ko : e.ko+e.kl]
}

// emptyKey returns the empty key as a valid cursor serves it: zero-length
// and never nil, so nil keeps meaning "no entry" at every Key.
func emptyKey() []byte {
	var b [0]byte
	return b[:0:0]
}

// Value returns the current entry's value, borrowed from the underlying
// view: inline values reference the page, overflow values the extent
// run. Valid until the next positioning call.
func (c *Cursor) Value() ([]byte, error) {
	if c.valid && c.gen == c.t.gen && !c.ents[c.idx].hasVE {
		return c.ents[c.idx].val, nil
	}
	return c.valueSlow()
}

func (c *Cursor) valueSlow() ([]byte, error) {
	if !c.Valid() {
		return nil, c.Err()
	}
	e := &c.ents[c.idx]
	return c.t.extent(e.ve.Page, e.ve.Len)
}

// fail invalidates the cursor with err (sticky).
func (c *Cursor) fail(err error) {
	c.invalidate()
	c.gen = ^uint64(0)
	if c.err == nil {
		c.err = err
	}
}

// live is the per-operation gate: sticky errors, mutation invalidation,
// and the owning tree's poison/comparator-error gate.
func (c *Cursor) live() bool {
	c.t.tcErr = nil
	return c.gen == c.t.gen || c.liveSlow()
}

func (c *Cursor) liveSlow() bool {
	if c.err != nil {
		return false
	}
	if (c.gen^c.t.gen)&^genPoisonBit != 0 {
		c.fail(ErrCursorInvalidated)
		return false
	}
	c.fail(c.t.errPoisoned())
	return false
}

// enterLeaf binds the cursor to leaf id without decoding; callers pick
// the group to open.
func (c *Cursor) enterLeaf(id node.UnitID) bool {
	b, err := c.t.typedPage(id, c.t.cfg.LeafType)
	if err != nil {
		c.fail(err)
		return false
	}
	c.leafID, c.leafPage = id, b
	c.nGrps = node.Groups(b)
	c.grp = -1
	c.ents = c.ents[:0]
	c.plainWin = 0
	return true
}

func (c *Cursor) onGroupEntry(k, v []byte, ke *node.KeyExtentRef, ve *node.ExtentRef) {
	if c.decodeFailed {
		return
	}
	ko, kl := len(c.kbuf), len(k)
	c.kbuf = append(c.kbuf, k...)
	if ke != nil {
		tail, err := c.t.keyTail(*ke)
		if err != nil {
			c.decodeFailed = true
			c.fail(err)
			return
		}
		c.kbuf = append(c.kbuf, tail...)
		kl += len(tail)
	}
	n := len(c.ents)
	if n < cap(c.ents) {
		c.ents = c.ents[:n+1]
	} else {
		c.ents = append(c.ents, wEnt{})
	}
	ep := &c.ents[n]
	ep.ko, ep.kl = ko, kl
	if ve == nil {
		ep.val, ep.hasVE = v, false
	} else {
		ep.val, ep.ve, ep.hasVE = nil, *ve, true
	}
}

// decodeGrpN materializes groups [g, g+n) of the current leaf: the
// choke point where full keys assemble. A failed extent read poisons
// the whole positioning — no partial entry ever presents as valid.
// Out-of-range groups leave the window empty (the settle loops walk
// on); n clamps to the leaf's end. The merge cursor's decodeLeafGroup
// is this body's SINGLE-GROUP twin over its own fields — a shared
// extraction measured +3-7% on the seek floor (closure and
// indirection costs), so the two stay separate with
// TestLeafDecodePathsAgree pinning the shared body against drift
// (the multi-group accumulation here is plain-only).
func (c *Cursor) decodeGrpN(g, n int) bool {
	c.ents = c.ents[:0]
	c.plainWin = 0
	c.kbuf = c.kbuf[:0]
	c.grp, c.win = g, 0
	if g < 0 || g >= c.nGrps {
		return true
	}
	if c.decodeSink == nil {
		c.decodeSink = c.onGroupEntry
	}
	c.decodeFailed = false
	for j := g; j < min(g+n, c.nGrps) && !c.decodeFailed; j++ {
		if err := c.t.leaf.DecodeGroup(&c.t.cfg, c.leafPage, j, &c.t.kb, c.decodeSink); err != nil {
			c.fail(c.t.verdict(c.leafID, err))
			c.decodeFailed = true
		}
		c.win++
	}
	return !c.decodeFailed
}

// windowN is the adaptive forward window: sequential scans widen it so
// the group-boundary overhead amortizes (measured: 27.4 -> 25.5
// ns/entry against the 24.5 whole-leaf baseline; two advances then
// four-group windows was the knee); any seek or direction change
// resets it.
func (c *Cursor) windowN() int {
	c.fwdRun++
	if c.fwdRun >= 2 {
		return 4
	}
	return 1
}

// key returns decoded entry i's key bytes.
func (c *Cursor) key(i int) []byte {
	e := &c.ents[i]
	return c.kbuf[e.ko : e.ko+e.kl]
}

// pushBranch records a branch level without decoding its children.
func (c *Cursor) pushBranch(id node.UnitID, b []byte) *cursorLevel {
	if n := len(c.stack); n < cap(c.stack) {
		c.stack = c.stack[:n+1]
	} else {
		c.stack = append(c.stack, cursorLevel{})
	}
	lv := &c.stack[len(c.stack)-1]
	lv.id, lv.page = id, b
	lv.kids, lv.haveKids = lv.kids[:0], false
	lv.idx = 0
	return lv
}

func (c *Cursor) onBranchChild(kid node.UnitID) {
	c.kidLv.kids = append(c.kidLv.kids, kid)
}

// ensureKids decodes a level's children on first need — only the
// transition paths pay the sibling walk.
func (c *Cursor) ensureKids(lv *cursorLevel) bool {
	if lv.haveKids {
		return true
	}
	if c.kidSink == nil {
		c.kidSink = c.onBranchChild
	}
	lv.kids = lv.kids[:0]
	c.kidLv = lv
	err := c.t.branch.Children(&c.t.cfg, lv.page, c.kidSink)
	c.kidLv = nil
	if err != nil {
		// A verdict fails the cursor and the level keeps no kids: a
		// prefix of them would route the walk to a wrong leaf that
		// then reported as valid.
		lv.kids = lv.kids[:0]
		c.fail(c.t.verdict(lv.id, err))
		return false
	}
	lv.haveKids = true
	return true
}

// descend walks from id to a leaf, choosing the child by pick at every
// branch. pick returns the array-position child index (0 = the
// below-first-separator child) and the child id; it may decode the
// level's children if it needs them.
func (c *Cursor) descend(id node.UnitID, pick func(lv *cursorLevel) (int, node.UnitID, bool)) bool {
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
			return c.enterLeaf(id)
		}
		lv := c.pushBranch(id, b)
		idx, child, ok := pick(lv)
		if !ok {
			return false
		}
		if child == 0 {
			c.fail(fmt.Errorf("%w: descent chose the null page", ErrCorrupt))
			return false
		}
		lv.idx = idx
		id = child
	}
}

// pickFirst descends to the leftmost leaf; pickLast to the rightmost.
func (c *Cursor) pickFirst(lv *cursorLevel) (int, node.UnitID, bool) {
	return 0, c.t.branch.Ptr0(&c.t.cfg, lv.page), true
}

func (c *Cursor) pickLast(lv *cursorLevel) (int, node.UnitID, bool) {
	if !c.ensureKids(lv) {
		return 0, 0, false
	}
	return len(lv.kids) - 1, lv.kids[len(lv.kids)-1], true
}

// pickSeek routes by probe through the branch's own descent.
func (c *Cursor) pickSeek(probe []byte) func(lv *cursorLevel) (int, node.UnitID, bool) {
	return func(lv *cursorLevel) (int, node.UnitID, bool) {
		i, child, err := c.t.branch.DescendIdx(&c.t.cfg, lv.page, probe, c.t.tcFn)
		if err != nil {
			c.fail(c.t.verdict(lv.id, err))
			return 0, 0, false
		}
		if err := c.t.checkTC(); err != nil {
			c.fail(err)
			return 0, 0, false
		}
		return i + 1, child, true
	}
}

// reset clears position state for a fresh seek.
func (c *Cursor) reset() {
	c.stack = c.stack[:0]
	c.invalidate()
	c.fwdRun = 0
}

// First positions at the tree's smallest key.
func (c *Cursor) First() bool {
	if c.mc != nil {
		return c.syncMC(c.mc.First())
	}
	if !c.live() {
		return false
	}
	c.reset()
	if c.sfxEmpty {
		return c.checkEmptySuffixRoot()
	}
	if c.t.root == 0 {
		return false
	}
	if c.sfxOn {
		if !c.descendFirstMatch(c.t.root) {
			return false
		}
	} else if !c.descend(c.t.root, c.pickFirst) {
		return false
	}
	if !c.decodeGrpN(0, 1) {
		return false
	}
	return c.settleForward(0)
}

// Last positions at the tree's greatest key.
func (c *Cursor) Last() bool {
	if c.mc != nil {
		return c.syncMC(c.mc.Last())
	}
	if !c.live() {
		return false
	}
	c.reset()
	if c.sfxEmpty {
		return c.checkEmptySuffixRoot()
	}
	if c.t.root == 0 {
		return false
	}
	if c.sfxOn {
		if !c.descendLastMatch(c.t.root) {
			return false
		}
	} else if !c.descend(c.t.root, c.pickLast) {
		return false
	}
	if !c.decodeGrpN(c.nGrps-1, 1) {
		return false
	}
	return c.settleBackward(len(c.ents) - 1)
}

// SeekGE positions at the first entry with key >= probe.
func (c *Cursor) SeekGE(probe []byte) bool {
	if c.mc != nil {
		return c.syncMC(c.mc.SeekGE(probe))
	}
	if !c.live() {
		return false
	}
	c.reset()
	if c.sfxEmpty {
		return c.checkEmptySuffixRoot()
	}
	if c.t.root == 0 {
		return false
	}
	if c.sfxOn {
		hit, ok := c.seekDescendMatch(probe, true)
		if !ok {
			return false
		}
		if !hit {
			if !c.decodeGrpN(0, 1) {
				return false
			}
			return c.guardSeekGE(c.settleForward(0), probe)
		}
	} else if !c.descend(c.t.root, c.pickSeek(probe)) {
		return false
	}
	g, err := c.t.leaf.SeekGroup(&c.t.cfg, c.leafPage, probe, c.t.tcFn)
	if err != nil {
		c.fail(c.t.verdict(c.leafID, err))
		return false
	}
	if err := c.t.checkTC(); err != nil {
		c.fail(err)
		return false
	}
	if g < 0 {
		g = 0
	}
	if !c.decodeGrpN(g, 1) {
		return false
	}
	lo, hi := 0, len(c.ents)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if bytes.Compare(c.key(mid), probe) < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return c.guardSeekGE(c.settleForward(lo), probe)
}

// SeekLT positions at the last entry with key < probe — the strict
// predecessor.
func (c *Cursor) SeekLT(probe []byte) bool {
	if c.mc != nil {
		return c.syncMC(c.mc.SeekLT(probe))
	}
	if !c.live() {
		return false
	}
	c.reset()
	if c.sfxEmpty {
		return c.checkEmptySuffixRoot()
	}
	if c.t.root == 0 {
		return false
	}
	if c.sfxOn {
		hit, ok := c.seekDescendMatch(probe, false)
		if !ok {
			return false
		}
		if !hit {
			return c.guardSeekLT(c.settleBackward(len(c.ents)-1), probe)
		}
	} else if !c.descend(c.t.root, c.pickSeek(probe)) {
		return false
	}
	g, err := c.t.leaf.SeekGroup(&c.t.cfg, c.leafPage, probe, c.t.tcFn)
	if err != nil {
		c.fail(c.t.verdict(c.leafID, err))
		return false
	}
	if err := c.t.checkTC(); err != nil {
		c.fail(err)
		return false
	}
	if g < 0 {
		if c.sfxOn {
			if !c.prevLeaf() {
				return false
			}
			return c.guardSeekLT(c.settleBackward(len(c.ents)-1), probe)
		}
		g = 0
	}
	if !c.decodeGrpN(g, 1) {
		return false
	}
	lo, hi := 0, len(c.ents)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if bytes.Compare(c.key(mid), probe) < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return c.guardSeekLT(c.settleBackward(lo-1), probe)
}

func (c *Cursor) guardSeekGE(ok bool, probe []byte) bool {
	if ok && bytes.Compare(c.Key(), probe) < 0 {
		c.fail(errCorruptSeekOrder)
		return false
	}
	return ok
}

func (c *Cursor) guardSeekLT(ok bool, probe []byte) bool {
	if ok && bytes.Compare(c.Key(), probe) >= 0 {
		c.fail(errCorruptSeekOrder)
		return false
	}
	return ok
}

// Next advances to the following entry.
func (c *Cursor) Next() bool {
	c.idx++
	return c.idx <= c.plainWin && c.gen == c.t.gen || c.nextSlow()
}

func (c *Cursor) nextSlow() bool {
	c.idx--
	if c.mc != nil {
		return c.syncMC(c.mc.Next())
	}
	if !c.live() || !c.valid {
		return false
	}
	return c.settleForward(c.idx + 1)
}

// Prev steps to the preceding entry.
func (c *Cursor) Prev() bool {
	c.idx--
	return uint(c.idx) < uint(c.plainWin) && c.gen == c.t.gen || c.prevSlow()
}

func (c *Cursor) prevSlow() bool {
	c.idx++
	if c.mc != nil {
		return c.syncMC(c.mc.Prev())
	}
	if !c.live() || !c.valid {
		return false
	}
	return c.settleBackward(c.idx - 1)
}

// settleForward lands on ents[i], walking forward through groups and
// leaves while i runs past the current window's end.
func (c *Cursor) settleForward(i int) bool {
	if c.sfxOn {
		return c.settleForwardMatch(i)
	}
	for i >= len(c.ents) {
		if c.grp+c.win < c.nGrps {
			if !c.decodeGrpN(c.grp+c.win, c.windowN()) {
				return false
			}
		} else if !c.nextLeaf() {
			return false
		}
		i = 0
	}
	c.idx, c.valid, c.plainWin = i, true, len(c.ents)-1
	return true
}

// settleBackward lands on ents[i], walking backward through groups and
// leaves while i runs below the current window's start.
func (c *Cursor) settleBackward(i int) bool {
	c.fwdRun = 0
	if c.sfxOn {
		return c.settleBackwardMatch(i)
	}
	for i < 0 {
		if c.grp > 0 {
			if !c.decodeGrpN(c.grp-1, 1) {
				return false
			}
		} else if !c.prevLeaf() {
			return false
		}
		i = len(c.ents) - 1
	}
	c.idx, c.valid, c.plainWin = i, true, len(c.ents)-1
	return true
}

// advanceLeaf moves the stack to the following leaf without decoding —
// the header-skip path peeks groups before paying any decode; false at
// the tree's end (or on error — Err distinguishes).
func (c *Cursor) advanceLeaf() bool {
	kid, ok := c.stepNextSibling()
	if !ok {
		return false
	}
	if c.sfxOn {
		return c.descendFirstMatch(kid)
	}
	return c.descend(kid, c.pickFirst)
}

// nextLeaf is advanceLeaf plus opening the new leaf's first window.
func (c *Cursor) nextLeaf() bool {
	return c.advanceLeaf() && c.decodeGrpN(0, c.windowN())
}

// prevLeaf steps the stack to the preceding leaf and opens its last
// group.
func (c *Cursor) prevLeaf() bool {
	kid, ok := c.stepPrevSibling()
	if !ok {
		return false
	}
	if c.sfxOn {
		return c.descendLastMatch(kid) && c.decodeGrpN(c.nGrps-1, 1)
	}
	return c.descend(kid, c.pickLast) && c.decodeGrpN(c.nGrps-1, 1)
}

// NextLogical advances past every remaining version of the current
// logical key, landing on the next logical key's first (newest under
// inverted suffixes) entry. Two entries hold versions of one logical
// key exactly when their total lengths are equal and their bytes before
// the declared suffix agree — the length equality is load-bearing: a
// longer key can share bytes past another's logical prefix. Without a
// declared suffix this is Next.
func (c *Cursor) NextLogical() bool {
	if c.mc != nil {
		return c.syncMC(c.mc.NextLogical())
	}
	if !c.live() || !c.valid {
		return false
	}
	w := c.t.cfg.SuffixWidth
	if w == 0 {
		return c.Next()
	}
	k := c.Key()
	if len(k) < w {
		// Keys shorter than SuffixWidth carry no version suffix and
		// stand alone; in strictly ascending key order no subsequent
		// entry can belong to the same logical key.
		return c.Next()
	}
	c.logBuf = append(c.logBuf[:0], k...)
	c.invalidate()
	i := c.idx + 1
	for {
		// Scan the decoded window first. Under SetSuffixBounds, a
		// non-matching key of different length can sort between two
		// matching versions of c.logBuf; re-check SameLogicalKey after
		// settleForward skips non-matching entries.
		for ; i < len(c.ents); i++ {
			if !node.SameLogicalKey(c.logBuf, c.key(i), w) {
				if !c.settleForward(i) {
					return false
				}
				if !c.sfxOn || !node.SameLogicalKey(c.logBuf, c.Key(), w) {
					return true
				}
				c.invalidate()
				i = c.idx
			}
		}
		// Then header-walk following groups without decoding: whole
		// groups of versions are skipped at one header read per entry.
		g := c.grp + c.win
		for {
			if g >= c.nGrps {
				if !c.advanceLeaf() {
					return false
				}
				g = 0
				continue
			}
			idx, all, err := c.t.leaf.VersionRunEnd(&c.t.cfg, c.leafPage, g, c.logBuf)
			if err != nil {
				c.fail(c.t.verdict(c.leafID, err))
				return false
			}
			if all {
				g++
				continue
			}
			// Land and decode; idx may still be a version (the restart
			// check is conservative at overflow forms) — the decoded
			// scan above re-checks.
			if !c.decodeGrpN(g, 1) {
				return false
			}
			i = idx
			break
		}
	}
}
