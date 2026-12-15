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
	epoch    uint8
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
	plainWin     int // in-bounds inline step ceiling when valid && !sfxOn && mc == nil, else 0
	stackDirty   int // high-water len(stack) written since last ReleasePages
	entsDirty    int // high-water len(ents) written since last ReleasePages
	valid        bool
	encDirty     bool
	sfxOn        bool
	sfxEmpty     bool
	boundsOn     bool
	boundsEmpty  bool
	err          error
	logBuf       []byte // NextLogical's copy of the current key
	decodeFailed bool
	decodeSink   func(k, v []byte, ke *node.KeyExtentRef, ve *node.ExtentRef)

	// Routing-fence short-circuit state for the currently pinned plain leaf
	// (c.leafPage != nil). Derived lazily from c.stack on repeat SeekGE/SeekLT
	// calls and reset whenever c.leafPage changes or c.stack exhausts.
	// fenceMiss mirrors Tree.hintMiss: two consecutive out-of-leaf seeks pause
	// loadCursorFence on uncorrelated workloads until correlation returns
	// (an in-window hit or a descent landing on the same leaf).
	fenceState      uint8
	fenceMiss       uint8
	fenceHasLo      bool
	fenceHasHi      bool
	winFenceChecked bool
	bufMode         uint8 // 0 = plain, 1 = buffered pending root check, 2 = mergeCursor
	leafEpoch       uint8
	fenceLo         []byte
	fenceHi         []byte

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
	bounds *keyBounds
}

const (
	fenceUnknown uint8 = iota
	fenceArmed
	fenceDisarmed
)

const (
	bufModePlain uint8 = iota
	bufModePending
	bufModeMerge
)

// syncMC mirrors the merge cursor's position into the plain accessor
// fields: the current entry becomes a one-element window whose key
// buffer aliases the merge cursor's owned key (stable until the next
// positioning call, exactly the accessors' contract).
func (c *Cursor) syncMC(ok bool) bool {
	m := c.mc
	m.seedPage = nil
	if m.err != nil {
		c.fail(m.err)
		return false
	}
	c.valid, c.plainWin, c.err = m.valid, 0, nil
	c.leafEpoch = m.leafEpoch
	if !ok {
		return false
	}
	c.kbuf = m.curKey
	if cap(c.ents) == 0 {
		c.ents = make([]wEnt, 1)
	} else {
		c.ents = c.ents[:1]
	}
	if c.entsDirty < 1 {
		c.entsDirty = 1
	}
	ep := &c.ents[0]
	ep.ko, ep.kl, ep.val = 0, len(m.curKey), m.val
	if m.ve != nil {
		ep.ve, ep.hasVE = *m.ve, true
	} else {
		ep.hasVE = false
	}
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

func (c *Cursor) attachMC(t *Tree) {
	if c.mc == nil && cap(c.kbuf) > cap(c.plainKbuf) {
		if c.encDirty || (c.t != nil && c.t.cfg.Encrypted) || t.cfg.Encrypted {
			clear(c.plainKbuf[:cap(c.plainKbuf)])
		}
		c.plainKbuf = c.kbuf[:0]
	}
	if c.mcPool == nil {
		c.mcPool = &mergeCursor{}
	}
	c.mcPool.reset(t)
	c.mcPool.sfx = c.sfx
	c.mcPool.bounds = c.bounds
	c.mc = c.mcPool
}

func (c *Cursor) detachMC() {
	if c.mc != nil {
		c.kbuf = c.plainKbuf[:0]
		c.mc = nil
	} else {
		c.kbuf = c.kbuf[:0]
	}
}

// resolveBuffered probes a buffered tree's root once on the cursor's first
// positioning call: a quiescent root (empty, leaf, or flagSubtreeBuffered == 0)
// runs the plain Cursor path directly (zero merge overhead, full leaf-fence
// short-circuit); a buffered root attaches mergeCursor lazily. Returning
// (rootB, rootIsLeaf) lets the caller consume the already-read root page
// without a second Frame read; on the merge path the root page is seeded into
// c.mc for the immediate positioning call.
func (c *Cursor) resolveBuffered() (rootB []byte, rootIsLeaf bool, rootEpoch uint8, ok bool) {
	if !c.live() {
		return nil, false, 0, false
	}
	if c.t.w == nil && c.t.quiescentGen == c.t.gen {
		if c.t.quiescent {
			c.bufMode = bufModePlain
		} else {
			c.attachMC(c.t)
			c.bufMode = bufModeMerge
		}
		return nil, false, 0, true
	}
	if c.t.root == 0 {
		c.bufMode = bufModePlain
		return nil, false, 0, true
	}
	rootEpoch = c.t.rootMaxEpoch
	if c.t.w != nil {
		var err error
		rootEpoch, err = c.t.stepFrameEpoch(c.t.root, rootEpoch)
		if err != nil {
			c.fail(err)
			return nil, false, 0, false
		}
	}
	b, isLeaf, err := c.t.nodePage(c.t.root)
	if err != nil {
		c.fail(err)
		return nil, false, 0, false
	}
	q := isLeaf || !node.SubtreeBuffered(b)
	if !isLeaf && q {
		if err := c.t.verifyQuiescentBranch(c.t.root, b); err != nil {
			c.fail(err)
			return nil, false, 0, false
		}
	}
	if c.t.w == nil {
		c.t.quiescentGen, c.t.quiescent = c.t.gen, q
	}
	if q {
		c.bufMode = bufModePlain
		return b, isLeaf, rootEpoch, true
	}
	c.attachMC(c.t)
	c.bufMode = bufModeMerge
	c.mc.seedRoot(b, isLeaf, rootEpoch)
	return nil, false, 0, true
}

// Reset binds c to t's current state while retaining c's internal slice
// capacities across pooled transaction reuse.
func (c *Cursor) Reset(t *Tree) {
	if c.decodeSink == nil {
		c.decodeSink = c.onGroupEntry
	}
	c.t, c.gen = t, t.gen&^genPoisonBit
	c.stack = c.stack[:0]
	c.leafID, c.leafPage, c.leafEpoch = 0, nil, 0
	c.fenceState, c.fenceMiss, c.fenceHasLo, c.fenceHasHi, c.winFenceChecked = fenceUnknown, 0, false, false, false
	c.grp, c.win, c.nGrps, c.fwdRun = 0, 0, 0, 0
	c.ents = c.ents[:0]
	c.idx, c.plainWin = 0, 0
	c.valid, c.sfxOn, c.sfxEmpty, c.boundsOn, c.boundsEmpty, c.err = false, false, false, false, false, nil
	if t.cfg.Encrypted {
		c.encDirty = true
	}
	if c.sfx != nil {
		c.sfx.clear()
	}
	if c.bounds != nil {
		c.bounds.clear()
	}
	if t.bb != nil {
		if t.w == nil && t.quiescentGen == t.gen {
			if t.quiescent {
				c.detachMC()
				c.bufMode = bufModePlain
			} else {
				c.attachMC(t)
				c.bufMode = bufModeMerge
			}
		} else {
			c.detachMC()
			c.bufMode = bufModePending
		}
	} else {
		c.detachMC()
		c.bufMode = bufModePlain
	}
}

// ReleasePages scrubs borrowed page and value slices before c returns
// to a handle pool so unmapped snapshot pages are never retained.
func (c *Cursor) ReleasePages() {
	enc := c.encDirty || (c.t != nil && c.t.cfg.Encrypted)
	c.encDirty = false
	dirtyStack := c.stack[:min(c.stackDirty, cap(c.stack))]
	for i := range dirtyStack {
		dirtyStack[i].page = nil
	}
	c.stack = c.stack[:0]
	c.stackDirty = 0
	clear(c.ents[:min(c.entsDirty, cap(c.ents))])
	c.ents = c.ents[:0]
	c.entsDirty = 0
	if enc {
		clear(c.kbuf[:cap(c.kbuf)])
		clear(c.plainKbuf[:cap(c.plainKbuf)])
		clear(c.logBuf[:cap(c.logBuf)])
		clear(c.fenceLo[:cap(c.fenceLo)])
		clear(c.fenceHi[:cap(c.fenceHi)])
	}
	c.logBuf = c.logBuf[:0]
	c.leafID, c.leafPage, c.leafEpoch = 0, nil, 0
	c.fenceState, c.fenceMiss, c.fenceHasLo, c.fenceHasHi, c.winFenceChecked = fenceUnknown, 0, false, false, false
	c.fenceLo = c.fenceLo[:0]
	c.fenceHi = c.fenceHi[:0]
	c.bufMode = bufModePlain
	c.t = nil
	c.idx, c.plainWin = 0, 0
	c.valid, c.sfxOn, c.sfxEmpty, c.boundsOn, c.boundsEmpty, c.err = false, false, false, false, false, nil
	if c.sfx != nil {
		if enc {
			c.sfx.scrubPlaintext()
		}
		c.sfx.clear()
	}
	if c.bounds != nil {
		if enc {
			c.bounds.scrubPlaintext()
		}
		c.bounds.clear()
	}
	if c.mcPool != nil {
		c.mcPool.releasePages(enc)
	}
	if c.mc != nil {
		c.kbuf = c.plainKbuf[:0]
		c.mc = nil
	} else {
		c.kbuf = c.kbuf[:0]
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
	if c.valid && c.gen == c.t.gen && c.t.w == nil && !c.ents[c.idx].hasVE {
		return c.ents[c.idx].val, nil
	}
	return c.valueSlow()
}

func (c *Cursor) valueSlow() ([]byte, error) {
	if !c.Valid() {
		return nil, c.Err()
	}
	if c.t.w != nil {
		if c.mc != nil {
			if !c.mc.verifyRetainedEpochs() {
				c.fail(c.mc.err)
				return nil, c.err
			}
			c.leafEpoch = c.mc.leafEpoch
		} else if !c.verifyRetainedEpochs() {
			return nil, c.err
		}
	}
	e := &c.ents[c.idx]
	if !e.hasVE {
		return e.val, nil
	}
	if c.t.w != nil {
		c.t.hasReadEpoch, c.t.readMaxEpoch = c.leafEpoch < 2, c.leafEpoch
	}
	ext, err := c.t.extent(e.ve.Page, e.ve.Len)
	c.t.hasReadEpoch = false
	return ext, err
}

func (c *Cursor) verifyRetainedEpochs() bool {
	curEp := c.t.rootMaxEpoch
	for i := range c.stack {
		lv := &c.stack[i]
		ep, err := c.t.stepFrameEpoch(lv.id, min(curEp, lv.epoch))
		if err != nil {
			c.fail(err)
			return false
		}
		lv.epoch = ep
		curEp = ep
	}
	if c.leafID != 0 {
		ep, err := c.t.stepFrameEpoch(c.leafID, min(curEp, c.leafEpoch))
		if err != nil {
			c.fail(err)
			return false
		}
		c.leafEpoch = ep
	}
	return true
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

// bindLeaf binds the cursor to an already-verified leaf page without decoding;
// callers pick the group to open.
func (c *Cursor) bindLeaf(id node.UnitID, b []byte, ep uint8) {
	c.leafID, c.leafPage, c.leafEpoch = id, b, ep
	c.fenceState = fenceUnknown
	c.winFenceChecked = false
	c.nGrps = node.Groups(b)
	c.grp = -1
	c.ents = c.ents[:0]
	c.plainWin = 0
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
	if n+1 > c.entsDirty {
		c.entsDirty = n + 1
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
	c.winFenceChecked = false
	c.kbuf = c.kbuf[:0]
	c.grp, c.win = g, 0
	if g < 0 || g >= c.nGrps {
		return true
	}
	if c.decodeSink == nil {
		c.decodeSink = c.onGroupEntry
	}
	c.decodeFailed = false
	if c.t.w != nil {
		c.t.hasReadEpoch, c.t.readMaxEpoch = c.leafEpoch < 2, c.leafEpoch
	}
	for j := g; j < min(g+n, c.nGrps) && !c.decodeFailed; j++ {
		if err := c.t.leaf.DecodeGroup(&c.t.cfg, c.leafPage, j, &c.t.kb, c.decodeSink); err != nil {
			c.fail(c.t.verdict(c.leafID, err))
			c.decodeFailed = true
		}
		c.win++
	}
	c.t.hasReadEpoch = false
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
func (c *Cursor) pushBranch(id node.UnitID, b []byte, ep uint8) *cursorLevel {
	if n := len(c.stack); n < cap(c.stack) {
		c.stack = c.stack[:n+1]
	} else {
		c.stack = append(c.stack, cursorLevel{})
	}
	if len(c.stack) > c.stackDirty {
		c.stackDirty = len(c.stack)
	}
	lv := &c.stack[len(c.stack)-1]
	lv.id, lv.page, lv.epoch = id, b, ep
	lv.kids, lv.haveKids = lv.kids[:0], false
	lv.idx = 0
	return lv
}

func (c *Cursor) parentEpoch() uint8 {
	if n := len(c.stack); n > 0 {
		return c.stack[n-1].epoch
	}
	return c.t.rootMaxEpoch
}

// ensureKids decodes a level's children on first need — only the
// transition paths pay the sibling walk.
func (c *Cursor) ensureKids(lv *cursorLevel) bool {
	if lv.haveKids {
		return true
	}
	var err error
	lv.kids, err = c.t.branch.AppendChildren(&c.t.cfg, lv.page, lv.kids[:0])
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

// plainNodePage fetches a node page on the plain cursor path and, when the
// tree uses buffered branches (c.t.bb != nil, meaning the root was judged
// quiescent), enforces quiescent branch invariants before any routing or
// suffix-bound pruning inspects the page.
func (c *Cursor) plainNodePage(id node.UnitID) (b []byte, isLeaf bool, ep uint8, err error) {
	if c.t.w != nil {
		ep, err = c.t.stepFrameEpoch(id, c.parentEpoch())
		if err != nil {
			return nil, false, 0, err
		}
	}
	b, isLeaf, err = c.t.nodePage(id)
	if err != nil || isLeaf || c.t.bb == nil {
		return b, isLeaf, ep, err
	}
	return b, false, ep, c.t.verifyQuiescentChildBranch(id, b)
}

// descend walks from id to a leaf, choosing the child by pick at every
// branch. pick returns the array-position child index (0 = the
// below-first-separator child) and the child id; it may decode the
// level's children if it needs them.
func (c *Cursor) descend(id node.UnitID, pick func(lv *cursorLevel) (int, node.UnitID, bool)) bool {
	return c.descendWith(id, nil, false, 0, pick)
}

func (c *Cursor) descendWith(id node.UnitID, firstB []byte, firstIsLeaf bool, firstEpoch uint8, pick func(lv *cursorLevel) (int, node.UnitID, bool)) bool {
	for depth := 0; ; depth++ {
		if depth > maxDepth {
			c.fail(fmt.Errorf("%w: descent exceeded depth %d", ErrCorrupt, maxDepth))
			return false
		}
		var b []byte
		var isLeaf bool
		var ep uint8
		if depth == 0 && firstB != nil {
			b, isLeaf, ep = firstB, firstIsLeaf, firstEpoch
		} else {
			var err error
			b, isLeaf, ep, err = c.plainNodePage(id)
			if err != nil {
				c.fail(err)
				return false
			}
		}
		if isLeaf {
			c.bindLeaf(id, b, ep)
			return true
		}
		lv := c.pushBranch(id, b, ep)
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
	n := c.t.branch.SepCount(&c.t.cfg, lv.page)
	kid, err := c.t.branch.ChildAt(&c.t.cfg, lv.page, n)
	if err != nil {
		c.fail(c.t.verdict(lv.id, err))
		return 0, 0, false
	}
	return n, kid, true
}

// descendSeek routes from t.root to the leaf covering probe without per-level
// closure dispatch.
func (c *Cursor) descendSeek(firstB []byte, firstIsLeaf bool, firstEpoch uint8, probe []byte) bool {
	id := c.t.root
	for depth := 0; ; depth++ {
		if depth > maxDepth {
			c.fail(fmt.Errorf("%w: descent exceeded depth %d", ErrCorrupt, maxDepth))
			return false
		}
		var b []byte
		var isLeaf bool
		var ep uint8
		if depth == 0 && firstB != nil {
			b, isLeaf, ep = firstB, firstIsLeaf, firstEpoch
		} else {
			var err error
			b, isLeaf, ep, err = c.plainNodePage(id)
			if err != nil {
				c.fail(err)
				return false
			}
		}
		if isLeaf {
			c.bindLeaf(id, b, ep)
			return true
		}
		lv := c.pushBranch(id, b, ep)
		if c.t.w != nil {
			c.t.hasReadEpoch, c.t.readMaxEpoch = ep < 2, ep
		}
		i, child, err := c.t.branch.DescendIdx(&c.t.cfg, b, probe, c.t.tcFn)
		c.t.hasReadEpoch = false
		if err != nil {
			c.fail(c.t.verdict(id, err))
			return false
		}
		if c.t.tcErr != nil {
			err := c.t.tcErr
			c.t.tcErr = nil
			c.fail(err)
			return false
		}
		if child == 0 {
			c.fail(fmt.Errorf("%w: descent chose the null page", ErrCorrupt))
			return false
		}
		lv.idx = i + 1
		id = child
	}
}

// reset clears position state for a fresh seek.
func (c *Cursor) reset() {
	c.stack = c.stack[:0]
	c.leafID, c.leafPage, c.leafEpoch = 0, nil, 0
	c.fenceState = fenceUnknown
	c.winFenceChecked = false
	c.invalidate()
	c.fwdRun = 0
}

// loadCursorFence derives and validates the pinned leaf's exact half-open
// routing interval [fenceLo, fenceHi) top-down across c.stack (the root-to-leaf
// branch path). Overflow separators whose resident prefix is consistent disarm
// cleanly; any structural, empty-separator, or ancestor-containment fault fails
// the cursor closed with ErrCorrupt.
func (c *Cursor) loadCursorFence() {
	if c.t.w != nil && !c.verifyRetainedEpochs() {
		c.fenceState = fenceDisarmed
		return
	}
	lo, hi := c.fenceLo[:0], c.fenceHi[:0]
	hasLo, hasHi := false, false
	for i := range c.stack {
		lv := &c.stack[i]
		var disarm bool
		var err error
		lo, hasLo, hi, hasHi, disarm, err = c.t.stepRoutingFence(lv.id, lv.page, lv.idx, lo, hasLo, hi, hasHi)
		if err != nil {
			c.fail(err)
			c.fenceState = fenceDisarmed
			return
		}
		if disarm {
			c.fenceState = fenceDisarmed
			return
		}
	}
	c.fenceLo, c.fenceHasLo, c.fenceHi, c.fenceHasHi = lo, hasLo, hi, hasHi
	c.fenceState = fenceArmed
}

// checkWindowInFence verifies once per decoded window that c.leafPage's
// root-to-leaf routing fence [fenceLo, fenceHi) is armed and strictly bounds
// [c.key(0), c.key(len(c.ents)-1)].
func (c *Cursor) checkWindowInFence() bool {
	if c.winFenceChecked {
		return true
	}
	if c.fenceState == fenceUnknown {
		c.loadCursorFence()
	}
	if c.fenceState != fenceArmed {
		return false
	}
	if len(c.ents) > 0 {
		if (c.fenceHasLo && bytes.Compare(c.key(0), c.fenceLo) < 0) ||
			(c.fenceHasHi && bytes.Compare(c.key(len(c.ents)-1), c.fenceHi) >= 0) {
			c.fail(errCorruptSeekOrder)
			return false
		}
	}
	c.winFenceChecked = true
	return true
}

// probeInLeafFence reports whether probe is provably routed to c.leafPage.
func (c *Cursor) probeInLeafFence(probe []byte) bool {
	if c.leafPage == nil {
		return false
	}
	if c.fenceState == fenceUnknown {
		c.loadCursorFence()
	}
	if c.fenceState != fenceArmed {
		return false
	}
	if c.fenceHasLo && bytes.Compare(probe, c.fenceLo) < 0 {
		return false
	}
	if c.fenceHasHi && bytes.Compare(probe, c.fenceHi) >= 0 {
		return false
	}
	return true
}

// searchEnts returns the smallest index in [0, len(c.ents)] with key >= probe.
func (c *Cursor) searchEnts(probe []byte) int {
	lo, hi := 0, len(c.ents)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if bytes.Compare(c.key(mid), probe) < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo
}

// First positions at the tree's smallest key.
func (c *Cursor) First() bool {
	if c.boundsOn && !c.boundsEmpty && c.bounds.hasLo {
		return c.SeekGE(c.bounds.lo)
	}
	var rootB []byte
	var rootIsLeaf bool
	var rootEpoch uint8
	if c.bufMode != bufModePlain {
		if c.bufMode == bufModePending {
			var ok bool
			rootB, rootIsLeaf, rootEpoch, ok = c.resolveBuffered()
			if !ok {
				return false
			}
		}
		if c.mc != nil {
			return c.syncMC(c.mc.First())
		}
	}
	if !c.live() {
		return false
	}
	c.reset()
	c.fenceMiss = 0
	if c.sfxEmpty || c.boundsEmpty {
		return c.checkEmptySuffixRoot(rootB, rootIsLeaf)
	}
	if c.t.root == 0 {
		return false
	}
	if c.sfxOn {
		if !c.descendFirstMatch(c.t.root, rootB, rootIsLeaf, rootEpoch) {
			return false
		}
	} else if !c.descendWith(c.t.root, rootB, rootIsLeaf, rootEpoch, c.pickFirst) {
		return false
	}
	if !c.decodeGrpN(0, 1) {
		return false
	}
	return c.settleForward(0)
}

// Last positions at the tree's greatest key.
func (c *Cursor) Last() bool {
	if c.boundsOn && !c.boundsEmpty && c.bounds.hasHi {
		return c.SeekLT(c.bounds.hi)
	}
	var rootB []byte
	var rootIsLeaf bool
	var rootEpoch uint8
	if c.bufMode != bufModePlain {
		if c.bufMode == bufModePending {
			var ok bool
			rootB, rootIsLeaf, rootEpoch, ok = c.resolveBuffered()
			if !ok {
				return false
			}
		}
		if c.mc != nil {
			return c.syncMC(c.mc.Last())
		}
	}
	if !c.live() {
		return false
	}
	c.reset()
	c.fenceMiss = 0
	if c.sfxEmpty || c.boundsEmpty {
		return c.checkEmptySuffixRoot(rootB, rootIsLeaf)
	}
	if c.t.root == 0 {
		return false
	}
	if c.sfxOn {
		if !c.descendLastMatch(c.t.root, rootB, rootIsLeaf, rootEpoch) {
			return false
		}
	} else if !c.descendWith(c.t.root, rootB, rootIsLeaf, rootEpoch, c.pickLast) {
		return false
	}
	if !c.decodeGrpN(c.nGrps-1, 1) {
		return false
	}
	return c.settleBackward(len(c.ents) - 1)
}

// SeekGE positions at the first entry with key >= probe.
func (c *Cursor) SeekGE(probe []byte) bool {
	var rootB []byte
	var rootIsLeaf bool
	var rootEpoch uint8
	if c.bufMode != bufModePlain {
		if c.bufMode == bufModePending {
			var ok bool
			rootB, rootIsLeaf, rootEpoch, ok = c.resolveBuffered()
			if !ok {
				return false
			}
		}
		if c.mc != nil {
			return c.syncMC(c.mc.SeekGE(probe))
		}
	}
	if !c.live() {
		return false
	}
	probe = stageSeekProbe(probe, cap(c.kbuf) > 0 || cap(c.plainKbuf) > 0, &c.logBuf)
	if c.sfxEmpty || c.boundsEmpty {
		c.reset()
		return c.checkEmptySuffixRoot(rootB, rootIsLeaf)
	}
	if c.boundsOn {
		var ok bool
		probe, ok = c.bounds.clampSeekGE(probe)
		if !ok {
			c.reset()
			return c.checkEmptySuffixRoot(rootB, rootIsLeaf)
		}
	}
	if c.t.root == 0 {
		c.reset()
		return false
	}
	if c.t.w != nil && !c.verifyRetainedEpochs() {
		return false
	}
	if c.leafPage != nil && c.fenceMiss < 2 {
		// Tier 1: in-window containment proves probe routes to c.leafPage once
		// the pinned leaf's root-to-leaf fence is armed and bounds c.ents.
		if c.grp >= 0 && len(c.ents) > 0 &&
			bytes.Compare(probe, c.key(0)) >= 0 && bytes.Compare(probe, c.key(len(c.ents)-1)) <= 0 {
			if c.checkWindowInFence() {
				c.invalidate()
				c.fwdRun = 0
				c.fenceMiss = 0
				return c.guardSeekGE(c.settleForward(c.searchEnts(probe)), probe)
			}
			if c.err != nil {
				return false
			}
		}
		// Tier 2: leaf routing fence [fenceLo, fenceHi) for cross-group or
		// leaf-edge probes on the pinned leaf (paused after 2 uncorrelated misses).
		if c.probeInLeafFence(probe) {
			if c.grp == 0 && len(c.ents) > 0 && bytes.Compare(probe, c.key(0)) <= 0 {
				if !c.checkWindowInFence() {
					return false
				}
				c.invalidate()
				c.fwdRun = 0
				c.fenceMiss = 0
				return c.guardSeekGE(c.settleForward(0), probe)
			}
			c.invalidate()
			c.fwdRun = 0
			c.fenceMiss = 0
			goto seekPinnedLeaf
		}
		if c.err != nil {
			return false
		}
		c.fenceMiss++
	}
	{
		prevLeaf := c.leafID
		c.reset()
		if c.sfxOn {
			hit, ok := c.seekDescendMatch(probe, true, rootB, rootIsLeaf, rootEpoch)
			if !ok {
				return false
			}
			if prevLeaf != 0 && c.leafID == prevLeaf {
				c.fenceMiss = 0
			}
			if !hit {
				if !c.decodeGrpN(0, 1) {
					return false
				}
				return c.guardSeekGE(c.settleForward(0), probe)
			}
		} else {
			if !c.descendSeek(rootB, rootIsLeaf, rootEpoch, probe) {
				return false
			}
			if prevLeaf != 0 && c.leafID == prevLeaf {
				c.fenceMiss = 0
			}
		}
	}
seekPinnedLeaf:
	if c.t.w != nil {
		c.t.hasReadEpoch, c.t.readMaxEpoch = c.leafEpoch < 2, c.leafEpoch
	}
	g, err := c.t.leaf.SeekGroup(&c.t.cfg, c.leafPage, probe, c.t.tcFn)
	c.t.hasReadEpoch = false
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
	if c.fenceState == fenceArmed && !c.checkWindowInFence() {
		return false
	}
	return c.guardSeekGE(c.settleForward(c.searchEnts(probe)), probe)
}

// SeekLT positions at the last entry with key < probe — the strict
// predecessor.
func (c *Cursor) SeekLT(probe []byte) bool {
	var rootB []byte
	var rootIsLeaf bool
	var rootEpoch uint8
	if c.bufMode != bufModePlain {
		if c.bufMode == bufModePending {
			var ok bool
			rootB, rootIsLeaf, rootEpoch, ok = c.resolveBuffered()
			if !ok {
				return false
			}
		}
		if c.mc != nil {
			return c.syncMC(c.mc.SeekLT(probe))
		}
	}
	if !c.live() {
		return false
	}
	probe = stageSeekProbe(probe, cap(c.kbuf) > 0 || cap(c.plainKbuf) > 0, &c.logBuf)
	if c.sfxEmpty || c.boundsEmpty {
		c.reset()
		return c.checkEmptySuffixRoot(rootB, rootIsLeaf)
	}
	if c.boundsOn {
		var ok bool
		probe, ok = c.bounds.clampSeekLT(probe)
		if !ok {
			c.reset()
			return c.checkEmptySuffixRoot(rootB, rootIsLeaf)
		}
	}
	if c.t.root == 0 {
		c.reset()
		return false
	}
	if c.t.w != nil && !c.verifyRetainedEpochs() {
		return false
	}
	if c.leafPage != nil && c.fenceMiss < 2 {
		if c.grp >= 0 && len(c.ents) > 0 &&
			bytes.Compare(probe, c.key(0)) > 0 && bytes.Compare(probe, c.key(len(c.ents)-1)) <= 0 {
			if c.checkWindowInFence() {
				c.invalidate()
				c.fwdRun = 0
				c.fenceMiss = 0
				return c.guardSeekLT(c.settleBackward(c.searchEnts(probe)-1), probe)
			}
			if c.err != nil {
				return false
			}
		}
		if c.probeInLeafFence(probe) {
			if c.grp >= 0 && len(c.ents) > 0 && c.grp+c.win == c.nGrps && bytes.Compare(probe, c.key(len(c.ents)-1)) > 0 {
				if !c.checkWindowInFence() {
					return false
				}
				c.invalidate()
				c.fwdRun = 0
				c.fenceMiss = 0
				return c.guardSeekLT(c.settleBackward(len(c.ents)-1), probe)
			}
			c.invalidate()
			c.fwdRun = 0
			c.fenceMiss = 0
			goto seekPinnedLeafLT
		}
		if c.err != nil {
			return false
		}
		c.fenceMiss++
	}
	{
		prevLeaf := c.leafID
		c.reset()
		if c.sfxOn {
			hit, ok := c.seekDescendMatch(probe, false, rootB, rootIsLeaf, rootEpoch)
			if !ok {
				return false
			}
			if prevLeaf != 0 && c.leafID == prevLeaf {
				c.fenceMiss = 0
			}
			if !hit {
				return c.guardSeekLT(c.settleBackward(len(c.ents)-1), probe)
			}
		} else {
			if !c.descendSeek(rootB, rootIsLeaf, rootEpoch, probe) {
				return false
			}
			if prevLeaf != 0 && c.leafID == prevLeaf {
				c.fenceMiss = 0
			}
		}
	}
seekPinnedLeafLT:
	if c.t.w != nil {
		c.t.hasReadEpoch, c.t.readMaxEpoch = c.leafEpoch < 2, c.leafEpoch
	}
	g, err := c.t.leaf.SeekGroup(&c.t.cfg, c.leafPage, probe, c.t.tcFn)
	c.t.hasReadEpoch = false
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
	if c.fenceState == fenceArmed && !c.checkWindowInFence() {
		return false
	}
	return c.guardSeekLT(c.settleBackward(c.searchEnts(probe)-1), probe)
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
	if c.t.w != nil && !c.verifyRetainedEpochs() {
		return false
	}
	c.fenceMiss = 0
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
	if c.t.w != nil && !c.verifyRetainedEpochs() {
		return false
	}
	c.fenceMiss = 0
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
	if c.boundsOn {
		return c.settleForwardBounded(i)
	}
	win := len(c.ents) - 1
	if c.t.w != nil {
		win = 0
	}
	c.idx, c.valid, c.plainWin = i, true, win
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
	if c.boundsOn {
		return c.settleBackwardBounded(i)
	}
	win := len(c.ents) - 1
	if c.t.w != nil {
		win = 0
	}
	c.idx, c.valid, c.plainWin = i, true, win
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
		return c.descendFirstMatch(kid, nil, false, 0)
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
		return c.descendLastMatch(kid, nil, false, 0) && c.decodeGrpN(c.nGrps-1, 1)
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
	if c.t.w != nil && !c.verifyRetainedEpochs() {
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
					if bytes.Compare(c.Key(), c.logBuf) <= 0 {
						c.fail(errCorruptSeekOrder)
						return false
					}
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
