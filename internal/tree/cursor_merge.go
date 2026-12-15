package tree

import (
	"bytes"
	"math/bits"
	"slices"

	"github.com/greatliontech/pando/internal/node"
)

// The buffered-tree cursor: a merge over the leaf stream and every
// ancestor's sorted message runs. Sources are ordered newest first:
// shallow before deep, in-page before chain head, head before tail,
// all messages before the leaf. The last equal key within a run is
// newest; a winning delete masks the key in every source.
//
// Emission is frontier-bounded: a candidate (the minimum over the
// current path's sources) may be emitted only while it precedes the
// FRONTIER — the low boundary of the nearest unexplored sibling
// subtree — because unexplored subtrees can hold smaller leaf keys
// than a shallow message. Reaching the frontier advances the deepest
// level's child and re-descends.
//
// Forward and backward movement step incrementally over the live
// descent stack across restart groups, siblings and suffix-pruned subtrees;
// SeekGE and SeekLT start on opposite sides of the same lower bound.

// mLevel is one branch on the merge cursor's descent. Routing uses
// DescendIdx and SepAt on demand, retaining only the current child's
// frontier boundaries.
type mLevel struct {
	id   node.UnitID
	nsep int // separator count; children = nsep + 1
	ci   int // current child (0 = below-first); -1 = not yet routed
	// nextLow is child ci+1's low boundary — separator ci's FULL key
	// (extent tail resolved), cloned; nil at the last child. The
	// resident prefix alone is NOT enough: the frontier compares it
	// against full keys with plain byte order, and resident prefixes
	// tie among themselves — a chain of keys sharing a resident-length
	// prefix would collapse boundaries and the walk would skip
	// subtrees.
	// curLow lazily caches child ci's low boundary (separator ci-1's full
	// key when ci > 0) for in-leaf reverse stepping; nextLow holds child
	// ci+1's low boundary (separator ci's full key; nil at the last child).
	curLow     []byte
	curLowBuf  []byte
	curLowSet  bool
	nextLowSet bool
	effBounds  bool
	quiescent  bool
	epoch      uint8
	nextLow    []byte
	nextLowBuf []byte
	effLow     []byte
	effHigh    []byte
	page       []byte
	firstRun   int // start of this level's sources in mergeCursor.runs
	reseeks    int // remaining searches before merging; zero disables promotion
	merged     []node.Msg
}

// Each run is independently searchable through its on-page offsets.
// The first seek holds one position per nonempty run. mi splits
// consumed and unconsumed keys in both directions.
type msgStream struct {
	mi        int // next unconsumed message (forward order)
	prevEq    int // scratch equal-range start during reverse step
	run       runView
	cur       node.Msg
	curAt     int // mi value cur decodes; -1 = invalid
	prev      node.Msg
	prevAt    int // split mi for which prev decodes mi-1; -1 = invalid
	prevOrdAt int // split mi for which run[mi-2] <= run[mi-1] was verified; -1 = unverified
	epoch     uint8
}

type mergeCursor struct {
	t   *Tree
	gen uint64

	lv   []mLevel
	runs []msgStream
	// headRun names the forward minimum when minKnown or the reverse
	// maximum after a reverse leaf emission (lastFromLeaf). Leaf-only
	// steps can compare against that head without re-scanning the runs.
	headRun  int
	minKnown bool
	ents     []wEnt
	earena   []byte // key arena for ents, reset per decode
	li       int

	// leafID names the leaf the window decodes (0 = none): a
	// re-position routed to the same leaf skips straight to the group
	// re-seek. Sound for the cursor's life: any tree mutation
	// invalidates the cursor permanently (gen check), so cached pages
	// are immutable.
	leafID      node.UnitID
	prunedID    node.UnitID
	leafPage    []byte
	seedPage    []byte // transient one-shot root page seeded by Cursor.resolveBuffered
	seedLeaf    bool
	leafEpoch   uint8
	prunedEpoch uint8
	seedEpoch   uint8
	grp         int // decoded restart group of leafPage
	nGrps       int

	key            []byte // message-emission key scratch, owned
	curKey         []byte // active emitted key (borrows earena on leaf hit, aliases key on message hit)
	val            []byte // borrowed value (nil when ve != nil)
	ve             *node.ExtentRef
	veStore        node.ExtentRef
	valid          bool
	grpDecoded     bool // m.ents currently holds the decoded entries of m.grp
	prevGrpChecked bool // m.ents[:m.li] verified strictly ascending inside [lowF, highF)
	lastFromLeaf   bool // last emission was m.ents[m.li-1] from stepPrevInLeaf
	dirty          bool // reset() ran since last releasePages
	encDirty       bool // operated on an encrypted tree since last releasePages
	lvDirty        int  // high-water len(m.lv) written since last releasePages
	runsDirty      int  // high-water len(m.runs) written since last releasePages
	entsDirty      int  // high-water len(m.ents) written since last releasePages
	err            error
	decodeFailed   bool
	decodeSink     func(k, v []byte, ke *node.KeyExtentRef, ve *node.ExtentRef)
	logBuf         []byte
	seekBuf        []byte
	predScratch    []byte
	predBound      []byte
	sfx            *suffixFilter
	bounds         *keyBounds
}

func (m *mergeCursor) reset(t *Tree) {
	if m.decodeSink == nil {
		m.decodeSink = m.onGroupEntry
	}
	m.dirty = true
	if t.cfg.Encrypted {
		m.encDirty = true
	}
	m.t, m.gen = t, t.gen&^genPoisonBit
	m.truncate(0)
	m.ents = m.ents[:0]
	m.earena = m.earena[:0]
	m.li = 0
	m.leafID, m.leafPage, m.leafEpoch = 0, nil, 0
	m.prunedID, m.prunedEpoch = 0, 0
	m.seedPage, m.seedLeaf, m.seedEpoch = nil, false, 0
	m.grp, m.nGrps = 0, 0
	if m.key == nil {
		m.key = []byte{} // non-nil: a valid empty key is never nil
	} else {
		m.key = m.key[:0]
	}
	m.curKey = m.key
	m.val, m.ve = nil, nil
	m.valid, m.grpDecoded, m.prevGrpChecked, m.lastFromLeaf, m.err = false, false, false, false, nil
}

func (m *mergeCursor) releasePages(enc bool) {
	enc = enc || m.encDirty || (m.t != nil && m.t.cfg.Encrypted)
	m.encDirty = false
	if !m.dirty && !enc {
		return
	}
	dirtyLv := m.lv[:min(m.lvDirty, cap(m.lv))]
	for i := range dirtyLv {
		dirtyLv[i].page = nil
		dirtyLv[i].curLow = nil
		dirtyLv[i].nextLow = nil
		dirtyLv[i].effLow = nil
		dirtyLv[i].effHigh = nil
		dirtyLv[i].curLowSet = false
		dirtyLv[i].nextLowSet = false
		dirtyLv[i].effBounds = false
		if cap(dirtyLv[i].merged) > 0 {
			clear(dirtyLv[i].merged[:cap(dirtyLv[i].merged)])
			dirtyLv[i].merged = dirtyLv[i].merged[:0]
		}
	}
	if enc {
		full := m.lv[:cap(m.lv)]
		for i := range full {
			clear(full[i].curLowBuf[:cap(full[i].curLowBuf)])
			full[i].curLowBuf = full[i].curLowBuf[:0]
			clear(full[i].nextLowBuf[:cap(full[i].nextLowBuf)])
			full[i].nextLowBuf = full[i].nextLowBuf[:0]
		}
	}
	clear(m.runs[:min(m.runsDirty, cap(m.runs))])
	m.truncate(0)
	clear(m.ents[:min(m.entsDirty, cap(m.ents))])
	m.ents = m.ents[:0]
	m.lvDirty, m.runsDirty, m.entsDirty = 0, 0, 0
	m.dirty = false
	if enc {
		clear(m.earena[:cap(m.earena)])
		m.earena = m.earena[:0]
		clear(m.key[:cap(m.key)])
		m.key = m.key[:0]
		clear(m.logBuf[:cap(m.logBuf)])
		clear(m.seekBuf[:cap(m.seekBuf)])
		clear(m.predScratch[:cap(m.predScratch)])
		clear(m.predBound[:cap(m.predBound)])
	}
	m.logBuf = m.logBuf[:0]
	m.seekBuf = m.seekBuf[:0]
	m.predScratch = m.predScratch[:0]
	m.predBound = m.predBound[:0]
	m.leafID, m.leafPage, m.leafEpoch = 0, nil, 0
	m.prunedID, m.prunedEpoch = 0, 0
	m.seedPage, m.seedLeaf, m.seedEpoch = nil, false, 0
	m.curKey, m.val, m.ve = nil, nil, nil
	m.t = nil
	m.valid, m.grpDecoded, m.prevGrpChecked, m.lastFromLeaf, m.err = false, false, false, false, nil
}

func (m *mergeCursor) fail(err error) {
	m.valid = false
	m.lastFromLeaf = false
	m.gen = ^uint64(0)
	if m.err == nil {
		m.err = err
	}
}

func (m *mergeCursor) live() bool {
	m.t.tcErr, m.t.hasReadEpoch = nil, false
	return m.gen == m.t.gen || m.liveSlow()
}

func (m *mergeCursor) liveSlow() bool {
	if m.err != nil {
		return false
	}
	if (m.gen^m.t.gen)&^genPoisonBit != 0 {
		m.fail(ErrCursorInvalidated)
		return false
	}
	m.fail(m.t.errPoisoned())
	return false
}

func (m *mergeCursor) seedRoot(b []byte, isLeaf bool, ep uint8) {
	m.seedPage, m.seedLeaf, m.seedEpoch = b, isLeaf, ep
}

func (m *mergeCursor) parentEpoch() uint8 {
	if n := len(m.lv); n > 0 {
		return m.lv[n-1].epoch
	}
	return m.t.rootMaxEpoch
}

// nodeOf reads, verifies and types a node page through the tree's one
// classification: the page and whether it is the tree's leaf; a page
// of neither node kind fails the cursor as corrupt before any layout
// reads it.
func (m *mergeCursor) nodeOf(id node.UnitID) (b []byte, isLeaf bool, ep uint8, ok bool) {
	if m.seedPage != nil && id == m.t.root {
		b, isLeaf, ep = m.seedPage, m.seedLeaf, m.seedEpoch
		m.seedPage, m.seedLeaf, m.seedEpoch = nil, false, 0
	} else {
		var err error
		if m.t.w != nil {
			ep, err = m.t.stepFrameEpoch(id, m.parentEpoch())
			if err != nil {
				m.fail(err)
				return nil, false, 0, false
			}
		}
		b, isLeaf, err = m.t.nodePage(id)
		if err != nil {
			m.fail(err)
			return nil, false, 0, false
		}
	}
	if !isLeaf && m.t.bb != nil {
		if len(m.lv) > 0 && m.lv[len(m.lv)-1].quiescent {
			if err := m.t.verifyQuiescentChildBranch(id, b); err != nil {
				m.fail(err)
				return nil, false, 0, false
			}
		} else if !node.SubtreeBuffered(b) {
			if err := m.t.verifyQuiescentBranch(id, b); err != nil {
				m.fail(err)
				return nil, false, 0, false
			}
		}
	}
	return b, isLeaf, ep, true
}

// truncate discards a path suffix and exactly the runs owned by it.
func (m *mergeCursor) truncate(depth int) {
	if depth < len(m.lv) {
		m.minKnown = false
		if depth == 0 {
			m.leafID, m.leafPage, m.leafEpoch = 0, nil, 0
		}
		m.prunedID, m.prunedEpoch = 0, 0
		m.runs = m.runs[:m.lv[depth].firstRun]
		m.lv = m.lv[:depth]
	}
}

func (m *mergeCursor) addRun(v runView, ep uint8) {
	if v.n != 0 || (v.side && m.t.w != nil) {
		m.minKnown = false
		m.runs = append(m.runs, msgStream{run: v, curAt: -1, prevAt: -1, prevOrdAt: -1, epoch: ep})
		if len(m.runs) > m.runsDirty {
			m.runsDirty = len(m.runs)
		}
	}
}

// pushLevel resolves the chain through the normal bounded, typed walk.
// Copy the page descriptors: the walk's scratch belongs to the tree and
// the next cursor (or even the next level) can overwrite it.
func (m *mergeCursor) pushLevel(id node.UnitID, b []byte, ep uint8) *mLevel {
	if n := len(m.lv); n < cap(m.lv) {
		m.lv = m.lv[:n+1]
	} else {
		m.lv = append(m.lv, mLevel{})
	}
	if len(m.lv) > m.lvDirty {
		m.lvDirty = len(m.lv)
	}
	lv := &m.lv[len(m.lv)-1]
	lv.id = id
	lv.epoch = ep
	lv.nsep = m.t.branch.SepCount(&m.t.cfg, b)
	lv.ci = -1
	lv.curLow = nil
	lv.curLowSet = false
	lv.nextLow = nil
	lv.nextLowSet = false
	lv.effLow = nil
	lv.effHigh = nil
	lv.effBounds = false
	lv.page, lv.firstRun, lv.reseeks = b, len(m.runs), 0
	// Sticky down quiescent subtrees by induction: nodeOf rejects any child
	// with SubtreeBuffered(b) == true beneath a quiescent parent before
	// pushLevel is reached, so every pushed descendant under a quiescent
	// ancestor also satisfies !node.SubtreeBuffered(b).
	lv.quiescent = !node.SubtreeBuffered(b)
	if lv.quiescent {
		return lv
	}
	run, err := m.t.inPageRun(id, b)
	if err != nil {
		m.fail(err)
		return lv
	}
	pages, err := m.t.branchChainEpoch(id, b, ep)
	if err != nil {
		m.fail(err)
		return lv
	}
	need := len(pages)
	if run.n > 0 {
		need++
	}
	m.runs = slices.Grow(m.runs, need)
	m.addRun(run, ep)
	total := run.n
	sideEp := ep
	for _, p := range pages {
		if m.t.w != nil {
			var herr error
			sideEp, herr = m.t.stepFrameEpoch(p.ID, sideEp)
			if herr != nil {
				m.fail(herr)
				return lv
			}
		}
		n, err := node.SidecarCount(&m.t.cfg, p.Buf)
		if err != nil {
			m.fail(m.t.verdict(p.ID, err))
			return lv
		}
		m.addRun(runView{t: m.t, id: p.ID, page: p.Buf, side: true, n: n}, sideEp)
		total += n
	}
	if m.t.w == nil {
		if count := len(m.runs) - lv.firstRun; count > 1 {
			// A repeated search probes roughly log2(N/count) slots per
			// run. The merge fold copies up to N entries per run. Wait
			// until the searches have paid comparable work; a short scan
			// or a fresh cursor never pays to materialize the whole chain.
			lv.reseeks = total / bits.Len(uint(total/count))
		}
	}
	return lv
}

// promote replaces the current level's streams by a single sorted view.
// Drop the deeper path before changing its run offsets; position is
// about to re-route it anyway. No merged view survives a cursor reset.
func (m *mergeCursor) promote(depth int) bool {
	lv := &m.lv[depth]
	v, err := m.t.bufferedRunInto(lv.id, lv.page, lv.merged[:0])
	if err != nil {
		m.fail(err)
		return false
	}
	m.truncate(depth + 1)
	m.runs = m.runs[:lv.firstRun]
	lv.merged = v.msgs
	m.addRun(v, lv.epoch)
	return true
}

func (m *mergeCursor) verifyRetainedEpochs() bool {
	curEp := m.t.rootMaxEpoch
	for i := range m.lv {
		lv := &m.lv[i]
		ep, err := m.t.stepFrameEpoch(lv.id, min(curEp, lv.epoch))
		if err != nil {
			m.fail(err)
			return false
		}
		lv.epoch = ep
		curEp = ep
		runEnd := len(m.runs)
		if i+1 < len(m.lv) {
			runEnd = m.lv[i+1].firstRun
		}
		sideEp := ep
		for j := lv.firstRun; j < runEnd; j++ {
			s := &m.runs[j]
			if !s.run.side {
				s.epoch = ep
				continue
			}
			hopEp, herr := m.t.stepFrameEpoch(s.run.id, min(sideEp, s.epoch))
			if herr != nil {
				m.fail(herr)
				return false
			}
			s.epoch = hopEp
			sideEp = hopEp
		}
	}
	if m.leafID != 0 {
		ep, err := m.t.stepFrameEpoch(m.leafID, min(curEp, m.leafEpoch))
		if err != nil {
			m.fail(err)
			return false
		}
		m.leafEpoch = ep
	} else if m.prunedID != 0 {
		ep, err := m.t.stepFrameEpoch(m.prunedID, min(curEp, m.prunedEpoch))
		if err != nil {
			m.fail(err)
			return false
		}
		m.prunedEpoch = ep
	}
	return true
}

// fullSepLowInto resolves separator i's full key on branch page b into
// dst (always returning a non-nil slice when ok), resolving any key
// extent tail. False on a read failure (cursor failed).
func (m *mergeCursor) fullSepLowInto(id node.UnitID, b []byte, ep uint8, i int, dst *[]byte) ([]byte, bool) {
	*dst = (*dst)[:0]
	var s node.Sep
	var err error
	switch br := m.t.branch.(type) {
	case node.BranchBuffered:
		s, err = br.SepAt(&m.t.cfg, b, i, dst)
	case node.BranchSegregated:
		s, err = br.SepAt(&m.t.cfg, b, i, dst)
	case node.BranchPlain:
		s, err = br.SepAt(&m.t.cfg, b, i, dst)
	default:
		s, err = m.t.branch.SepAt(&m.t.cfg, b, i, dst)
	}
	if err != nil {
		m.fail(m.t.verdict(id, err))
		return nil, false
	}
	if len(s.Key) == 0 && s.KeyExt == nil {
		m.fail(errCorruptSeekOrder)
		return nil, false
	}
	var low []byte
	if len(*dst) > 0 && len(s.Key) == len(*dst) && &s.Key[0] == &(*dst)[0] {
		low = *dst
	} else {
		low = append((*dst)[:0], s.Key...)
	}
	if s.KeyExt != nil {
		if m.t.w != nil {
			m.t.hasReadEpoch, m.t.readMaxEpoch = ep < 2, ep
		}
		tail, err := m.t.keyTail(*s.KeyExt)
		m.t.hasReadEpoch = false
		if err != nil {
			m.fail(err)
			return nil, false
		}
		low = append(low, tail...)
	}
	*dst = low[:0]
	return low, true
}

// setChild routes a level at child ci, lazily invalidating curLow and
// nextLow while reusing any already-materialized shared boundary separator
// across adjacent sibling steps by swapping backing buffers.
func (m *mergeCursor) setChild(lv *mLevel, ci int) {
	old := lv.ci
	if ci == old {
		return
	}
	m.prevGrpChecked = false
	m.leafID, m.leafPage, m.leafEpoch = 0, nil, 0
	m.prunedID, m.prunedEpoch = 0, 0
	lv.effLow, lv.effHigh, lv.effBounds = nil, nil, false
	if old > 0 && ci == old-1 && lv.curLowSet && ci < lv.nsep {
		lv.ci = ci
		lv.nextLow = lv.curLow
		lv.nextLowSet = true
		lv.curLow = nil
		lv.curLowSet = ci == 0
		lv.curLowBuf, lv.nextLowBuf = lv.nextLowBuf, lv.curLowBuf
		return
	}
	if old >= 0 && ci == old+1 && lv.nextLowSet && old < lv.nsep {
		lv.ci = ci
		lv.curLow = lv.nextLow
		lv.curLowSet = true
		lv.nextLow = nil
		lv.nextLowSet = ci >= lv.nsep
		lv.curLowBuf, lv.nextLowBuf = lv.nextLowBuf, lv.curLowBuf
		return
	}
	lv.ci = ci
	lv.curLow = nil
	lv.curLowSet = ci <= 0
	lv.nextLow = nil
	lv.nextLowSet = ci >= lv.nsep
}

func (m *mergeCursor) atLeftEdge() bool {
	for i := range m.lv {
		if m.lv[i].ci > 0 {
			return false
		}
	}
	return true
}

// ensureBounds inductively resolves, validates, and caches the nested half-open
// key intervals [effLow(i), effHigh(i)) across m.lv[:depth]. Every routed child
// interval must satisfy [effLow(i), effHigh(i)) ⊆ [effLow(i-1), effHigh(i-1))
// with effLow(i) < effHigh(i); any separator violating ancestor containment or
// intra-branch ascending order fails closed with errCorruptSeekOrder.
func (m *mergeCursor) ensureBounds(depth int) ([]byte, []byte, bool) {
	if depth <= 0 {
		return nil, nil, true
	}
	if m.t.w != nil && !m.verifyRetainedEpochs() {
		return nil, nil, false
	}
	if top := &m.lv[depth-1]; top.effBounds {
		return top.effLow, top.effHigh, true
	}
	var inLow, inHigh []byte
	for i := 0; i < depth; i++ {
		lv := &m.lv[i]
		if lv.effBounds {
			inLow, inHigh = lv.effLow, lv.effHigh
			continue
		}
		if !lv.curLowSet {
			if lv.ci > 0 {
				low, ok := m.fullSepLowInto(lv.id, lv.page, lv.epoch, lv.ci-1, &lv.curLowBuf)
				if !ok {
					return nil, nil, false
				}
				lv.curLow = low
			} else {
				lv.curLow = nil
			}
			lv.curLowSet = true
		}
		if !lv.nextLowSet {
			if lv.ci >= 0 && lv.ci < lv.nsep {
				high, ok := m.fullSepLowInto(lv.id, lv.page, lv.epoch, lv.ci, &lv.nextLowBuf)
				if !ok {
					return nil, nil, false
				}
				lv.nextLow = high
			} else {
				lv.nextLow = nil
			}
			lv.nextLowSet = true
		}
		outLow := inLow
		if lv.curLow != nil {
			if inLow != nil && bytes.Compare(lv.curLow, inLow) < 0 {
				m.fail(errCorruptSeekOrder)
				return nil, nil, false
			}
			if inHigh != nil && bytes.Compare(lv.curLow, inHigh) >= 0 {
				m.fail(errCorruptSeekOrder)
				return nil, nil, false
			}
			outLow = lv.curLow
		}
		outHigh := inHigh
		if lv.nextLow != nil {
			if outLow != nil && bytes.Compare(lv.nextLow, outLow) <= 0 {
				m.fail(errCorruptSeekOrder)
				return nil, nil, false
			}
			if inHigh != nil && bytes.Compare(lv.nextLow, inHigh) >= 0 {
				m.fail(errCorruptSeekOrder)
				return nil, nil, false
			}
			outHigh = lv.nextLow
		}
		lv.effLow, lv.effHigh, lv.effBounds = outLow, outHigh, true
		inLow, inHigh = outLow, outHigh
	}
	return inLow, inHigh, true
}

func (m *mergeCursor) ancestorLowFrontier(depth int) ([]byte, bool) {
	low, _, ok := m.ensureBounds(depth)
	return low, ok
}

// lowFrontier returns the validated inclusive lower key boundary of the active
// leaf's routed path (nil at the leftmost leaf of the tree).
func (m *mergeCursor) lowFrontier() ([]byte, bool) {
	return m.ancestorLowFrontier(len(m.lv))
}

// childPtrAt is child ci's page id on branch page b without reconstructing
// separator keys; false on a verdict (cursor failed).
func (m *mergeCursor) childPtrAt(id node.UnitID, b []byte, ci int) (node.UnitID, bool) {
	ptr, err := m.t.branch.ChildAt(&m.t.cfg, b, ci)
	if err != nil {
		m.fail(m.t.verdict(id, err))
		return 0, false
	}
	return ptr, true
}

// childPtr is the routed child's page id; false on a verdict.
func (m *mergeCursor) childPtr(lv *mLevel) (node.UnitID, bool) {
	return m.childPtrAt(lv.id, lv.page, lv.ci)
}

// routeFor is the child index covering bound (0 when bound is nil).
// The descent compare may tie through an overflow separator's extent;
// a failed tail read parks in tcErr and MUST surface here — trusting
// the conservative equal would silently mis-route the walk.
func (m *mergeCursor) routeFor(lv *mLevel, bound []byte) (int, bool) {
	if bound == nil {
		return 0, true
	}
	if m.t.w != nil {
		m.t.hasReadEpoch, m.t.readMaxEpoch = lv.epoch < 2, lv.epoch
	}
	idx, _, err := m.t.branch.DescendIdx(&m.t.cfg, lv.page, bound, m.t.tcFn)
	m.t.hasReadEpoch = false
	if err != nil {
		m.fail(m.t.verdict(lv.id, err))
		return 0, false
	}
	if err := m.t.checkTC(); err != nil {
		m.fail(err)
		return 0, false
	}
	return idx + 1, true
}

// msgAt keeps decoding and corruption handling out of the head cache checks.
func (m *mergeCursor) msgAt(lv *msgStream, i int) (node.Msg, bool) {
	msg, err := lv.run.At(i)
	if err != nil {
		m.fail(err)
		return node.Msg{}, false
	}
	return msg, true
}

// curMsg returns the decoded message at lv.mi, cached until mi moves.
func (m *mergeCursor) curMsg(lv *msgStream) (node.Msg, bool) {
	if lv.curAt == lv.mi {
		return lv.cur, true
	}
	return m.curMsgSlow(lv)
}

func (m *mergeCursor) curMsgSlow(lv *msgStream) (node.Msg, bool) {
	msg, ok := m.msgAt(lv, lv.mi)
	if !ok {
		return node.Msg{}, false
	}
	lv.cur, lv.curAt = msg, lv.mi
	return msg, true
}

// prevMsg returns the decoded message at lv.mi-1, cached until mi moves.
// prevAt stores lv.mi (not mi-1) so prevMsg matches curMsg's exact AST
// budget and inlines into stepPrevInLeaf; callers ensure lv.mi > 0.
func (m *mergeCursor) prevMsg(lv *msgStream) (node.Msg, bool) {
	if lv.prevAt == lv.mi {
		return lv.prev, true
	}
	return m.prevMsgSlow(lv)
}

func (m *mergeCursor) prevMsgSlow(lv *msgStream) (node.Msg, bool) {
	msg, ok := m.msgAt(lv, lv.mi-1)
	if !ok {
		return node.Msg{}, false
	}
	lv.prev, lv.prevAt = msg, lv.mi
	return msg, true
}

// covers reports whether a positioned run still straddles the new
// probe. Nearby seeks often stay between two pending messages while
// crossing many leaf keys. The strict lower comparison is essential:
// an equal predecessor would hide the beginning of a duplicate group.
func (m *mergeCursor) covers(s *msgStream, bound []byte) bool {
	if s.prevAt != s.mi && s.curAt != s.mi {
		return false
	}
	if s.mi > 0 {
		prev, ok := m.prevMsg(s)
		if !ok || bytes.Compare(prev.Key, bound) >= 0 {
			return false
		}
	}
	if s.mi < s.run.n {
		cur, ok := m.curMsg(s)
		return ok && bytes.Compare(cur.Key, bound) >= 0
	}
	return true
}

//go:noinline
func bufferSeekFallback(bb BufferedBranch, c *node.Config, page []byte, n int, key []byte, check func(node.Msg) error) (idx int, prev node.Msg, hasPrev bool, cur node.Msg, hasCur bool, err error) {
	if bb == nil {
		return 0, node.Msg{}, false, node.Msg{}, false, errNilBufferedBranch
	}
	idx, hasPrev, hasCur, err = bb.BufferSeek(c, page, n, key, check, &prev, &cur)
	return idx, prev, hasPrev, cur, hasCur, err
}

// seekMsgs splits each run immediately before its first key >= bound.
// Filtering happens as each side of the split is consumed.
func (m *mergeCursor) seekMsgs(bound []byte) bool {
	for i := range m.runs {
		s := &m.runs[i]
		if s.run.n == 0 {
			s.mi = 0
			continue
		}
		if bound != nil && s.run.msgs == nil && m.covers(s, bound) {
			continue
		}
		if m.err != nil {
			return false
		}
		m.minKnown = false
		if bound != nil && s.run.msgs == nil {
			var idx int
			var prev, cur node.Msg
			var hasPrev, hasCur bool
			var err error
			if s.run.side {
				idx, hasPrev, hasCur, err = node.SidecarSeek(&m.t.cfg, s.run.page, s.run.n, bound, validateMsg, &prev, &cur)
			} else if bb, ok := m.t.bb.(node.BranchBuffered); ok {
				idx, hasPrev, hasCur, err = bb.BufferSeek(&m.t.cfg, s.run.page, s.run.n, bound, validateMsg, &prev, &cur)
			} else {
				idx, prev, hasPrev, cur, hasCur, err = bufferSeekFallback(m.t.bb, &m.t.cfg, s.run.page, s.run.n, bound, validateMsg)
			}
			if err != nil {
				m.fail(m.t.verdict(s.run.id, err))
				return false
			}
			s.mi = idx
			if hasPrev {
				s.prev, s.prevAt = prev, idx
			}
			if hasCur {
				s.cur, s.curAt = cur, idx
			}
			continue
		}
		lo, hi := 0, s.run.Len()
		for bound != nil && lo < hi {
			mid := int(uint(lo+hi) >> 1)
			msg, err := s.run.At(mid)
			if err != nil {
				m.fail(err)
				return false
			}
			if bytes.Compare(msg.Key, bound) < 0 {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
		s.mi = lo
	}
	return true
}

func (m *mergeCursor) ancestorFrontier(depth int) ([]byte, bool) {
	_, high, ok := m.ensureBounds(depth)
	return high, ok
}

// minimum finds the earliest run holding the smallest current message key.
// On equal keys, the lowest run index (newest ancestor / newest run) wins;
// minKnown stays valid across leaf-only forward steps.
func (m *mergeCursor) minimum() bool {
	m.headRun = -1
	for i := range m.runs {
		s := &m.runs[i]
		if s.mi == s.run.n {
			continue
		}
		msg, ok := m.curMsg(s)
		if !ok {
			return false
		}
		if m.headRun < 0 || bytes.Compare(msg.Key, m.runs[m.headRun].cur.Key) < 0 {
			m.headRun = i
		}
	}
	m.minKnown = true
	return true
}

// entKey returns decoded entry i's key span.
func (m *mergeCursor) entKey(i int) []byte {
	e := &m.ents[i]
	return m.earena[e.ko : e.ko+e.kl]
}

// groupFor is the restart group covering bound on leaf page b (group
// 0 when bound is nil or precedes every restart). The compare may tie
// through an overflow restart's extent; a parked read failure surfaces
// here.
func (m *mergeCursor) groupFor(id node.UnitID, b []byte, ep uint8, bound []byte) (int, bool) {
	if bound == nil {
		return 0, true
	}
	if m.t.w != nil {
		m.t.hasReadEpoch, m.t.readMaxEpoch = ep < 2, ep
	}
	sg, err := m.t.leaf.SeekGroup(&m.t.cfg, b, bound, m.t.tcFn)
	m.t.hasReadEpoch = false
	if err != nil {
		m.fail(m.t.verdict(id, err))
		return 0, false
	}
	if err := m.t.checkTC(); err != nil {
		m.fail(err)
		return 0, false
	}
	return max(sg, 0), true
}

// landLeaf decodes only the group covering bound, or the last group
// when entering from the right edge.
func (m *mergeCursor) landLeaf(b []byte, id node.UnitID, ep uint8, bound []byte, rightEdge bool) bool {
	m.prevGrpChecked = false
	m.prunedID, m.prunedEpoch = 0, 0
	m.leafID, m.leafPage, m.leafEpoch = id, b, ep
	m.nGrps = node.Groups(b)
	if m.nGrps == 0 {
		if _, _, ok := m.ensureBounds(len(m.lv)); !ok {
			return false
		}
		m.ents = m.ents[:0]
		m.earena = m.earena[:0]
		m.li, m.grp = 0, 0
		m.grpDecoded = false
		return true
	}
	g := m.nGrps - 1
	if !rightEdge {
		var ok bool
		if g, ok = m.groupFor(id, b, ep, bound); !ok {
			return false
		}
	}
	if !m.decodeLeafGroup(g) {
		return false
	}
	if rightEdge {
		m.li = len(m.ents)
	} else {
		m.seekLeaf(bound)
	}
	return true
}

func (m *mergeCursor) onGroupEntry(k, v []byte, ke *node.KeyExtentRef, ve *node.ExtentRef) {
	if m.decodeFailed {
		return
	}
	ko, kl := len(m.earena), len(k)
	m.earena = append(m.earena, k...)
	if ke != nil {
		tail, err := m.t.keyTail(*ke)
		if err != nil {
			m.fail(err)
			m.decodeFailed = true
			return
		}
		m.earena = append(m.earena, tail...)
		kl += len(tail)
	}
	n := len(m.ents)
	if n < cap(m.ents) {
		m.ents = m.ents[:n+1]
	} else {
		m.ents = append(m.ents, wEnt{})
	}
	if n+1 > m.entsDirty {
		m.entsDirty = n + 1
	}
	ep := &m.ents[n]
	ep.ko, ep.kl = ko, kl
	if ve == nil {
		ep.val, ep.hasVE = v, false
	} else {
		ep.val, ep.ve, ep.hasVE = nil, *ve, true
	}
}

// decodeLeafGroup decodes restart group g of the current leaf into
// the window; keys materialize into the arena (extent tails
// resolved), values borrowed or referenced. decodeGrpN (cursor.go) is
// this body's twin — kept separate for the seek floor, pinned
// against drift by TestLeafDecodePathsAgree.
func (m *mergeCursor) decodeLeafGroup(g int) bool {
	m.prevGrpChecked = false
	m.grpDecoded = false
	m.ents = m.ents[:0]
	m.earena = m.earena[:0]
	m.li = 0
	m.grp = g
	if m.decodeSink == nil {
		m.decodeSink = m.onGroupEntry
	}
	m.decodeFailed = false
	if m.t.w != nil {
		m.t.hasReadEpoch, m.t.readMaxEpoch = m.leafEpoch < 2, m.leafEpoch
	}
	derr := m.t.leaf.DecodeGroup(&m.t.cfg, m.leafPage, g, &m.t.kb, m.decodeSink)
	m.t.hasReadEpoch = false
	if derr != nil {
		m.fail(m.t.verdict(m.leafID, derr))
		return false
	}
	if m.decodeFailed {
		return false
	}
	lowF, _, ok := m.ensureBounds(len(m.lv))
	if !ok {
		return false
	}
	if len(m.ents) > 0 && lowF != nil && bytes.Compare(m.entKey(0), lowF) < 0 {
		m.fail(errCorruptSeekOrder)
		return false
	}
	m.grpDecoded = true
	return true
}

// verifyLevelRuns enforces [inLow, inHigh) containment and endpoint ordering
// across every non-empty buffered run (in-page and sidecar) owned by a pushed
// non-root branch level.
func (m *mergeCursor) verifyLevelRuns(firstRun int, inLow, inHigh []byte) bool {
	for i := firstRun; i < len(m.runs); i++ {
		s := &m.runs[i]
		n := s.run.Len()
		if n == 0 {
			continue
		}
		var firstMsg, lastMsg node.Msg
		if err := s.run.Endpoints(&firstMsg, &lastMsg); err != nil {
			m.fail(err)
			return false
		}
		if inLow != nil && bytes.Compare(firstMsg.Key, inLow) < 0 {
			m.fail(errCorruptMsgOrder)
			return false
		}
		if n > 1 && bytes.Compare(firstMsg.Key, lastMsg.Key) > 0 {
			m.fail(errCorruptSeekOrder)
			return false
		}
		if inHigh != nil && bytes.Compare(lastMsg.Key, inHigh) >= 0 {
			m.fail(errCorruptMsgOrder)
			return false
		}
		if s.mi == 0 {
			s.cur, s.curAt = firstMsg, 0
		} else if s.mi == 1 {
			s.prev, s.prevAt = firstMsg, 1
		}
		if n > 1 {
			if s.mi == n {
				s.prev, s.prevAt = lastMsg, n
			} else if s.mi == n-1 {
				s.cur, s.curAt = lastMsg, n-1
			}
		}
	}
	return true
}

// descendFrom pushes the path covering bound. With no bound it enters
// from the left or right edge. A suffix-disjoint child contributes an
// empty window: ancestor messages in that child's range still compete.
func (m *mergeCursor) descendFrom(id node.UnitID, bound []byte, rightEdge bool) bool {
	for {
		if len(m.lv) > maxDepth {
			m.fail(errCorruptDepth)
			return false
		}
		for i := range m.lv {
			if m.lv[i].id == id {
				m.fail(errCorruptDepth)
				return false
			}
		}
		b, isLeaf, ep, ok := m.nodeOf(id)
		if !ok {
			return false
		}
		if m.sfxActive() && !m.sfx.matchPage(&m.t.cfg, b) {
			m.leafID, m.leafPage, m.leafEpoch = 0, nil, 0
			if len(m.lv) > 0 {
				m.prunedID, m.prunedEpoch = id, ep
			} else {
				m.prunedID, m.prunedEpoch = 0, 0
			}
			if _, _, ok := m.ensureBounds(len(m.lv)); !ok {
				return false
			}
			m.ents, m.earena = m.ents[:0], m.earena[:0]
			m.li, m.grp, m.nGrps = 0, 0, 0
			m.grpDecoded = false
			return true
		}
		if isLeaf {
			return m.landLeaf(b, id, ep, bound, rightEdge)
		}
		lv := m.pushLevel(id, b, ep)
		if m.err != nil {
			return false
		}
		depth := len(m.lv) - 1
		ci := lv.nsep
		if rightEdge {
			for i := lv.firstRun; i < len(m.runs); i++ {
				m.runs[i].mi = m.runs[i].run.Len()
			}
		} else if ci, ok = m.routeFor(lv, bound); !ok {
			return false
		}
		if depth > 0 && len(m.runs) > lv.firstRun {
			inLow, inHigh, ok := m.ensureBounds(depth)
			if !ok || !m.verifyLevelRuns(lv.firstRun, inLow, inHigh) {
				return false
			}
		}
		m.setChild(lv, ci)
		if id, ok = m.childPtr(lv); !ok {
			return false
		}
	}
}

// frontier returns the low boundary of the nearest unexplored sibling
// subtree, walking from the deepest level up and resolving separator ci
// lazily on demand; nil means none (the walk is at the tree's right edge).
func (m *mergeCursor) frontier() ([]byte, bool) {
	return m.ancestorFrontier(len(m.lv))
}

// crossFrontier pops exhausted levels and enters the adjacent sibling
// at its near edge. A popped level must not have a pending message on
// the unexplored side of its split: that key would be outside the page's
// child ranges. Ancestor runs retain their positions.
func (m *mergeCursor) crossFrontier(reverse bool) bool {
	for len(m.lv) > 0 {
		lv := &m.lv[len(m.lv)-1]
		next := lv.ci + 1
		if reverse {
			next = lv.ci - 1
		}
		if next >= 0 && next <= lv.nsep {
			m.setChild(lv, next)
			kid, ok := m.childPtr(lv)
			if !ok {
				return false
			}
			return m.descendFrom(kid, nil, reverse)
		}
		for i := lv.firstRun; i < len(m.runs); i++ {
			s := &m.runs[i]
			if reverse && s.mi > 0 || !reverse && s.mi < s.run.Len() {
				m.fail(errCorruptMsgOrder)
				return false
			}
		}
		m.truncate(len(m.lv) - 1)
	}
	return false
}

// stepForward emits the next merged entry at or after the current
// position (sources already positioned). False when exhausted or
// failed.
func (m *mergeCursor) stepForward() bool {
	m.prevGrpChecked = false
	m.lastFromLeaf = false
	sfxOn := m.sfxActive()
	bndsOn := m.boundsActive()
	hasHi := bndsOn && m.bounds.hasHi
	var hi []byte
	if hasHi {
		hi = m.bounds.hi
	}
	w := m.t.cfg.SuffixWidth
	for {
		if !m.live() {
			return false
		}
		f, ok := m.frontier()
		if !ok {
			return false
		}
		// Candidate: minimum over the leaf entry and each run's
		// current message; the leaf window extends group by group as
		// consumption crosses it.
		for {
			for m.li >= len(m.ents) && m.grp+1 < m.nGrps {
				havePrevLast := len(m.ents) > 0
				if havePrevLast {
					m.predScratch = append(m.predScratch[:0], m.entKey(len(m.ents)-1)...)
				}
				if !m.decodeLeafGroup(m.grp + 1) {
					return false
				}
				if havePrevLast && len(m.ents) > 0 && bytes.Compare(m.predScratch, m.entKey(0)) >= 0 {
					m.fail(errCorruptSeekOrder)
					return false
				}
			}
			if m.li >= len(m.ents) {
				break
			}
			ek := m.entKey(m.li)
			if f != nil && bytes.Compare(ek, f) >= 0 {
				m.fail(errCorruptSeekOrder)
				return false
			}
			if !sfxOn || m.sfx.matchKey(w, ek) {
				break
			}
			m.li++
		}
		// Presence is its own fact: the empty key is a candidate
		// like any other, and its slice may be nil.
		var cand []byte
		haveCand := m.li < len(m.ents)
		if haveCand {
			cand = m.entKey(m.li)
		}
		if !m.minKnown && !m.minimum() {
			return false
		}
		winner := -1
		if !sfxOn {
			if i := m.headRun; i >= 0 {
				k := m.runs[i].cur.Key
				if !haveCand || bytes.Compare(k, cand) <= 0 {
					cand, winner, haveCand = k, i, true
				}
			}
		} else {
			for m.headRun >= 0 {
				s := &m.runs[m.headRun]
				k := s.cur.Key
				if haveCand && bytes.Compare(k, cand) > 0 {
					break
				}
				if (f != nil && bytes.Compare(k, f) >= 0) || (hasHi && bytes.Compare(k, hi) >= 0) {
					if !haveCand {
						cand, winner, haveCand = k, m.headRun, true
					}
					break
				}
				if m.sfx.matchKey(w, k) {
					cand, winner, haveCand = k, m.headRun, true
					break
				}
				// Advance s across consecutive suffix-excluded messages bounded by
				// cand, f, and hi, enforcing ascending message order on every skip.
				for {
					prevKey := k
					s.mi++
					if s.mi == s.run.n {
						break
					}
					msg, ok := m.curMsg(s)
					if !ok {
						return false
					}
					k = msg.Key
					if bytes.Compare(k, prevKey) < 0 {
						m.fail(errCorruptSeekOrder)
						return false
					}
					if (haveCand && bytes.Compare(k, cand) > 0) ||
						(f != nil && bytes.Compare(k, f) >= 0) ||
						(hasHi && bytes.Compare(k, hi) >= 0) ||
						m.sfx.matchKey(w, k) {
						break
					}
				}
				if !m.minimum() {
					return false
				}
			}
		}
		cross := !haveCand || (winner >= 0 && f != nil && bytes.Compare(cand, f) >= 0)
		if cross {
			if hasHi && f != nil && bytes.Compare(f, hi) >= 0 {
				m.valid = false
				return false
			}
			// Unexplored subtrees may hold smaller keys.
			if !m.crossFrontier(false) {
				m.valid = false
				return false
			}
			continue
		}
		if hasHi && bytes.Compare(cand, hi) >= 0 {
			m.valid = false
			return false
		}
		// First equal run wins; find the winning run's newest
		// (last) equal message and advance every source past the key.
		// cand's bytes are stable through the emission (advancing
		// indices moves no bytes), so no defensive copy.
		if winner < 0 {
			m.li++
			return m.emitLeaf()
		}
		if sfxOn && !m.sfx.matchKey(w, cand) {
			m.fail(errCorruptMsgOrder)
			return false
		}
		m.minKnown = false
		var win node.Msg
		for i := winner; i < len(m.runs); i++ {
			lv := &m.runs[i]
			for lv.mi < lv.run.Len() {
				cm, ok := m.curMsg(lv)
				if !ok {
					return false
				}
				if !bytes.Equal(cm.Key, cand) {
					if bytes.Compare(cm.Key, cand) < 0 {
						m.fail(errCorruptSeekOrder)
						return false
					}
					break
				}
				if i == winner {
					win = cm
				}
				lv.mi++
			}
		}
		if m.li < len(m.ents) && bytes.Equal(m.entKey(m.li), cand) {
			m.li++
		}
		if win.Op == opDel {
			continue
		}
		m.key = append(m.key[:0], cand...)
		m.curKey = m.key
		m.val, m.ve = win.Val, nil
		m.valid = true
		return true
	}
}

// emitLeaf publishes the entry immediately before the leaf split,
// borrowing directly from m.earena without copying key bytes into m.key.
func (m *mergeCursor) emitLeaf() bool {
	e := &m.ents[m.li-1]
	if e.kl == 0 {
		m.curKey = emptyKey()
	} else {
		m.curKey = m.earena[e.ko : e.ko+e.kl : e.ko+e.kl]
	}
	if e.hasVE {
		m.ve, m.val = &m.veStore, nil
		m.veStore = e.ve
	} else {
		m.val, m.ve = e.val, nil
	}
	m.valid = true
	return true
}

// seekLeaf positions the leaf index at the first entry >= bound.
func (m *mergeCursor) seekLeaf(bound []byte) {
	lo := 0
	if bound != nil {
		hi := len(m.ents)
		for lo < hi {
			mid := int(uint(lo+hi) >> 1)
			if bytes.Compare(m.entKey(mid), bound) < 0 {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
	}
	m.li = lo
}

// position splits all sources at bound, ready for either direction. The descent
// reuses the cached path prefix whose route for bound is unchanged —
// a level's separator count and run descriptors survive across
// seeks — and the cached leaf window when the route lands on the same
// leaf. Cache soundness rides cursor invalidation:
// any mutation fails the cursor for good, so cached pages never go
// stale within its life.
func (m *mergeCursor) position(bound []byte) bool {
	m.valid = false
	m.prevGrpChecked = false
	m.lastFromLeaf = false
	if m.t.w != nil && !m.verifyRetainedEpochs() {
		return false
	}
	if m.sfxEmpty() || m.boundsEmpty() {
		return m.checkEmptySuffixRoot()
	}
	if m.t.root == 0 {
		m.truncate(0)
		m.leafID = 0
		m.prunedID, m.prunedEpoch = 0, 0
		return false
	}
	// Route through the cached levels while they match.
	id := m.t.root
	depth := 0
	for depth < len(m.lv) && m.lv[depth].id == id {
		lv := &m.lv[depth]
		if bound != nil && lv.reseeks > 0 {
			lv.reseeks--
			if lv.reseeks == 0 && !m.promote(depth) {
				return false
			}
		}
		ci, rok := m.routeFor(lv, bound)
		if !rok {
			return false
		}
		oldCI := lv.ci
		m.setChild(lv, ci)
		if id, rok = m.childPtr(lv); !rok {
			return false
		}
		depth++
		if oldCI >= 0 && ci != oldCI {
			break
		}
	}
	m.truncate(depth)
	if id == m.leafID && m.leafID != 0 {
		// Same leaf: re-seek the group window and the index only.
		g, gok := m.groupFor(m.leafID, m.leafPage, m.leafEpoch, bound)
		if !gok {
			return false
		}
		if (g != m.grp || !m.grpDecoded) && m.nGrps > 0 {
			if !m.decodeLeafGroup(g) {
				return false
			}
		}
		m.seekLeaf(bound)
		return m.seekMsgs(bound)
	}
	if !m.descendFrom(id, bound, false) {
		return false
	}
	if len(m.lv) == 0 && m.leafID == 0 {
		// Root page itself was suffix-disjoint; nothing in the tree can match.
		return false
	}
	return m.seekMsgs(bound)
}

func (m *mergeCursor) guardBound(ok bool, bound []byte) bool {
	if ok && bound != nil && bytes.Compare(m.curKey, bound) < 0 {
		m.fail(errCorruptSeekOrder)
		return false
	}
	return ok
}

func (m *mergeCursor) First() bool {
	if !m.live() {
		return false
	}
	if m.boundsActive() && !m.boundsEmpty() && m.bounds.hasLo {
		return m.SeekGE(m.bounds.lo)
	}
	return m.position(nil) && m.stepForward()
}

func (m *mergeCursor) SeekGE(probe []byte) bool {
	if !m.live() {
		return false
	}
	probe = stageSeekProbe(probe, cap(m.earena) > 0 || cap(m.key) > 0, &m.seekBuf)
	if m.boundsActive() {
		var ok bool
		probe, ok = m.bounds.clampSeekGE(probe)
		if !ok {
			m.valid = false
			return m.checkEmptySuffixRoot()
		}
	}
	return m.position(probe) && m.guardBound(m.stepForward(), probe)
}

func (m *mergeCursor) Next() bool {
	if !m.live() || !m.valid {
		m.valid = false
		return false
	}
	if m.t.w != nil && !m.verifyRetainedEpochs() {
		return false
	}
	return m.stepForward()
}

func (m *mergeCursor) Last() bool {
	if !m.live() {
		return false
	}
	if m.boundsActive() && !m.boundsEmpty() && m.bounds.hasHi {
		return m.SeekLT(m.bounds.hi)
	}
	m.valid, m.lastFromLeaf = false, false
	if m.sfxEmpty() || m.boundsEmpty() || m.t.root == 0 {
		return m.checkEmptySuffixRoot()
	}
	m.truncate(0)
	if !m.descendFrom(m.t.root, nil, true) {
		return false
	}
	if len(m.lv) == 0 && m.leafID == 0 {
		return false
	}
	return m.stepPrevInLeaf(nil)
}

func (m *mergeCursor) SeekLT(probe []byte) bool {
	if !m.live() {
		return false
	}
	probe = stageSeekProbe(probe, cap(m.earena) > 0 || cap(m.key) > 0, &m.seekBuf)
	if m.boundsActive() {
		var ok bool
		probe, ok = m.bounds.clampSeekLT(probe)
		if !ok {
			m.valid = false
			return m.checkEmptySuffixRoot()
		}
	}
	return m.position(probe) && m.stepPrevInLeaf(probe)
}

// verifyPrevGroup checks once per decoded group window that m.ents[:m.li] is
// strictly ascending and lies within [lowF, highF).
func (m *mergeCursor) verifyPrevGroup(checkNext bool) bool {
	lowF, highF, ok := m.ensureBounds(len(m.lv))
	if !ok {
		return false
	}
	if len(m.ents) > 0 {
		if lowF != nil && bytes.Compare(m.entKey(0), lowF) < 0 {
			m.fail(errCorruptSeekOrder)
			return false
		}
		if checkNext && m.li > 0 && highF != nil && bytes.Compare(m.entKey(m.li-1), highF) >= 0 {
			m.fail(errCorruptSeekOrder)
			return false
		}
	}
	for j := 1; j < m.li; j++ {
		if bytes.Compare(m.entKey(j-1), m.entKey(j)) >= 0 {
			m.fail(errCorruptSeekOrder)
			return false
		}
	}
	m.prevGrpChecked = true
	return true
}

// maximum finds the newest run at the largest eligible key below bound.
// As in minimum, an earlier run wins ties. Retreating the split leaves
// the prior position available to a subsequent forward step.
func (m *mergeCursor) maximum(bound []byte) bool {
	m.headRun = -1
	sfxOn := m.sfxActive()
	w := m.t.cfg.SuffixWidth
	lvl := 0
	for i := range m.runs {
		if sfxOn {
			for lvl+1 < len(m.lv) && i >= m.lv[lvl+1].firstRun {
				lvl++
			}
		}
		s := &m.runs[i]
		var ancLow []byte
		ancLowLoaded := false
		for s.mi > 0 {
			pm, ok := m.prevMsg(s)
			if !ok {
				return false
			}
			if s.mi > 1 && s.prevOrdAt != s.mi {
				prev, ok := m.msgAt(s, s.mi-2)
				if !ok {
					return false
				}
				if bytes.Compare(prev.Key, pm.Key) > 0 {
					m.fail(errCorruptSeekOrder)
					return false
				}
				s.prevOrdAt = s.mi
			}
			if bound != nil && bytes.Compare(pm.Key, bound) >= 0 {
				s.mi--
				continue
			}
			if sfxOn && !m.sfx.matchKey(w, pm.Key) {
				if lvl > 0 {
					if !ancLowLoaded {
						ancLow, ok = m.ancestorLowFrontier(lvl)
						if !ok {
							return false
						}
						ancLowLoaded = true
					}
					if ancLow != nil && bytes.Compare(pm.Key, ancLow) < 0 {
						if m.headRun < 0 || bytes.Compare(pm.Key, m.runs[m.headRun].prev.Key) > 0 {
							m.headRun = i
						}
						break
					}
				}
				s.mi--
				continue
			}
			if m.headRun < 0 || bytes.Compare(pm.Key, m.runs[m.headRun].prev.Key) > 0 {
				m.headRun = i
			}
			break
		}
	}
	return true
}

// stepPrevInLeaf steps backward strictly below origBound across groups,
// sibling subtrees, and suffix-pruned subtrees,
// keeping each run and the leaf positioned just past the emitted key so
// subsequent Prev() and Next() calls remain incremental.
func (m *mergeCursor) stepPrevInLeaf(origBound []byte) bool {
	m.minKnown = false
	wasLeaf := m.lastFromLeaf
	m.lastFromLeaf = false
	m.valid = false
	if m.leafID != 0 && m.nGrps > 0 && !m.grpDecoded {
		if !m.decodeLeafGroup(m.grp) {
			return false
		}
		m.li = len(m.ents)
	}
	if !m.prevGrpChecked && !m.verifyPrevGroup(true) {
		return false
	}
	sfxOn := m.sfxActive()
	hasLo := m.boundsActive() && m.bounds.hasLo
	var lo []byte
	if hasLo {
		lo = m.bounds.lo
	}
	w := m.t.cfg.SuffixWidth
	bound := origBound
	boundIsOrig := true
	reuseMax := wasLeaf
	crossedGrp := false
	for {
		if !m.live() {
			return false
		}
		for {
			if wasLeaf {
				wasLeaf = false
				m.li--
			} else {
				for m.li > 0 && bound != nil && bytes.Compare(m.entKey(m.li-1), bound) >= 0 {
					if crossedGrp && (!sfxOn || m.sfx.matchKey(w, m.entKey(m.li-1))) {
						m.fail(errCorruptSeekOrder)
						return false
					}
					m.li--
				}
			}
			if sfxOn {
				for m.li > 0 && !m.sfx.matchKey(w, m.entKey(m.li-1)) {
					m.li--
				}
			}
			if m.li > 0 || m.grp == 0 {
				break
			}
			haveNextFirst := len(m.ents) > 0
			if haveNextFirst {
				m.predScratch = append(m.predScratch[:0], m.entKey(0)...)
			}
			if !m.decodeLeafGroup(m.grp - 1) {
				return false
			}
			m.li = len(m.ents)
			crossedGrp = true
			if m.li > 0 && haveNextFirst && bytes.Compare(m.entKey(m.li-1), m.predScratch) >= 0 {
				m.fail(errCorruptSeekOrder)
				return false
			}
			if !m.verifyPrevGroup(false) {
				return false
			}
		}
		var cand []byte
		haveCand := m.li > 0
		if haveCand {
			cand = m.entKey(m.li - 1)
		}
		winner := -1
		if !reuseMax && !m.maximum(bound) {
			return false
		}
		reuseMax = false
		if i := m.headRun; i >= 0 {
			k := m.runs[i].prev.Key
			if !haveCand || bytes.Compare(k, cand) >= 0 {
				cand, winner, haveCand = k, i, true
			}
		}
		needCross := !haveCand
		var lowF []byte
		haveLowF := false
		if !needCross && winner != -1 {
			var ok bool
			lowF, ok = m.lowFrontier()
			if !ok {
				return false
			}
			haveLowF = true
			if lowF != nil && bytes.Compare(cand, lowF) < 0 {
				needCross = true
			}
		}
		if needCross {
			if !haveCand && m.atLeftEdge() {
				return false
			}
			if hasLo {
				if !haveLowF {
					var ok bool
					lowF, ok = m.lowFrontier()
					if !ok {
						return false
					}
				}
				if lowF != nil && bytes.Compare(lowF, lo) <= 0 {
					return false
				}
			}
			if !m.crossFrontier(true) {
				return false
			}
			if !m.verifyPrevGroup(true) {
				return false
			}
			crossedGrp = false
			continue
		}
		if !boundIsOrig && origBound != nil && bytes.Compare(cand, origBound) >= 0 {
			m.fail(errCorruptSeekOrder)
			return false
		}
		if hasLo && bytes.Compare(cand, lo) < 0 {
			return false
		}
		var win node.Msg
		haveMsg := false
		if winner != -1 {
			if sfxOn && !m.sfx.matchKey(w, cand) {
				m.fail(errCorruptMsgOrder)
				return false
			}
			for i := range m.runs {
				lv := &m.runs[i]
				lv.prevEq = lv.mi
				for lv.prevEq > 0 {
					var pm node.Msg
					var ok bool
					if lv.prevEq == lv.mi {
						pm, ok = m.prevMsg(lv)
					} else {
						pm, ok = m.msgAt(lv, lv.prevEq-1)
					}
					if !ok {
						return false
					}
					if !bytes.Equal(pm.Key, cand) {
						if bytes.Compare(pm.Key, cand) > 0 {
							m.fail(errCorruptSeekOrder)
							return false
						}
						break
					}
					if i == winner && !haveMsg {
						win, haveMsg = pm, true
					}
					lv.prevEq--
				}
			}
		}
		if haveMsg && win.Op == opDel {
			if hasLo && bytes.Compare(cand, lo) <= 0 {
				return false
			}
			for i := range m.runs {
				m.runs[i].mi = m.runs[i].prevEq
			}
			if m.li > 0 && bytes.Equal(m.entKey(m.li-1), cand) {
				m.li--
			}
			if len(cand) == 0 {
				bound = emptyKey()
			} else {
				m.predBound = append(m.predBound[:0], cand...)
				bound = m.predBound
			}
			boundIsOrig = false
			crossedGrp = false
			continue
		}
		if haveMsg {
			m.key = append(m.key[:0], cand...)
			m.curKey = m.key
			m.val, m.ve = win.Val, nil
			m.valid = true
			return true
		}
		m.lastFromLeaf = true
		return m.emitLeaf()
	}
}

func (m *mergeCursor) Prev() bool {
	if !m.live() || !m.valid {
		m.valid = false
		return false
	}
	if m.t.w != nil && !m.verifyRetainedEpochs() {
		return false
	}
	if m.boundsActive() && m.bounds.hasLo && bytes.Compare(m.curKey, m.bounds.lo) <= 0 {
		m.valid = false
		return false
	}
	if len(m.curKey) == 0 {
		m.valid = false
		return false
	}
	m.logBuf = append(m.logBuf[:0], m.curKey...)
	return m.stepPrevInLeaf(m.logBuf)
}

func abovePrefix(bound, prefix []byte) bool {
	return bound == nil || bytes.Compare(bound[:min(len(bound), len(prefix))], prefix) > 0
}

// NextLogical advances past the remaining versions of the current
// logical key using node.SameLogicalKey, skipping remaining in-window
// versions and homogeneous version groups via VersionRunEnd whenever
// pending messages and the sibling frontier sit strictly above the
// current logical prefix.
func (m *mergeCursor) NextLogical() bool {
	if !m.live() || !m.valid {
		m.valid = false
		return false
	}
	if m.t.w != nil && !m.verifyRetainedEpochs() {
		return false
	}
	w := m.t.cfg.SuffixWidth
	if w == 0 || len(m.curKey) < w {
		return m.Next()
	}
	m.logBuf = append(m.logBuf[:0], m.curKey...)
	m.valid = false
	m.lastFromLeaf = false
	if len(m.runs) > 0 && !m.minKnown && !m.minimum() {
		return false
	}
	var msgKey []byte
	if len(m.runs) > 0 && m.headRun >= 0 {
		msgKey = m.runs[m.headRun].cur.Key
	}
	prefix := m.logBuf[:len(m.logBuf)-w]
	leafReady := false
	if m.li < len(m.ents) {
		leafReady = bytes.Compare(m.entKey(m.li), m.logBuf) > 0
	} else if m.grp+1 < m.nGrps {
		leafReady = m.grpDecoded && len(m.ents) > 0 && bytes.Compare(m.entKey(len(m.ents)-1), m.logBuf) >= 0
	}
	if m.leafPage != nil && leafReady && abovePrefix(msgKey, prefix) {
		f, ok := m.frontier()
		if !ok {
			return false
		}
		if abovePrefix(f, prefix) {
			prev := m.logBuf
			var lastInWin []byte
			for m.li < len(m.ents) && node.SameLogicalKey(m.logBuf, m.entKey(m.li), w) {
				ek := m.entKey(m.li)
				if bytes.Compare(ek, prev) <= 0 {
					m.fail(errCorruptSeekOrder)
					return false
				}
				prev = ek
				lastInWin = ek
				m.li++
			}
			if m.li >= len(m.ents) && m.grp+1 < m.nGrps {
				if lastInWin != nil {
					m.predScratch = append(m.predScratch[:0], lastInWin...)
					prev = m.predScratch
				}
				g := m.grp + 1
				for g < m.nGrps {
					idx, all, err := m.t.leaf.VersionRunEnd(&m.t.cfg, m.leafPage, g, m.logBuf)
					if err != nil {
						m.fail(m.t.verdict(m.leafID, err))
						return false
					}
					if all {
						m.grp = g
						m.ents = m.ents[:0]
						m.li = 0
						m.grpDecoded = false
						m.prevGrpChecked = false
						g++
						continue
					}
					if !m.decodeLeafGroup(g) {
						return false
					}
					if len(m.ents) > 0 {
						ek0 := m.entKey(0)
						if bytes.Compare(ek0, prev) <= 0 {
							m.fail(errCorruptSeekOrder)
							return false
						}
						prev = ek0
					}
					for k := 1; k < idx && k < len(m.ents); k++ {
						ek := m.entKey(k)
						if bytes.Compare(ek, prev) <= 0 {
							m.fail(errCorruptSeekOrder)
							return false
						}
						prev = ek
					}
					m.li = min(idx, len(m.ents))
					break
				}
			}
		}
	}
	for m.stepForward() {
		if !node.SameLogicalKey(m.logBuf, m.curKey, w) {
			if bytes.Compare(m.curKey, m.logBuf) <= 0 {
				m.fail(errCorruptSeekOrder)
				return false
			}
			return true
		}
	}
	return false
}

// Shared structural-corruption error forms for buffered merge cursors.
const (
	errCorruptMsgOrder  node.StructError = "buffered messages beyond their page's child ranges"
	errCorruptDepth     node.StructError = "merge descent exceeded depth 64"
	errCorruptSeekOrder node.StructError = "seek landed out of probe order"
)
