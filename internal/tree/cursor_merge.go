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
	quiescent  bool
	epoch      uint8
	nextLow    []byte
	nextLowBuf []byte
	page       []byte
	firstRun   int // start of this level's sources in mergeCursor.runs
	reseeks    int // remaining searches before merging; zero disables promotion
	merged     []node.Msg
}

// Each run is independently searchable through its on-page offsets.
// The first seek holds one position per nonempty run. mi splits
// consumed and unconsumed keys in both directions.
type msgStream struct {
	mi     int // next unconsumed message (forward order)
	prevEq int // scratch equal-range start during reverse step
	run    runView
	// Cache the decoded heads on either side of the split.
	cur    node.Msg
	curAt  int // mi value cur decodes; -1 = invalid
	prev   node.Msg
	prevAt int // split mi for which prev decodes mi-1; -1 = invalid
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
	leafID    node.UnitID
	leafPage  []byte
	seedPage  []byte // transient one-shot root page seeded by Cursor.resolveBuffered
	seedLeaf  bool
	leafEpoch uint8
	seedEpoch uint8
	grp       int // decoded restart group of leafPage
	nGrps     int

	key            []byte // current key, owned
	val            []byte // borrowed value (nil when ve != nil)
	ve             *node.ExtentRef
	veStore        node.ExtentRef
	valid          bool
	prevGrpChecked bool // m.ents[:m.li] verified strictly ascending inside [lowF, nextF)
	lastFromLeaf   bool // last emission was m.ents[m.li-1] from stepPrevInLeaf
	err            error
	decodeFailed   bool
	decodeSink     func(k, v []byte, ke *node.KeyExtentRef, ve *node.ExtentRef)
	logBuf         []byte
	predScratch    []byte
	predBound      []byte
	sfx            *suffixFilter
	bounds         *keyBounds
}

func (m *mergeCursor) reset(t *Tree) {
	if m.decodeSink == nil {
		m.decodeSink = m.onGroupEntry
	}
	m.t, m.gen = t, t.gen&^genPoisonBit
	m.truncate(0)
	m.ents = m.ents[:0]
	m.earena = m.earena[:0]
	m.li = 0
	m.leafID, m.leafPage, m.leafEpoch = 0, nil, 0
	m.seedPage, m.seedLeaf, m.seedEpoch = nil, false, 0
	m.grp, m.nGrps = 0, 0
	if m.key == nil {
		m.key = []byte{} // non-nil: a valid empty key is never nil
	} else {
		m.key = m.key[:0]
	}
	m.val, m.ve = nil, nil
	m.valid, m.prevGrpChecked, m.lastFromLeaf, m.err = false, false, false, nil
}

func (m *mergeCursor) releasePages() {
	full := m.lv[:cap(m.lv)]
	for i := range full {
		full[i].page = nil
		clear(full[i].merged[:cap(full[i].merged)])
	}
	clear(m.runs[:cap(m.runs)])
	m.truncate(0)
	clear(m.ents[:cap(m.ents)])
	m.ents = m.ents[:0]
	m.leafID, m.leafPage, m.leafEpoch = 0, nil, 0
	m.seedPage, m.seedLeaf, m.seedEpoch = nil, false, 0
	m.val, m.ve = nil, nil
	m.t = nil
	m.valid, m.prevGrpChecked, m.lastFromLeaf, m.err = false, false, false, nil
}

func (m *mergeCursor) fail(err error) {
	m.valid = false
	m.lastFromLeaf = false
	if m.err == nil {
		m.err = err
	}
}

func (m *mergeCursor) live() bool {
	if m.err != nil {
		return false
	}
	if (m.gen^m.t.gen)&^genPoisonBit != 0 {
		m.fail(ErrCursorInvalidated)
		return false
	}
	if err := m.t.gate(); err != nil {
		m.fail(err)
		return false
	}
	return true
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
		m.runs = m.runs[:m.lv[depth].firstRun]
		m.lv = m.lv[:depth]
	}
}

func (m *mergeCursor) addRun(v runView) {
	if v.n != 0 {
		m.minKnown = false
		m.runs = append(m.runs, msgStream{run: v, curAt: -1, prevAt: -1})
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
	lv := &m.lv[len(m.lv)-1]
	lv.id = id
	lv.epoch = ep
	lv.nsep = m.t.branch.SepCount(&m.t.cfg, b)
	lv.ci = -1
	lv.curLow = nil
	lv.curLowSet = false
	lv.nextLow = nil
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
	m.addRun(run)
	total := run.n
	for _, p := range pages {
		n, err := node.SidecarCount(&m.t.cfg, p.Buf)
		if err != nil {
			m.fail(m.t.verdict(p.ID, err))
			return lv
		}
		m.addRun(runView{t: m.t, id: p.ID, page: p.Buf, side: true, n: n})
		total += n
	}
	if count := len(m.runs) - lv.firstRun; count > 1 {
		// A repeated search probes roughly log2(N/count) slots per
		// run. The merge fold copies up to N entries per run. Wait
		// until the searches have paid comparable work; a short scan
		// or a fresh cursor never pays to materialize the whole chain.
		lv.reseeks = total / bits.Len(uint(total/count))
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
	m.addRun(v)
	return true
}

// fullSepLowInto resolves separator i's full key on branch page b into
// dst (always returning a non-nil slice when ok), resolving any key
// extent tail. False on a read failure (cursor failed).
func (m *mergeCursor) fullSepLowInto(id node.UnitID, b []byte, ep uint8, i int, dst *[]byte) ([]byte, bool) {
	*dst = (*dst)[:0]
	s, err := m.t.branch.SepAt(&m.t.cfg, b, i, dst)
	if err != nil {
		m.fail(m.t.verdict(id, err))
		return nil, false
	}
	if len(s.Key) == 0 && s.KeyExt == nil {
		return emptyKey(), true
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

// setChild routes a level at child ci, maintaining nextLow (the
// frontier boundary). Adjacent sibling steps reuse the shared boundary
// separator between curLow and nextLow by swapping their backing
// buffers instead of re-decoding SepAt.
func (m *mergeCursor) setChild(lv *mLevel, ci int) bool {
	old := lv.ci
	if ci == old {
		return true
	}
	m.prevGrpChecked = false
	if old > 0 && ci == old-1 && lv.curLowSet && ci < lv.nsep {
		lv.ci = ci
		lv.nextLow = lv.curLow
		lv.curLow = nil
		lv.curLowSet = false
		lv.curLowBuf, lv.nextLowBuf = lv.nextLowBuf, lv.curLowBuf
		return true
	}
	var carryCur []byte
	haveCarry := false
	if old >= 0 && ci == old+1 && lv.nextLow != nil {
		carryCur = lv.nextLow
		haveCarry = true
		lv.curLowBuf, lv.nextLowBuf = lv.nextLowBuf, lv.curLowBuf
	}
	lv.ci = ci
	lv.curLow = carryCur
	lv.curLowSet = haveCarry
	lv.nextLow = nil
	if ci < lv.nsep {
		low, ok := m.fullSepLowInto(lv.id, lv.page, lv.epoch, ci, &lv.nextLowBuf)
		if !ok {
			lv.curLow = nil
			lv.curLowSet = false
			return false
		}
		lv.nextLow = low
	}
	return true
}

// lowFrontier returns the inclusive lower key boundary of the active
// leaf's routed path (nil at the leftmost leaf of the tree), resolving
// and caching separator ci-1 on demand.
func (m *mergeCursor) lowFrontier() ([]byte, bool) {
	for i := len(m.lv) - 1; i >= 0; i-- {
		lv := &m.lv[i]
		if lv.ci > 0 {
			if !lv.curLowSet {
				low, ok := m.fullSepLowInto(lv.id, lv.page, lv.epoch, lv.ci-1, &lv.curLowBuf)
				if !ok {
					return nil, false
				}
				lv.curLow = low
				lv.curLowSet = true
			}
			return lv.curLow, true
		}
	}
	return nil, true
}

// childPtrAt is child ci's page id on branch page b; false on a
// verdict (cursor failed).
func (m *mergeCursor) childPtrAt(id node.UnitID, b []byte, ci int) (node.UnitID, bool) {
	if ci == 0 {
		return m.t.branch.Ptr0(&m.t.cfg, b), true
	}
	s, err := m.t.branch.SepAt(&m.t.cfg, b, ci-1, &m.t.kb)
	if err != nil {
		m.fail(m.t.verdict(id, err))
		return 0, false
	}
	return s.Ptr, true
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

// seekMsgs splits each run immediately before its first key >= bound.
// Filtering happens as each side of the split is consumed.
func (m *mergeCursor) seekMsgs(bound []byte) bool {
	for i := range m.runs {
		s := &m.runs[i]
		if bound != nil && s.run.msgs == nil && m.covers(s, bound) {
			continue
		}
		if m.err != nil {
			return false
		}
		m.minKnown = false
		if bound != nil && s.run.side {
			idx, err := node.SidecarLowerBound(&m.t.cfg, s.run.page, s.run.n, bound, validateMsg)
			if err != nil {
				m.fail(m.t.verdict(s.run.id, err))
				return false
			}
			s.mi = idx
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

// minimum finds the newest run at the smallest pending key. The first
// run wins ties. A cached index stays valid across leaf-only steps.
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
	m.leafID, m.leafPage, m.leafEpoch = id, b, ep
	m.nGrps = node.Groups(b)
	if m.nGrps == 0 {
		m.ents = m.ents[:0]
		m.earena = m.earena[:0]
		m.li, m.grp = 0, 0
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
	return !m.decodeFailed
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
		b, isLeaf, ep, ok := m.nodeOf(id)
		if !ok {
			return false
		}
		if m.sfxActive() && !m.sfx.matchPage(&m.t.cfg, b) {
			m.leafID, m.leafPage, m.leafEpoch = 0, nil, 0
			m.ents, m.earena = m.ents[:0], m.earena[:0]
			m.li, m.grp, m.nGrps = 0, 0, 0
			return true
		}
		if isLeaf {
			return m.landLeaf(b, id, ep, bound, rightEdge)
		}
		lv := m.pushLevel(id, b, ep)
		if m.err != nil {
			return false
		}
		ci := lv.nsep
		if rightEdge {
			for i := lv.firstRun; i < len(m.runs); i++ {
				m.runs[i].mi = m.runs[i].run.Len()
			}
		} else if ci, ok = m.routeFor(lv, bound); !ok {
			return false
		}
		if !m.setChild(lv, ci) {
			return false
		}
		if id, ok = m.childPtr(lv); !ok {
			return false
		}
	}
}

// frontier returns the low boundary of the nearest unexplored sibling
// subtree, walking from the deepest level up; nil means none (the walk
// is at the tree's right edge).
func (m *mergeCursor) frontier() []byte {
	for i := len(m.lv) - 1; i >= 0; i-- {
		if low := m.lv[i].nextLow; low != nil {
			return low
		}
	}
	return nil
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
			if !m.setChild(lv, next) {
				return false
			}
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
		// Candidate: minimum over the leaf entry and each run's
		// current message; the leaf window extends group by group as
		// consumption crosses it.
		for {
			for m.li >= len(m.ents) && m.grp+1 < m.nGrps {
				if !m.decodeLeafGroup(m.grp + 1) {
					return false
				}
			}
			if !sfxOn || m.li >= len(m.ents) || m.sfx.matchKey(w, m.entKey(m.li)) {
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
		if i := m.headRun; i >= 0 {
			k := m.runs[i].cur.Key
			if !haveCand || bytes.Compare(k, cand) <= 0 {
				cand, winner, haveCand = k, i, true
			}
		}
		if f := m.frontier(); !haveCand || f != nil && bytes.Compare(cand, f) >= 0 {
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
		if win.Op == opDel || sfxOn && !m.sfx.matchKey(w, cand) {
			continue
		}
		m.key = append(m.key[:0], cand...)
		m.val, m.ve = win.Val, nil
		m.valid = true
		return true
	}
}

// emitLeaf publishes the entry immediately before the leaf split.
func (m *mergeCursor) emitLeaf() bool {
	e := &m.ents[m.li-1]
	m.key = append(m.key[:0], m.entKey(m.li-1)...)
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
	if m.sfxEmpty() || m.boundsEmpty() {
		return m.checkEmptySuffixRoot()
	}
	if m.t.root == 0 {
		m.truncate(0)
		m.leafID = 0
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
		if !rok || !m.setChild(lv, ci) {
			return false
		}
		if id, rok = m.childPtr(lv); !rok {
			return false
		}
		depth++
	}
	m.truncate(depth)
	if id == m.leafID && m.leafID != 0 {
		// Same leaf: re-seek the group window and the index only.
		g, gok := m.groupFor(m.leafID, m.leafPage, m.leafEpoch, bound)
		if !gok {
			return false
		}
		if g != m.grp && m.nGrps > 0 {
			if !m.decodeLeafGroup(g) {
				return false
			}
		}
		m.seekLeaf(bound)
		return m.seekMsgs(bound)
	}
	return m.descendFrom(id, bound, false) && m.seekMsgs(bound)
}

func (m *mergeCursor) guardBound(ok bool, bound []byte) bool {
	if ok && bound != nil && bytes.Compare(m.key, bound) < 0 {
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
	if probe == nil {
		probe = emptyKey() // a nil probe is the empty key; nil bounds mean unbounded below
	}
	if m.boundsActive() {
		if m.boundsEmpty() {
			m.valid = false
			return m.checkEmptySuffixRoot()
		}
		if m.bounds.hasLo && bytes.Compare(probe, m.bounds.lo) < 0 {
			probe = m.bounds.lo
		}
		if m.bounds.hasHi && bytes.Compare(probe, m.bounds.hi) >= 0 {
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
	return m.descendFrom(m.t.root, nil, true) && m.stepPrevInLeaf(nil)
}

func (m *mergeCursor) SeekLT(probe []byte) bool {
	if !m.live() {
		return false
	}
	if probe == nil {
		probe = emptyKey() // a nil probe is the empty key; nil bounds mean unbounded below
	}
	if m.boundsActive() {
		if m.boundsEmpty() {
			m.valid = false
			return m.checkEmptySuffixRoot()
		}
		if m.bounds.hasHi && bytes.Compare(probe, m.bounds.hi) > 0 {
			probe = m.bounds.hi
		}
		if len(probe) == 0 || (m.bounds.hasLo && bytes.Compare(probe, m.bounds.lo) <= 0) {
			m.valid = false
			return m.checkEmptySuffixRoot()
		}
	}
	return m.position(probe) && m.stepPrevInLeaf(probe)
}

// verifyPrevGroup checks once per decoded group window that m.ents[:m.li] is
// strictly ascending and lies within [lowF, nextF).
func (m *mergeCursor) verifyPrevGroup(lowF []byte, checkNext bool) bool {
	if len(m.ents) > 0 {
		if lowF != nil && bytes.Compare(m.entKey(0), lowF) < 0 {
			m.fail(errCorruptSeekOrder)
			return false
		}
		if checkNext && m.li > 0 {
			if nextF := m.frontier(); nextF != nil && bytes.Compare(m.entKey(m.li-1), nextF) >= 0 {
				m.fail(errCorruptSeekOrder)
				return false
			}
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
	for i := range m.runs {
		s := &m.runs[i]
		for s.mi > 0 {
			pm, ok := m.prevMsg(s)
			if !ok {
				return false
			}
			if bound != nil && bytes.Compare(pm.Key, bound) >= 0 {
				s.mi--
				continue
			}
			if s.mi > 1 {
				prev, ok := m.msgAt(s, s.mi-2)
				if !ok {
					return false
				}
				if bytes.Compare(prev.Key, pm.Key) > 0 {
					m.fail(errCorruptSeekOrder)
					return false
				}
			}
			if m.sfxActive() && !m.sfx.matchKey(m.t.cfg.SuffixWidth, pm.Key) {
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
	lowF, lfOK := m.lowFrontier()
	if !lfOK {
		return false
	}
	if !m.prevGrpChecked && !m.verifyPrevGroup(lowF, true) {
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
			if !m.verifyPrevGroup(lowF, false) {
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
		if !haveCand || (winner != -1 && lowF != nil && bytes.Compare(cand, lowF) < 0) {
			if !haveCand && lowF == nil {
				return false
			}
			if hasLo && lowF != nil && bytes.Compare(lowF, lo) <= 0 {
				return false
			}
			if !m.crossFrontier(true) {
				return false
			}
			lowF, lfOK = m.lowFrontier()
			if !lfOK {
				return false
			}
			if !m.verifyPrevGroup(lowF, true) {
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
	if m.boundsActive() && m.bounds.hasLo && bytes.Compare(m.key, m.bounds.lo) <= 0 {
		m.valid = false
		return false
	}
	if len(m.key) == 0 {
		m.valid = false
		return false
	}
	m.logBuf = append(m.logBuf[:0], m.key...)
	return m.stepPrevInLeaf(m.logBuf)
}

// NextLogical advances past the remaining versions of the current
// logical key using node.SameLogicalKey.
func (m *mergeCursor) NextLogical() bool {
	if !m.live() || !m.valid {
		m.valid = false
		return false
	}
	w := m.t.cfg.SuffixWidth
	if w == 0 || len(m.key) < w {
		return m.Next()
	}
	m.logBuf = append(m.logBuf[:0], m.key...)
	for m.Next() {
		if !node.SameLogicalKey(m.logBuf, m.key, w) {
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
