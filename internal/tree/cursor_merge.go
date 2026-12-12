package tree

import (
	"bytes"

	"github.com/greatliontech/pando/internal/node"
)

// The buffered-tree cursor: a merge over the leaf stream and every
// ancestor level's message run. Newest wins per key — position is age:
// a shallower level's message beats a deeper one's, every message
// beats the leaf entry, the last of equal keys within one run is the
// newest arrival, and a delete message masks the key entirely.
//
// Emission is frontier-bounded: a candidate (the minimum over the
// current path's sources) may be emitted only while it precedes the
// FRONTIER — the low boundary of the nearest unexplored sibling
// subtree — because unexplored subtrees can hold smaller leaf keys
// than a shallow message. Reaching the frontier advances the deepest
// level's child and re-descends.
//
// Forward and backward movement step incrementally over the live
// descent stack across restart groups, sibling subtrees
// (advanceFrontier / retreatFrontier), and suffix-pruned subtrees;
// cold Last/SeekLT entry points resolve via backStep.

// mLevel is one branch on the merge cursor's descent. Children and
// separator lows are NOT materialized: routing uses DescendIdx and
// SepAt on demand — cloning every separator per level was the
// dominant per-seek cost — and only the one boundary the frontier
// logic consults (nextLow) is held.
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
	nextLow    []byte
	nextLowBuf []byte
	msgsBuf    []node.Msg
	mi         int     // next unconsumed message (forward order)
	prevEq     int     // scratch equal-range start during reverse step
	run        runView // the buffered run over the level's page — the page's one holder
	// cur caches the decoded message at mi: the candidate fold probes
	// every level once per emission, and re-decoding the header each
	// probe was the scan's largest per-entry cost after the escapes.
	cur       node.Msg
	curAt     int // mi value cur decodes; -1 = invalid
	prev      node.Msg
	prevAt    int // mi-1 value prev decodes; -1 = invalid
	prevOrdAt int // mi value whose (mi-2, mi-1) order was verified; -1 = none
}

type mergeCursor struct {
	t   *Tree
	gen uint64

	lv     []mLevel
	ents   []wEnt
	earena []byte // key arena for ents, reset per decode
	li     int

	// leafID names the leaf the window decodes (0 = none): a
	// re-position routed to the same leaf skips straight to the group
	// re-seek. Sound for the cursor's life: any tree mutation
	// invalidates the cursor permanently (gen check), so cached pages
	// are immutable.
	leafID   node.UnitID
	leafPage []byte
	seedPage []byte // transient one-shot root page seeded by Cursor.resolveBuffered
	seedLeaf bool
	grp      int // decoded restart group of leafPage
	nGrps    int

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
	predBest       []byte
	predHaveBest   bool
	predBound      []byte
	predMsgs       []node.Msg
	predKB         []byte
	predFull       []byte
	predLeafBest   []byte
	predLeafHave   bool
	predLeafFail   bool
	predLeafSfx    bool
	predLeafW      int
	predLeafBnd    []byte
	predLeafSink   func(k, v []byte, ke *node.KeyExtentRef, ve *node.ExtentRef)
	sfx            *suffixFilter
	bounds         *keyBounds
}

func (m *mergeCursor) reset(t *Tree) {
	if m.decodeSink == nil {
		m.decodeSink = m.onGroupEntry
		m.predLeafSink = m.onPredGroupEntry
	}
	m.t, m.gen = t, t.gen&^genPoisonBit
	m.lv = m.lv[:0]
	m.ents = m.ents[:0]
	m.earena = m.earena[:0]
	m.li = 0
	m.leafID, m.leafPage = 0, nil
	m.seedPage, m.seedLeaf = nil, false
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
		full[i].run = runView{}
		full[i].cur = node.Msg{}
		full[i].curAt = -1
		full[i].prev = node.Msg{}
		full[i].prevAt = -1
		full[i].prevOrdAt = -1
		clear(full[i].msgsBuf[:cap(full[i].msgsBuf)])
		full[i].msgsBuf = full[i].msgsBuf[:0]
	}
	m.lv = m.lv[:0]
	clear(m.ents[:cap(m.ents)])
	m.ents = m.ents[:0]
	clear(m.predMsgs[:cap(m.predMsgs)])
	m.predMsgs = m.predMsgs[:0]
	m.leafID, m.leafPage = 0, nil
	m.seedPage, m.seedLeaf = nil, false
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

func (m *mergeCursor) seedRoot(b []byte, isLeaf bool) {
	m.seedPage, m.seedLeaf = b, isLeaf
}

// nodeOf reads, verifies and types a node page through the tree's one
// classification: the page and whether it is the tree's leaf; a page
// of neither node kind fails the cursor as corrupt before any layout
// reads it.
func (m *mergeCursor) nodeOf(id node.UnitID) (b []byte, isLeaf bool, ok bool) {
	if m.seedPage != nil && id == m.t.root {
		b, isLeaf = m.seedPage, m.seedLeaf
		m.seedPage, m.seedLeaf = nil, false
		return b, isLeaf, true
	}
	b, isLeaf, err := m.t.nodePage(id)
	if err != nil {
		m.fail(err)
		return nil, false, false
	}
	return b, isLeaf, true
}

// pushLevel seeds a level from a branch page: the separator count and
// the buffered message view; children route lazily. A read failure
// fails the cursor.
func (m *mergeCursor) pushLevel(id node.UnitID, b []byte) *mLevel {
	if n := len(m.lv); n < cap(m.lv) {
		m.lv = m.lv[:n+1]
	} else {
		m.lv = append(m.lv, mLevel{})
	}
	lv := &m.lv[len(m.lv)-1]
	lv.id = id
	lv.nsep = m.t.branch.SepCount(&m.t.cfg, b)
	lv.ci = -1
	lv.curLow = nil
	lv.curLowSet = false
	lv.nextLow = nil
	lv.mi = 0
	lv.cur = node.Msg{}
	lv.curAt = -1
	lv.prev = node.Msg{}
	lv.prevAt = -1
	lv.prevOrdAt = -1
	if !node.SubtreeBuffered(b) {
		lv.run = runView{t: m.t, id: id, page: b, n: 0}
		return lv
	}
	run, err := m.t.bufferedRunInto(id, b, lv.msgsBuf[:0])
	if err != nil {
		lv.run = runView{}
		m.fail(err)
		return lv
	}
	if run.msgs != nil {
		lv.msgsBuf = run.msgs[:0]
	}
	lv.run = run
	return lv
}

// fullSepLowInto resolves separator i's full key on branch page b into
// dst (always returning a non-nil slice when ok), resolving any key
// extent tail. False on a read failure (cursor failed).
func (m *mergeCursor) fullSepLowInto(id node.UnitID, b []byte, i int, dst *[]byte) ([]byte, bool) {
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
		tail, err := m.t.keyTail(*s.KeyExt)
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
		low, ok := m.fullSepLowInto(lv.id, lv.run.page, ci, &lv.nextLowBuf)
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
				low, ok := m.fullSepLowInto(lv.id, lv.run.page, lv.ci-1, &lv.curLowBuf)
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
	return m.childPtrAt(lv.id, lv.run.page, lv.ci)
}

// routeFor is the child index covering bound (0 when bound is nil).
// The descent compare may tie through an overflow separator's extent;
// a failed tail read parks in tcErr and MUST surface here — trusting
// the conservative equal would silently mis-route the walk.
func (m *mergeCursor) routeFor(lv *mLevel, bound []byte) (int, bool) {
	if bound == nil {
		return 0, true
	}
	idx, _, err := m.t.branch.DescendIdx(&m.t.cfg, lv.run.page, bound, m.t.tcFn)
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

// msgAt returns level lv's message i. A forward kept out of line on
// purpose: it holds the decode, so curMsg — the cache check every
// candidate probe runs — stays under the inliner's budget and inlines
// into the emission loop. Calling the view directly from curMsg
// inlines the decode there instead and pushes curMsg out of line —
// measured, the buffered scan pays for the direct call. The margin
// is one unit of inliner cost: a change to curMsg's body, or to what
// it calls, re-measures.
func (m *mergeCursor) msgAt(lv *mLevel, i int) (node.Msg, bool) {
	msg, err := lv.run.At(i)
	if err != nil {
		m.fail(err)
		return node.Msg{}, false
	}
	return msg, true
}

// curMsg returns the decoded message at lv.mi, cached until mi moves.
func (m *mergeCursor) curMsg(lv *mLevel) (node.Msg, bool) {
	if lv.curAt == lv.mi {
		return lv.cur, true
	}
	return m.curMsgSlow(lv)
}

func (m *mergeCursor) curMsgSlow(lv *mLevel) (node.Msg, bool) {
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
func (m *mergeCursor) prevMsg(lv *mLevel) (node.Msg, bool) {
	if lv.prevAt == lv.mi {
		return lv.prev, true
	}
	return m.prevMsgSlow(lv)
}

func (m *mergeCursor) prevMsgSlow(lv *mLevel) (node.Msg, bool) {
	msg, ok := m.msgAt(lv, lv.mi-1)
	if !ok {
		return node.Msg{}, false
	}
	lv.prev, lv.prevAt = msg, lv.mi
	return msg, true
}

// seekMsgs positions lv.mi at the first message >= bound (all when
// bound is nil).
func (m *mergeCursor) seekMsgs(lv *mLevel, bound []byte) bool {
	if bound == nil {
		lv.mi = 0
		if m.sfxActive() {
			return m.advanceMatchingMsg(lv)
		}
		return true
	}
	lo, hi := 0, lv.run.Len()
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		msg, ok := m.msgAt(lv, mid)
		if !ok {
			return false
		}
		if bytes.Compare(msg.Key, bound) < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	lv.mi = lo
	if m.sfxActive() {
		return m.advanceMatchingMsg(lv)
	}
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
func (m *mergeCursor) groupFor(id node.UnitID, b []byte, bound []byte) (int, bool) {
	if bound == nil {
		return 0, true
	}
	sg, err := m.t.leaf.SeekGroup(&m.t.cfg, b, bound, m.t.tcFn)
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

// landLeaf enters a leaf: the window decodes only the restart group
// covering bound (the whole-leaf decode was the seek's residual cost
// after the branch side went lazy); stepForward extends the window
// group by group as consumption crosses it.
func (m *mergeCursor) landLeaf(b []byte, id node.UnitID, bound []byte) bool {
	m.prevGrpChecked = false
	m.leafID = 0
	m.leafPage = b
	m.nGrps = node.Groups(b)
	g, gok := m.groupFor(id, b, bound)
	if !gok {
		return false
	}
	if m.nGrps == 0 {
		m.ents = m.ents[:0]
		m.earena = m.earena[:0]
		m.li, m.grp = 0, 0
		m.leafID = id
		return true
	}
	if !m.decodeLeafGroup(g) {
		return false
	}
	m.leafID = id
	m.seekLeaf(bound)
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
	derr := m.t.leaf.DecodeGroup(&m.t.cfg, m.leafPage, g, &m.t.kb, m.decodeSink)
	if derr != nil {
		m.fail(m.t.verdict(m.leafID, derr))
		return false
	}
	return !m.decodeFailed
}

// descendFrom pushes the path covering bound (leftmost when nil) from
// page id down to a leaf, seeding message cursors and the leaf index.
func (m *mergeCursor) descendFrom(id node.UnitID, bound []byte) bool {
	for depth := 0; ; depth++ {
		if depth > maxDepth {
			m.fail(errCorruptDepth)
			return false
		}
		b, isLeaf, ok := m.nodeOf(id)
		if !ok {
			return false
		}
		if m.sfxActive() && !m.sfx.matchPage(&m.t.cfg, b) {
			m.leafID, m.leafPage = 0, nil
			m.ents, m.earena = m.ents[:0], m.earena[:0]
			m.li, m.grp, m.nGrps = 0, 0, 0
			return true
		}
		if isLeaf {
			return m.landLeaf(b, id, bound)
		}
		lv := m.pushLevel(id, b)
		if m.err != nil {
			return false
		}
		if !m.seekMsgs(lv, bound) {
			return false
		}
		ci, rok := m.routeFor(lv, bound)
		if !rok || !m.setChild(lv, ci) {
			return false
		}
		if id, rok = m.childPtr(lv); !rok {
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

// advanceFrontier moves the walk into the frontier subtree: pops
// exhausted levels, advances the owning level's child, descends to the
// leftmost leaf of the new subtree. False at the right edge or on
// error.
func (m *mergeCursor) advanceFrontier() bool {
	for len(m.lv) > 0 {
		lv := &m.lv[len(m.lv)-1]
		if lv.ci < lv.nsep {
			if !m.setChild(lv, lv.ci+1) {
				return false
			}
			kid, ok := m.childPtr(lv)
			if !ok {
				return false
			}
			return m.descendFrom(kid, nil)
		}
		if m.sfxActive() && !m.advanceMatchingMsg(lv) {
			return false
		}
		if lv.mi < lv.run.Len() {
			// Messages beyond the last child boundary cannot exist (a
			// page's buffer covers its own range), but a level being
			// popped with unconsumed messages would silently drop them:
			// they belong to children already visited, meaning order
			// went backwards — corruption.
			m.fail(errCorruptMsgOrder)
			return false
		}
		m.lv = m.lv[:len(m.lv)-1]
	}
	return false // right edge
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
		// Candidate: minimum over the leaf entry and each level's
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
		winner := -1 // -1 = leaf; else level index (shallower = newer)
		for i := range m.lv {
			lv := &m.lv[i]
			if sfxOn && !m.advanceMatchingMsg(lv) {
				return false
			}
			if lv.mi >= lv.run.Len() {
				continue
			}
			cm, ok := m.curMsg(lv)
			if !ok {
				return false
			}
			k := cm.Key
			switch {
			case !haveCand || bytes.Compare(k, cand) < 0:
				cand, winner, haveCand = k, i, true
			case bytes.Equal(k, cand) && (winner == -1 || i < winner):
				winner = i
			}
		}
		if !haveCand {
			if hasHi {
				if f := m.frontier(); f != nil && bytes.Compare(f, hi) >= 0 {
					m.valid = false
					return false
				}
			}
			if !m.advanceFrontier() {
				m.valid = false
				return false
			}
			continue
		}
		if f := m.frontier(); f != nil && bytes.Compare(cand, f) >= 0 {
			if hasHi && bytes.Compare(f, hi) >= 0 {
				m.valid = false
				return false
			}
			// Unexplored subtrees may hold smaller keys.
			if !m.advanceFrontier() {
				m.valid = false
				return false
			}
			continue
		}
		if hasHi && bytes.Compare(cand, hi) >= 0 {
			m.valid = false
			return false
		}
		// Shallowest equal level wins; find the winner level's newest
		// (last) equal message and advance every source past the key.
		// cand's bytes are stable through the emission (advancing
		// indices moves no bytes), so no defensive copy.
		key := cand
		var win node.Msg
		haveMsg := false
		for i := range m.lv {
			lv := &m.lv[i]
			for lv.mi < lv.run.Len() {
				cm, ok := m.curMsg(lv)
				if !ok {
					return false
				}
				if !bytes.Equal(cm.Key, key) {
					break
				}
				if i == winner {
					win, haveMsg = cm, true
				}
				lv.mi++
			}
		}
		fromLeaf := false
		var leafEnt wEnt
		var leafKey []byte
		if m.li < len(m.ents) && bytes.Equal(m.entKey(m.li), key) {
			leafEnt = m.ents[m.li]
			leafKey = m.entKey(m.li)
			fromLeaf = true
			m.li++
		}
		switch {
		case haveMsg && win.Op == opDel:
			continue
		case haveMsg:
			m.key = append(m.key[:0], key...)
			m.val, m.ve = win.Val, nil
			m.valid = true
			return true
		case fromLeaf:
			m.key = append(m.key[:0], leafKey...)
			if leafEnt.hasVE {
				m.ve, m.val = &m.veStore, nil
				m.veStore = leafEnt.ve
			} else {
				m.val, m.ve = leafEnt.val, nil
			}
			m.valid = true
			return true
		}
		// winner == -1 and no leaf equal: impossible (cand came from
		// somewhere); loop as belt.
	}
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

// position descends the stack for bound and steps once. The descent
// reuses the cached path prefix whose route for bound is unchanged —
// a level's separator count and merged message view survive across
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
		m.lv = m.lv[:0]
		m.leafID = 0
		return false
	}
	// Route through the cached levels while they match.
	id := m.t.root
	depth := 0
	for depth < len(m.lv) && m.lv[depth].id == id {
		lv := &m.lv[depth]
		if !m.seekMsgs(lv, bound) {
			return false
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
	m.lv = m.lv[:depth]
	if id == m.leafID && m.leafID != 0 {
		// Same leaf: re-seek the group window and the index only.
		g, gok := m.groupFor(m.leafID, m.leafPage, bound)
		if !gok {
			return false
		}
		if g != m.grp && m.nGrps > 0 {
			if !m.decodeLeafGroup(g) {
				return false
			}
		}
		m.seekLeaf(bound)
		return m.guardBound(m.stepForward(), bound)
	}
	// A different page: the descent types it and lands — a leaf at
	// once, a branch after its walk.
	if !m.descendFrom(id, bound) {
		return false
	}
	return m.guardBound(m.stepForward(), bound)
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
	return m.position(nil)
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
	return m.position(probe)
}

func (m *mergeCursor) Next() bool {
	if !m.live() || !m.valid {
		m.valid = false
		return false
	}
	return m.stepForward()
}

// backStep finds the greatest merged entry strictly below bound (or
// the tree maximum when bound is nil): a stateless backward query —
// it walks candidate keys from the top and emits the survivor.
func (m *mergeCursor) backStep(bound []byte) bool {
	m.valid = false
	m.lastFromLeaf = false
	if m.sfxEmpty() || m.boundsEmpty() {
		return m.checkEmptySuffixRoot()
	}
	hasLo := m.boundsActive() && m.bounds.hasLo
	var lo []byte
	if hasLo {
		lo = m.bounds.lo
	}
	// The merge's backward form re-uses the forward machinery: find
	// the greatest LIVE key < bound by scanning the candidate set from
	// a backward descent. Simplest correct form: binary-search by
	// probing — descend for the predecessor among leaf entries and
	// messages, then verify liveness (a delete mask forces another
	// step back).
	for {
		if !m.live() {
			return false
		}
		if hasLo && bound != nil && bytes.Compare(bound, lo) <= 0 {
			m.valid = false
			return false
		}
		k, ok := m.predCandidate(bound)
		if !ok || (hasLo && bytes.Compare(k, lo) < 0) {
			m.valid = false
			return false
		}
		if len(k) == 0 {
			k = emptyKey()
		}
		// Resolve newest-wins for k with one forward position.
		if !m.position(k) {
			// k was masked (deleted) or an error surfaced; if masked,
			// position advanced FORWARD past k — retry below k.
			if m.err != nil {
				return false
			}
			if len(k) == 0 {
				bound = emptyKey()
			} else {
				m.predBound = append(m.predBound[:0], k...)
				bound = m.predBound
			}
			continue
		}
		if bytes.Equal(m.key, k) {
			return true
		}
		// position landed beyond k: k is delete-masked. Step below it.
		if len(k) == 0 {
			bound = emptyKey()
		} else {
			m.predBound = append(m.predBound[:0], k...)
			bound = m.predBound
		}
	}
}

// predCandidate returns the greatest key strictly below bound present
// in ANY source (leaf entry or message, live or masked); ok=false when
// none.
func (m *mergeCursor) predCandidate(bound []byte) ([]byte, bool) {
	if m.t.root == 0 {
		return nil, false
	}
	m.predHaveBest = false
	m.predBest = m.predBest[:0]
	if !m.predRec(m.t.root, 0, bound) {
		return nil, false
	}
	return m.predBest, m.predHaveBest
}

func (m *mergeCursor) predRec(id node.UnitID, depth int, bound []byte) bool {
	if depth > maxDepth {
		m.fail(errCorruptDepth)
		return false
	}
	b, isLeaf, ok := m.nodeOf(id)
	if !ok {
		return false
	}
	if m.sfxActive() && !m.sfx.matchPage(&m.t.cfg, b) {
		return true
	}
	if isLeaf {
		if k, found := m.leafPred(id, b, bound); found {
			if !m.predHaveBest || bytes.Compare(k, m.predBest) > 0 {
				m.predBest = append(m.predBest[:0], k...)
				m.predHaveBest = true
			}
		}
		return m.err == nil
	}
	// Branch: messages below bound, then the child covering the
	// bound's predecessor range (and, if its subtree yields
	// nothing, earlier children). A sidecar-extended buffer scans
	// through its merged view — both runs are key-sorted, so the
	// first key below the bound is the greatest either run holds.
	var run runView
	if depth < len(m.lv) && m.lv[depth].id == id {
		run = m.lv[depth].run
	} else if !node.SubtreeBuffered(b) {
		run = runView{t: m.t, id: id, page: b, n: 0}
	} else {
		var verr error
		run, verr = m.t.bufferedRunInto(id, b, m.predMsgs[:0])
		if verr != nil {
			m.fail(verr)
			return false
		}
		if run.msgs != nil {
			m.predMsgs = run.msgs[:0]
		}
	}
	sfxOn := m.sfxActive()
	hasLo := m.boundsActive() && m.bounds.hasLo
	var boundLo []byte
	if hasLo {
		boundLo = m.bounds.lo
	}
	w := m.t.cfg.SuffixWidth
	hi := run.Len()
	if bound != nil && hi > 0 {
		lo := 0
		for lo < hi {
			mid := int(uint(lo+hi) >> 1)
			msg, err := run.At(mid)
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
	}
	for i := hi - 1; i >= 0; i-- {
		msg, err := run.At(i)
		if err != nil {
			m.fail(err)
			return false
		}
		if sfxOn && !m.sfx.matchKey(w, msg.Key) {
			continue
		}
		k := msg.Key
		if bound == nil || bytes.Compare(k, bound) < 0 {
			if hasLo && bytes.Compare(k, boundLo) < 0 {
				break
			}
			if !m.predHaveBest || bytes.Compare(k, m.predBest) > 0 {
				m.predBest = append(m.predBest[:0], k...)
				m.predHaveBest = true
			}
			break // run is sorted: the first matching message below bound is the greatest
		}
		m.fail(errCorruptSeekOrder)
		return false
	}
	// Walk children right-to-left starting at the one covering
	// bound; once a scanned child's low is at or below the best
	// candidate, no earlier child can improve on it. Children and
	// lows resolve lazily through SepAt — the scan usually touches
	// one or two children, and materializing every separator here
	// was the backward step's dominant cost.
	nsep := m.t.branch.SepCount(&m.t.cfg, b)
	start := nsep
	if bound != nil {
		idx, _, err := m.t.branch.DescendIdx(&m.t.cfg, b, bound, m.t.tcFn)
		if err != nil {
			m.fail(m.t.verdict(id, err))
			return false
		}
		// Early surfacing only — a conservative tie can merely
		// ENLARGE idx (equal keeps a separator eligible), and a
		// larger start adds scanned children whose boundary reads
		// (fullSepLowInto) hit the same corrupt extent loudly. The
		// guard turns that late loud failure into an immediate one.
		if err := m.t.checkTC(); err != nil {
			m.fail(err)
			return false
		}
		// idx+1 may name a child whose low equals bound exactly:
		// its subtree holds nothing below bound, the scan just
		// passes through it.
		start = idx + 1
	}
	for i := start; i >= 0; i-- {
		kid, ok := m.childPtrAt(id, b, i)
		if !ok || !m.predRec(kid, depth+1, bound) {
			return false
		}
		if m.predHaveBest || hasLo {
			if i == 0 {
				break
			}
			low, lok := m.fullSepLowInto(id, b, i-1, &m.predScratch)
			if !lok {
				return false
			}
			if (m.predHaveBest && bytes.Compare(m.predBest, low) >= 0) ||
				(hasLo && bytes.Compare(boundLo, low) >= 0) {
				break
			}
		}
	}
	return true
}

// leafPred returns the greatest leaf entry strictly below bound (the
// leaf maximum when bound is nil), cloned with its extent tail
// resolved. Decodes at most two restart groups: the group covering
// bound, and — when every entry there is at or above bound — the one
// before it, whose last entry is below bound by the restart ordering.
func (m *mergeCursor) leafPred(id node.UnitID, b []byte, bound []byte) ([]byte, bool) {
	nG := node.Groups(b)
	if nG == 0 {
		return nil, false
	}
	g := nG - 1
	if bound != nil {
		var err error
		g, err = m.t.leaf.SeekGroup(&m.t.cfg, b, bound, m.t.tcFn)
		if err != nil {
			m.fail(m.t.verdict(id, err))
			return nil, false
		}
		// Early surfacing only — a conservative tie keeps restarts
		// eligible, so g can only OVERSHOOT, and every overshot
		// group's decode hits the corrupt restart entry loudly in the
		// scan sink (the restart IS the group's first entry). The
		// guard fails fast instead.
		if err := m.t.checkTC(); err != nil {
			m.fail(err)
			return nil, false
		}
		if g < 0 {
			return nil, false // every entry is at or above bound
		}
	}
	sfxOn := m.sfxActive()
	w := m.t.cfg.SuffixWidth
	if sfxOn {
		for j := g; j >= 0; j-- {
			if k, ok := m.scanLeafPredGroup(id, b, j, bound, sfxOn, w); ok || m.err != nil {
				return k, ok
			}
		}
		return nil, false
	}
	if k, ok := m.scanLeafPredGroup(id, b, g, bound, sfxOn, w); ok || m.err != nil {
		return k, ok
	}
	if g == 0 {
		return nil, false
	}
	return m.scanLeafPredGroup(id, b, g-1, bound, sfxOn, w)
}

func (m *mergeCursor) scanLeafPredGroup(id node.UnitID, b []byte, g int, bound []byte, sfxOn bool, w int) ([]byte, bool) {
	m.predLeafHave = false
	m.predLeafFail = false
	m.predLeafSfx = sfxOn
	m.predLeafW = w
	m.predLeafBnd = bound
	m.predLeafBest = m.predLeafBest[:0]
	derr := m.t.leaf.DecodeGroup(&m.t.cfg, b, g, &m.predKB, m.predLeafSink)
	m.predLeafBnd = nil
	if derr != nil {
		m.fail(m.t.verdict(id, derr))
		return nil, false
	}
	return m.predLeafBest, m.predLeafHave && !m.predLeafFail
}

func (m *mergeCursor) onPredGroupEntry(k, v []byte, ke *node.KeyExtentRef, ve *node.ExtentRef) {
	if m.predLeafFail {
		return
	}
	full := k
	if ke != nil {
		tail, err := m.t.keyTail(*ke)
		if err != nil {
			m.fail(err)
			m.predLeafFail = true
			return
		}
		m.predFull = append(append(m.predFull[:0], k...), tail...)
		full = m.predFull
	}
	if m.predLeafSfx && !m.sfx.matchKey(m.predLeafW, full) {
		return
	}
	if m.boundsActive() && m.bounds.hasLo && bytes.Compare(full, m.bounds.lo) < 0 {
		return
	}
	if (m.predLeafBnd == nil || bytes.Compare(full, m.predLeafBnd) < 0) &&
		(!m.predLeafHave || bytes.Compare(full, m.predLeafBest) > 0) {
		m.predLeafBest = append(m.predLeafBest[:0], full...)
		m.predLeafHave = true
	}
}

func (m *mergeCursor) Last() bool {
	if !m.live() {
		return false
	}
	if m.boundsActive() && !m.boundsEmpty() && m.bounds.hasHi {
		return m.SeekLT(m.bounds.hi)
	}
	return m.backStep(nil)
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
	return m.backStep(probe)
}

// landLeafRight enters leaf b at its rightmost end, decoding its last
// restart group when non-empty and positioning li one past its last entry.
func (m *mergeCursor) landLeafRight(b []byte, id node.UnitID) bool {
	m.prevGrpChecked = false
	m.leafID = 0
	m.leafPage = b
	m.nGrps = node.Groups(b)
	if m.nGrps == 0 {
		m.ents = m.ents[:0]
		m.earena = m.earena[:0]
		m.li, m.grp = 0, 0
		m.leafID = id
		return true
	}
	m.leafID = id
	if !m.decodeLeafGroup(m.nGrps - 1) {
		m.leafID = 0
		return false
	}
	m.li = len(m.ents)
	return true
}

// descendRightFrom pushes the rightmost path from page id down to a
// leaf, seeding message cursors at run end and the leaf index past its
// last entry. Under active suffix bounds, pages disjoint from the
// filter stop descent with an empty leaf window (mirroring descendFrom)
// so ancestor buffered messages in the skipped child's range still
// merge before retreating further.
func (m *mergeCursor) descendRightFrom(id node.UnitID) bool {
	for depth := 0; ; depth++ {
		if depth > maxDepth || len(m.lv) > maxDepth {
			m.fail(errCorruptDepth)
			return false
		}
		b, isLeaf, ok := m.nodeOf(id)
		if !ok {
			return false
		}
		if m.sfxActive() && !m.sfx.matchPage(&m.t.cfg, b) {
			m.leafID, m.leafPage = 0, nil
			m.ents, m.earena = m.ents[:0], m.earena[:0]
			m.li, m.grp, m.nGrps = 0, 0, 0
			return true
		}
		if isLeaf {
			return m.landLeafRight(b, id)
		}
		lv := m.pushLevel(id, b)
		if m.err != nil {
			return false
		}
		lv.mi = lv.run.Len()
		if !m.setChild(lv, lv.nsep) {
			return false
		}
		var rok bool
		if id, rok = m.childPtr(lv); !rok {
			return false
		}
	}
}

// retreatFrontier moves the walk into the preceding left sibling
// subtree: pops levels exhausted at child 0, decrements the owning
// level's child, and descends to the rightmost leaf of that subtree.
// False at the tree's left edge or on error.
func (m *mergeCursor) retreatFrontier() bool {
	m.prevGrpChecked = false
	for len(m.lv) > 0 {
		lv := &m.lv[len(m.lv)-1]
		if lv.ci > 0 {
			if !m.setChild(lv, lv.ci-1) {
				return false
			}
			kid, ok := m.childPtr(lv)
			if !ok {
				return false
			}
			return m.descendRightFrom(kid)
		}
		if lv.mi > 0 {
			// Loop 1 already stepped lv.mi past >= bound (and past
			// non-matching messages when sfxActive). Remaining messages
			// at lv.ci == 0 lie below the branch's own lower boundary
			// in its parent — corruption.
			m.fail(errCorruptMsgOrder)
			return false
		}
		m.lv = m.lv[:len(m.lv)-1]
	}
	return false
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

// stepPrevInLeaf steps backward strictly below origBound across groups,
// sibling subtrees (retreatFrontier), and suffix-pruned subtrees,
// keeping lv.mi and m.li positioned just past the emitted key so
// subsequent Prev() and Next() calls remain incremental.
func (m *mergeCursor) stepPrevInLeaf(origBound []byte) bool {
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
	wasLeafAtEntry := wasLeaf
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
		skipMsgBound := wasLeafAtEntry && boundIsOrig
		for i := range m.lv {
			lv := &m.lv[i]
			for lv.mi > 0 {
				pm, ok := m.prevMsg(lv)
				if !ok {
					return false
				}
				if !skipMsgBound && bound != nil && bytes.Compare(pm.Key, bound) >= 0 {
					lv.mi--
					continue
				}
				if lv.mi > 1 && lv.prevOrdAt != lv.mi {
					prev2, ok2 := m.msgAt(lv, lv.mi-2)
					if !ok2 {
						return false
					}
					if bytes.Compare(prev2.Key, pm.Key) > 0 {
						m.fail(errCorruptSeekOrder)
						return false
					}
					lv.prevOrdAt = lv.mi
				}
				if sfxOn && !m.sfx.matchKey(w, pm.Key) {
					lv.mi--
					continue
				}
				switch {
				case !haveCand || bytes.Compare(pm.Key, cand) > 0:
					cand, winner, haveCand = pm.Key, i, true
				case bytes.Equal(pm.Key, cand) && (winner == -1 || i < winner):
					winner = i
				}
				break
			}
		}
		if !haveCand || (winner != -1 && lowF != nil && bytes.Compare(cand, lowF) < 0) {
			if !haveCand && lowF == nil {
				return false
			}
			if hasLo && lowF != nil && bytes.Compare(lowF, lo) <= 0 {
				return false
			}
			wasLeafAtEntry = false
			if !m.retreatFrontier() {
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
			for i := range m.lv {
				lv := &m.lv[i]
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
			for i := range m.lv {
				m.lv[i].mi = m.lv[i].prevEq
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
			wasLeafAtEntry = false
			crossedGrp = false
			continue
		}
		if haveMsg {
			m.key = append(m.key[:0], cand...)
			m.val, m.ve = win.Val, nil
			m.valid = true
			return true
		}
		leafEnt := m.ents[m.li-1]
		m.key = append(m.key[:0], cand...)
		if leafEnt.hasVE {
			m.ve, m.val = &m.veStore, nil
			m.veStore = leafEnt.ve
		} else {
			m.val, m.ve = leafEnt.val, nil
		}
		m.valid = true
		m.lastFromLeaf = true
		return true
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
		return m.backStep(emptyKey())
	}
	m.logBuf = append(m.logBuf[:0], m.key...)
	if m.leafID != 0 || len(m.lv) > 0 {
		return m.stepPrevInLeaf(m.logBuf)
	}
	return m.backStep(m.logBuf)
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
