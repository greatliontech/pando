package tree

import (
	"bytes"
	"fmt"
	"sort"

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
// Forward movement is incremental over a live descent stack; seeks
// reuse the stack's matching prefix and the leaf's group window.
// Backward movement stays a per-step query (predecessor candidate +
// forward resolution), but its walks are lazy too — group-bounded
// leaf scans, on-demand separator access — so a reverse step costs a
// few descents, not a path materialization.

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
	nextLow []byte
	mi      int     // next unconsumed message (forward order)
	run     runView // the buffered run over the level's page — the page's one holder
	// cur caches the decoded message at mi: the candidate fold probes
	// every level once per emission, and re-decoding the header each
	// probe was the scan's largest per-entry cost after the escapes.
	cur   node.Msg
	curAt int // mi value cur decodes; -1 = invalid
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
	grp      int // decoded restart group of leafPage
	nGrps    int

	key     []byte // current key, owned
	val     []byte // borrowed value (nil when ve != nil)
	ve      *node.ExtentRef
	veStore node.ExtentRef
	valid   bool
	err     error
}

func (m *mergeCursor) fail(err error) {
	m.valid = false
	if m.err == nil {
		m.err = err
	}
}

func (m *mergeCursor) live() bool {
	if m.err != nil {
		return false
	}
	if m.gen != m.t.gen {
		m.fail(ErrCursorInvalidated)
		return false
	}
	return true
}

// Valid, Err, Key, Value mirror the plain cursor's contract.
func (m *mergeCursor) Valid() bool { return m.valid && m.gen == m.t.gen }
func (m *mergeCursor) Err() error  { return m.err }

func (m *mergeCursor) Key() []byte {
	if !m.Valid() {
		return nil
	}
	return m.key
}

func (m *mergeCursor) Value() ([]byte, error) {
	if !m.Valid() {
		return nil, m.err
	}
	if m.ve != nil {
		return m.t.extent(m.ve.Page, m.ve.Len)
	}
	return m.val, nil
}

// pageOf reads and verifies a node page.
func (m *mergeCursor) pageOf(id node.UnitID) ([]byte, bool) {
	b, err := m.t.page(id)
	if err != nil {
		m.fail(err)
		return nil, false
	}
	return b, true
}

// pushLevel seeds a level from a branch page: the separator count and
// the buffered message view; children route lazily. A read failure
// fails the cursor.
func (m *mergeCursor) pushLevel(id node.UnitID, b []byte) *mLevel {
	m.lv = append(m.lv, mLevel{id: id, ci: -1, curAt: -1})
	lv := &m.lv[len(m.lv)-1]
	lv.nsep = m.t.branch.SepCount(&m.t.cfg, b)
	run, err := m.t.bufferedRun(b)
	if err != nil {
		m.fail(err)
		return lv
	}
	lv.run = run
	return lv
}

// fullSepLow returns separator i's full key on branch page b, cloned,
// the extent tail resolved. False on a read failure (cursor failed).
func (m *mergeCursor) fullSepLow(b []byte, i int) ([]byte, bool) {
	s := m.t.branch.SepAt(&m.t.cfg, b, i, &m.t.kb)
	low := bytes.Clone(s.Key)
	if s.KeyExt != nil {
		tail, err := m.t.keyTail(*s.KeyExt)
		if err != nil {
			m.fail(err)
			return nil, false
		}
		low = append(low, tail...)
	}
	return low, true
}

// childPtrAt is child ci's page id on branch page b.
func (m *mergeCursor) childPtrAt(b []byte, ci int) node.UnitID {
	if ci == 0 {
		return m.t.branch.Ptr0(&m.t.cfg, b)
	}
	return m.t.branch.SepAt(&m.t.cfg, b, ci-1, &m.t.kb).Ptr
}

// setChild routes a level at child ci, maintaining nextLow (the
// frontier boundary). A repeat route to the current child is free.
func (m *mergeCursor) setChild(lv *mLevel, ci int) bool {
	if ci == lv.ci {
		return true
	}
	lv.ci = ci
	lv.nextLow = nil
	if ci < lv.nsep {
		low, ok := m.fullSepLow(lv.run.page, ci)
		if !ok {
			return false
		}
		lv.nextLow = low
	}
	return true
}

// childPtr is the routed child's page id.
func (m *mergeCursor) childPtr(lv *mLevel) node.UnitID {
	return m.childPtrAt(lv.run.page, lv.ci)
}

// routeFor is the child index covering bound (0 when bound is nil).
// The descent compare may tie through an overflow separator's extent;
// a failed tail read parks in tcErr and MUST surface here — trusting
// the conservative equal would silently mis-route the walk.
func (m *mergeCursor) routeFor(lv *mLevel, bound []byte) (int, bool) {
	if bound == nil {
		return 0, true
	}
	idx, _ := m.t.branch.DescendIdx(&m.t.cfg, lv.run.page, bound, m.t.tc)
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
func (m *mergeCursor) msgAt(lv *mLevel, i int) node.Msg { return lv.run.At(i) }

// curMsg returns the decoded message at lv.mi, cached until mi moves.
func (m *mergeCursor) curMsg(lv *mLevel) node.Msg {
	if lv.curAt != lv.mi {
		lv.cur = m.msgAt(lv, lv.mi)
		lv.curAt = lv.mi
	}
	return lv.cur
}

// seekMsgs positions lv.mi at the first message >= bound (all when
// bound is nil).
func (m *mergeCursor) seekMsgs(lv *mLevel, bound []byte) {
	if bound == nil {
		lv.mi = 0
		return
	}
	lv.mi = sort.Search(lv.run.Len(), func(i int) bool {
		return bytes.Compare(m.msgAt(lv, i).Key, bound) >= 0
	})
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
func (m *mergeCursor) groupFor(b []byte, bound []byte) (int, bool) {
	if bound == nil {
		return 0, true
	}
	sg := m.t.leaf.SeekGroup(&m.t.cfg, b, bound, m.t.tc)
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
	m.leafID = 0
	m.leafPage = b
	m.nGrps = node.Groups(b)
	g, gok := m.groupFor(b, bound)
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

// decodeLeafGroup decodes restart group g of the current leaf into
// the window; keys materialize into the arena (extent tails
// resolved), values borrowed or referenced. decodeGrpN (cursor.go) is
// this body's twin — kept separate for the seek floor, pinned
// against drift by TestLeafDecodePathsAgree.
func (m *mergeCursor) decodeLeafGroup(g int) bool {
	m.ents = m.ents[:0]
	m.earena = m.earena[:0]
	m.li = 0
	m.grp = g
	failed := false
	m.t.leaf.DecodeGroup(&m.t.cfg, m.leafPage, g, &m.t.kb, func(k, v []byte, ke *node.KeyExtentRef, ve *node.ExtentRef) {
		if failed {
			return
		}
		e := wEnt{ko: len(m.earena), kl: len(k)}
		m.earena = append(m.earena, k...)
		if ke != nil {
			tail, err := m.t.keyTail(*ke)
			if err != nil {
				m.fail(err)
				failed = true
				return
			}
			m.earena = append(m.earena, tail...)
			e.kl += len(tail)
		}
		if ve != nil {
			e.ve, e.hasVE = *ve, true
		} else {
			e.val = v
		}
		m.ents = append(m.ents, e)
	})
	return !failed
}

// descendFrom pushes the path covering bound (leftmost when nil) from
// page id down to a leaf, seeding message cursors and the leaf index.
func (m *mergeCursor) descendFrom(id node.UnitID, bound []byte) bool {
	for depth := 0; ; depth++ {
		if depth > maxDepth {
			m.fail(errCorruptDepth)
			return false
		}
		b, ok := m.pageOf(id)
		if !ok {
			return false
		}
		switch node.TypeOf(b) {
		case m.t.leaf.Type():
			return m.landLeaf(b, id, bound)
		case m.t.branch.Type():
			lv := m.pushLevel(id, b)
			if m.err != nil {
				return false
			}
			m.seekMsgs(lv, bound)
			ci, rok := m.routeFor(lv, bound)
			if !rok || !m.setChild(lv, ci) {
				return false
			}
			id = m.childPtr(lv)
		default:
			m.fail(errForeign(id, node.TypeOf(b)))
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
			return m.descendFrom(m.childPtr(lv), nil)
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
	for {
		if !m.live() {
			return false
		}
		// Candidate: minimum over the leaf entry and each level's
		// current message; the leaf window extends group by group as
		// consumption crosses it.
		for m.li >= len(m.ents) && m.grp+1 < m.nGrps {
			if !m.decodeLeafGroup(m.grp + 1) {
				return false
			}
		}
		var cand []byte
		if m.li < len(m.ents) {
			cand = m.entKey(m.li)
		}
		winner := -1 // -1 = leaf; else level index (shallower = newer)
		for i := range m.lv {
			lv := &m.lv[i]
			if lv.mi >= lv.run.Len() {
				continue
			}
			k := m.curMsg(lv).Key
			switch {
			case cand == nil || bytes.Compare(k, cand) < 0:
				cand, winner = k, i
			case bytes.Equal(k, cand) && (winner == -1 || i < winner):
				winner = i
			}
		}
		if cand == nil {
			if !m.advanceFrontier() {
				m.valid = false
				return false
			}
			continue
		}
		if f := m.frontier(); f != nil && bytes.Compare(cand, f) >= 0 {
			// Unexplored subtrees may hold smaller keys.
			if !m.advanceFrontier() {
				m.valid = false
				return false
			}
			continue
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
			for lv.mi < lv.run.Len() && bytes.Equal(m.curMsg(lv).Key, key) {
				if i == winner {
					win = m.curMsg(lv)
					haveMsg = true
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
		case haveMsg && win.Op == opPut:
			m.key = append(m.key[:0], key...)
			m.val, m.ve = win.Val, nil
			m.valid = true
			return true
		case haveMsg:
			m.fail(errUnknownOp(win.Op))
			return false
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
	m.li = 0
	if bound != nil {
		m.li = sort.Search(len(m.ents), func(i int) bool {
			return bytes.Compare(m.entKey(i), bound) >= 0
		})
	}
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
		m.seekMsgs(lv, bound)
		ci, rok := m.routeFor(lv, bound)
		if !rok || !m.setChild(lv, ci) {
			return false
		}
		id = m.childPtr(lv)
		depth++
	}
	m.lv = m.lv[:depth]
	if id == m.leafID && m.leafID != 0 {
		// Same leaf: re-seek the group window and the index only.
		g, gok := m.groupFor(m.leafPage, bound)
		if !gok {
			return false
		}
		if g != m.grp && m.nGrps > 0 {
			if !m.decodeLeafGroup(g) {
				return false
			}
		}
		m.seekLeaf(bound)
		return m.stepForward()
	}
	b, ok := m.pageOf(id)
	if !ok {
		return false
	}
	if node.TypeOf(b) == m.t.leaf.Type() {
		if !m.landLeaf(b, id, bound) {
			return false
		}
		return m.stepForward()
	}
	if !m.descendFrom(id, bound) {
		return false
	}
	return m.stepForward()
}

func (m *mergeCursor) First() bool {
	if !m.live() {
		return false
	}
	return m.position(nil)
}

func (m *mergeCursor) SeekGE(probe []byte) bool {
	if !m.live() {
		return false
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
		k, ok := m.predCandidate(bound)
		if !ok {
			m.valid = false
			return false
		}
		// Resolve newest-wins for k with one forward position.
		if !m.position(k) {
			// k was masked (deleted) or an error surfaced; if masked,
			// position advanced FORWARD past k — retry below k.
			if m.err != nil {
				return false
			}
			bound = k
			continue
		}
		if bytes.Equal(m.key, k) {
			return true
		}
		// position landed beyond k: k is delete-masked. Step below it.
		bound = k
	}
}

// predCandidate returns the greatest key strictly below bound present
// in ANY source (leaf entry or message, live or masked); ok=false when
// none.
func (m *mergeCursor) predCandidate(bound []byte) ([]byte, bool) {
	var best []byte
	var rec func(id node.UnitID, depth int) bool
	rec = func(id node.UnitID, depth int) bool {
		if depth > maxDepth {
			m.fail(errCorruptDepth)
			return false
		}
		b, ok := m.pageOf(id)
		if !ok {
			return false
		}
		if node.TypeOf(b) == m.t.leaf.Type() {
			if k, found := m.leafPred(b, bound); found {
				if best == nil || bytes.Compare(k, best) > 0 {
					best = k
				}
			}
			return m.err == nil
		}
		// Branch: messages below bound, then the child covering the
		// bound's predecessor range (and, if its subtree yields
		// nothing, earlier children). A sidecar-extended buffer scans
		// through its merged view — both runs are key-sorted, so the
		// first key below the bound is the greatest either run holds.
		run, verr := m.t.bufferedRun(b)
		if verr != nil {
			m.fail(verr)
			return false
		}
		for i := run.Len() - 1; i >= 0; i-- {
			k := run.At(i).Key
			if bound == nil || bytes.Compare(k, bound) < 0 {
				if best == nil || bytes.Compare(k, best) > 0 {
					best = bytes.Clone(k)
				}
				break // run is sorted: the first below bound is the greatest
			}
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
			idx, _ := m.t.branch.DescendIdx(&m.t.cfg, b, bound, m.t.tc)
			// Early surfacing only — a conservative tie can merely
			// ENLARGE idx (equal keeps a separator eligible), and a
			// larger start adds scanned children whose boundary reads
			// (fullSepLow) hit the same corrupt extent loudly. The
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
			if !rec(m.childPtrAt(b, i), depth+1) {
				return false
			}
			if best != nil {
				if i == 0 {
					break
				}
				low, lok := m.fullSepLow(b, i-1)
				if !lok {
					return false
				}
				if bytes.Compare(best, low) >= 0 {
					break
				}
			}
		}
		return true
	}
	if m.t.root == 0 {
		return nil, false
	}
	if !rec(m.t.root, 0) {
		return nil, false
	}
	return best, best != nil
}

// leafPred returns the greatest leaf entry strictly below bound (the
// leaf maximum when bound is nil), cloned with its extent tail
// resolved. Decodes at most two restart groups: the group covering
// bound, and — when every entry there is at or above bound — the one
// before it, whose last entry is below bound by the restart ordering.
func (m *mergeCursor) leafPred(b []byte, bound []byte) ([]byte, bool) {
	nG := node.Groups(b)
	if nG == 0 {
		return nil, false
	}
	g := nG - 1
	if bound != nil {
		g = m.t.leaf.SeekGroup(&m.t.cfg, b, bound, m.t.tc)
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
	scan := func(g int) ([]byte, bool) {
		var kb []byte
		var best []byte
		failed := false
		m.t.leaf.DecodeGroup(&m.t.cfg, b, g, &kb, func(k, v []byte, ke *node.KeyExtentRef, ve *node.ExtentRef) {
			if failed {
				return
			}
			full := k
			if ke != nil {
				tail, err := m.t.keyTail(*ke)
				if err != nil {
					m.fail(err)
					failed = true
					return
				}
				full = append(bytes.Clone(k), tail...)
			}
			if (bound == nil || bytes.Compare(full, bound) < 0) && (best == nil || bytes.Compare(full, best) > 0) {
				best = bytes.Clone(full)
			}
		})
		return best, best != nil && !failed
	}
	if k, ok := scan(g); ok || m.err != nil {
		return k, ok
	}
	if g == 0 {
		return nil, false
	}
	return scan(g - 1)
}

func (m *mergeCursor) Last() bool {
	if !m.live() {
		return false
	}
	return m.backStep(nil)
}

func (m *mergeCursor) SeekLT(probe []byte) bool {
	if !m.live() {
		return false
	}
	return m.backStep(probe)
}

func (m *mergeCursor) Prev() bool {
	if !m.live() || !m.valid {
		m.valid = false
		return false
	}
	return m.backStep(bytes.Clone(m.key))
}

// NextLogical advances past the remaining versions of the current
// logical key: the naive loop over Next — the header-walk skip is a
// leaf-stream optimization the merge form does not yet carry.
func (m *mergeCursor) NextLogical() bool {
	if !m.live() || !m.valid {
		m.valid = false
		return false
	}
	w := m.t.cfg.SuffixWidth
	if w == 0 || len(m.key) < w {
		return m.Next()
	}
	logical := bytes.Clone(m.key[:len(m.key)-w])
	for m.Next() {
		if len(m.key) < w || !bytes.Equal(m.key[:len(m.key)-w], logical) {
			return true
		}
	}
	return false
}

// Shared error forms for the merge cursor.
var errCorruptMsgOrder = fmt.Errorf("%w: buffered messages beyond their page's child ranges", ErrCorrupt)
var errCorruptDepth = fmt.Errorf("%w: merge descent exceeded depth %d", ErrCorrupt, maxDepth)

func errForeign(id node.UnitID, ty byte) error {
	return fmt.Errorf("%w: page %d type %#x on a merge descent", ErrCorrupt, id, ty)
}

func errUnknownOp(op byte) error {
	return fmt.Errorf("%w: buffered message carries unknown op %#x", ErrCorrupt, op)
}
