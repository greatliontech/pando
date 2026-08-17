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
// Forward movement is incremental over a live descent stack. Backward
// movement and seeks re-descend per call: the predecessor shapes that
// need tight reverse scans live on unbuffered trees (the plain cursor
// is untouched), and the close-out bench slot prices this form.

// mEnt is one decoded leaf entry: the key as a span into the cursor's
// arena (one buffer per leaf landing — per-entry clones cost the
// merge scan 3x on the box), value borrowed from the page (or an
// extent reference).
type mEnt struct {
	ko, kl int
	val    []byte
	ves    node.ExtentRef
	hasVE  bool
}

// mLevel is one branch on the merge cursor's descent.
type mLevel struct {
	id   node.PageID
	page []byte
	kids []node.PageID
	lows [][]byte // lows[i]: low boundary of kids[i]; lows[0] is nil (page-low)
	ci   int      // current child
	mi   int      // next unconsumed message (forward order)
	mcnt int
	// msgs is the materialized merged view of a sidecar-extended
	// buffer (borrowed from the two pages); nil = read the in-page run
	// directly, zero-copy.
	msgs []node.Msg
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
	ents   []mEnt
	earena []byte // key arena for ents, reset per leaf landing
	li     int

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
func (m *mergeCursor) pageOf(id node.PageID) ([]byte, bool) {
	b, err := m.t.page(id)
	if err != nil {
		m.fail(err)
		return nil, false
	}
	return b, true
}

// pushLevel decodes a branch page into a level: children and their low
// boundaries — full separator keys, copied. An overflow separator's
// resident bytes are NOT enough here: the lows are compared against
// full keys with plain byte order everywhere the walk uses them
// (frontier bounds, child search, predecessor candidates), and resident
// prefixes tie among themselves — a chain of keys sharing a resident-
// length prefix would collapse every boundary to one value and the
// walk would skip subtrees. The tail is read from the extent once per
// level push. A read failure fails the cursor.
func (m *mergeCursor) pushLevel(id node.PageID, b []byte) *mLevel {
	m.lv = append(m.lv, mLevel{id: id, page: b, curAt: -1})
	lv := &m.lv[len(m.lv)-1]
	lv.kids, lv.lows = m.branchChildren(b, lv.kids, lv.lows)
	msgs, cnt, err := m.t.bufferedRun(b)
	if err != nil {
		m.fail(err)
		return lv
	}
	lv.msgs, lv.mcnt = msgs, cnt
	return lv
}

// branchChildren appends a branch page's children and their full low
// keys (nil for the below-first child) to kids/lows. Overflow
// separators are materialized through their extent; a read failure
// fails the cursor and the returned lows are not to be trusted.
func (m *mergeCursor) branchChildren(b []byte, kids []node.PageID, lows [][]byte) ([]node.PageID, [][]byte) {
	kids = append(kids, m.t.branch.Ptr0(&m.t.cfg, b))
	lows = append(lows, nil)
	var kb []byte
	var extErr error
	m.t.branch.DecodeAll(&m.t.cfg, b, &kb, func(s node.Sep) {
		kids = append(kids, s.Ptr)
		low := bytes.Clone(s.Key)
		if s.KeyExt != nil && extErr == nil {
			tail, err := m.t.keyTail(*s.KeyExt)
			if err != nil {
				extErr = err
			} else {
				low = append(low, tail...)
			}
		}
		lows = append(lows, low)
	})
	if extErr != nil {
		m.fail(extErr)
	}
	return kids, lows
}

// msgAt returns level lv's message i.
func (m *mergeCursor) msgAt(lv *mLevel, i int) node.Msg {
	if lv.msgs != nil {
		return lv.msgs[i]
	}
	return m.t.bb.BufferAt(&m.t.cfg, lv.page, i)
}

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
	lv.mi = sort.Search(lv.mcnt, func(i int) bool {
		return bytes.Compare(m.msgAt(lv, i).Key, bound) >= 0
	})
}

// entKey returns decoded entry i's key span.
func (m *mergeCursor) entKey(i int) []byte {
	e := &m.ents[i]
	return m.earena[e.ko : e.ko+e.kl]
}

// decodeLeaf decodes the whole leaf into ents; keys materialize into
// the arena (extent tails resolved), values borrowed or referenced.
func (m *mergeCursor) decodeLeaf(b []byte) bool {
	m.ents = m.ents[:0]
	m.earena = m.earena[:0]
	failed := false
	m.t.leaf.DecodeAll(&m.t.cfg, b, &m.t.kb, func(k, v []byte, ke *node.KeyExtentRef, ve *node.ExtentRef) {
		if failed {
			return
		}
		e := mEnt{ko: len(m.earena), kl: len(k)}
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
			// Value semantics on purpose: taking a pointer into the
			// stack-local entry forces every mEnt to escape — one heap
			// allocation per decoded entry, measured at a third of the
			// merge scan's allocations.
			e.ves, e.hasVE = *ve, true
		} else {
			e.val = v
		}
		m.ents = append(m.ents, e)
	})
	return !failed
}

// descendFrom pushes the path covering bound (leftmost when nil) from
// page id down to a leaf, seeding message cursors and the leaf index.
func (m *mergeCursor) descendFrom(id node.PageID, bound []byte) bool {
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
			if !m.decodeLeaf(b) {
				return false
			}
			m.li = 0
			if bound != nil {
				m.li = sort.Search(len(m.ents), func(i int) bool {
					return bytes.Compare(m.entKey(i), bound) >= 0
				})
			}
			return true
		case m.t.branch.Type():
			lv := m.pushLevel(id, b)
			if m.err != nil {
				return false
			}
			m.seekMsgs(lv, bound)
			lv.ci = 0
			if bound != nil {
				lv.ci = sort.Search(len(lv.lows)-1, func(i int) bool {
					return bytes.Compare(lv.lows[i+1], bound) > 0
				})
			}
			id = lv.kids[lv.ci]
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
		lv := &m.lv[i]
		if lv.ci+1 < len(lv.kids) {
			return lv.lows[lv.ci+1]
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
		if lv.ci+1 < len(lv.kids) {
			lv.ci++
			return m.descendFrom(lv.kids[lv.ci], nil)
		}
		if lv.mi < lv.mcnt {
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
		// current message.
		var cand []byte
		if m.li < len(m.ents) {
			cand = m.entKey(m.li)
		}
		winner := -1 // -1 = leaf; else level index (shallower = newer)
		for i := range m.lv {
			lv := &m.lv[i]
			if lv.mi >= lv.mcnt {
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
			for lv.mi < lv.mcnt && bytes.Equal(m.curMsg(lv).Key, key) {
				if i == winner {
					win = m.curMsg(lv)
					haveMsg = true
				}
				lv.mi++
			}
		}
		fromLeaf := false
		var leafEnt mEnt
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
				m.veStore = leafEnt.ves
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

// position re-descends the whole stack for bound and steps once.
func (m *mergeCursor) position(bound []byte) bool {
	m.lv = m.lv[:0]
	m.ents = m.ents[:0]
	m.li = 0
	m.valid = false
	if m.t.root == 0 {
		return false
	}
	b, ok := m.pageOf(m.t.root)
	if !ok {
		return false
	}
	if node.TypeOf(b) == m.t.leaf.Type() {
		if !m.decodeLeaf(b) {
			return false
		}
		m.li = 0
		if bound != nil {
			m.li = sort.Search(len(m.ents), func(i int) bool {
				return bytes.Compare(m.entKey(i), bound) >= 0
			})
		}
		return m.stepForward()
	}
	if !m.descendFrom(m.t.root, bound) {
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
	var rec func(id node.PageID, depth int) bool
	rec = func(id node.PageID, depth int) bool {
		if depth > maxDepth {
			m.fail(errCorruptDepth)
			return false
		}
		b, ok := m.pageOf(id)
		if !ok {
			return false
		}
		if node.TypeOf(b) == m.t.leaf.Type() {
			var kb []byte
			m.t.leaf.DecodeAll(&m.t.cfg, b, &kb, func(k, v []byte, ke *node.KeyExtentRef, ve *node.ExtentRef) {
				full := k
				if ke != nil {
					tail, err := m.t.keyTail(*ke)
					if err != nil {
						m.fail(err)
						return
					}
					full = append(bytes.Clone(k), tail...)
				}
				if (bound == nil || bytes.Compare(full, bound) < 0) && (best == nil || bytes.Compare(full, best) > 0) {
					best = bytes.Clone(full)
				}
			})
			return m.err == nil
		}
		// Branch: messages below bound, then the child covering the
		// bound's predecessor range (and, if its subtree yields
		// nothing, earlier children). A sidecar-extended buffer scans
		// through its merged view — both runs are key-sorted, so the
		// first key below the bound is the greatest either run holds.
		view, mcnt, verr := m.t.bufferedRun(b)
		if verr != nil {
			m.fail(verr)
			return false
		}
		msgKey := func(i int) []byte {
			if view != nil {
				return view[i].Key
			}
			return m.t.bb.BufferAt(&m.t.cfg, b, i).Key
		}
		for i := mcnt - 1; i >= 0; i-- {
			k := msgKey(i)
			if bound == nil || bytes.Compare(k, bound) < 0 {
				if best == nil || bytes.Compare(k, best) > 0 {
					best = bytes.Clone(k)
				}
				break // run is sorted: the first below bound is the greatest
			}
		}
		kids, lows := m.branchChildren(b, nil, nil)
		if m.err != nil {
			return false
		}
		// Walk children right-to-left starting at the one covering
		// bound; once a scanned child's low is at or below the best
		// candidate, no earlier child can improve on it.
		start := len(kids) - 1
		if bound != nil {
			start = sort.Search(len(lows)-1, func(i int) bool {
				return bytes.Compare(lows[i+1], bound) >= 0
			})
		}
		for i := start; i >= 0; i-- {
			if !rec(kids[i], depth+1) {
				return false
			}
			if best != nil && (lows[i] == nil || bytes.Compare(best, lows[i]) >= 0) {
				break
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

func errForeign(id node.PageID, ty byte) error {
	return fmt.Errorf("%w: page %d type %#x on a merge descent", ErrCorrupt, id, ty)
}

func errUnknownOp(op byte) error {
	return fmt.Errorf("%w: buffered message carries unknown op %#x", ErrCorrupt, op)
}
