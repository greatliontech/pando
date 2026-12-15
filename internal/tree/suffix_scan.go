package tree

import (
	"bytes"
	"encoding/binary"
	"fmt"

	"github.com/greatliontech/pando/internal/node"
)

type suffixFilter struct {
	active     bool
	empty      bool
	hasMin     bool
	hasMax     bool
	tailActive bool
	minBuf     []byte
	maxBuf     []byte
	qMinU64    uint64
	qMaxU64    uint64
}

func (f *suffixFilter) clear() {
	f.active = false
	f.empty = false
	f.hasMin = false
	f.hasMax = false
	f.tailActive = false
	f.qMinU64 = 0
	f.qMaxU64 = 0
	f.minBuf = f.minBuf[:0]
	f.maxBuf = f.maxBuf[:0]
}

func (f *suffixFilter) scrubPlaintext() {
	clear(f.minBuf[:cap(f.minBuf)])
	f.minBuf = f.minBuf[:0]
	clear(f.maxBuf[:cap(f.maxBuf)])
	f.maxBuf = f.maxBuf[:0]
	f.qMinU64 = 0
	f.qMaxU64 = 0
}

func (f *suffixFilter) set(w int, lo, hi []byte) error {
	if lo == nil && hi == nil {
		f.clear()
		return nil
	}
	if w == 0 {
		return Error("pando: SetSuffixBounds requires SuffixWidth > 0")
	}
	if lo != nil && len(lo) != w {
		return fmt.Errorf("pando: suffix min length %d != SuffixWidth %d", len(lo), w)
	}
	if hi != nil && len(hi) != w {
		return fmt.Errorf("pando: suffix max length %d != SuffixWidth %d", len(hi), w)
	}
	f.active = true
	f.hasMin = lo != nil
	f.qMinU64 = 0
	minTail := false
	if lo != nil {
		f.minBuf = append(f.minBuf[:0], lo...)
		var qMin8 [8]byte
		copy(qMin8[:], lo)
		f.qMinU64 = binary.BigEndian.Uint64(qMin8[:])
		if w > 8 {
			for _, b := range lo[8:] {
				if b != 0 {
					minTail = true
					break
				}
			}
		}
	}
	f.hasMax = hi != nil
	f.qMaxU64 = ^uint64(0)
	maxTail := false
	if hi != nil {
		f.maxBuf = append(f.maxBuf[:0], hi...)
		qMax8 := [8]byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}
		copy(qMax8[:], hi)
		f.qMaxU64 = binary.BigEndian.Uint64(qMax8[:])
		if w > 8 {
			for _, b := range hi[8:] {
				if b != 0xff {
					maxTail = true
					break
				}
			}
		}
	}
	f.tailActive = minTail || maxTail
	f.empty = lo != nil && hi != nil && bytes.Compare(lo, hi) > 0
	return nil
}

// matchPage reports whether page's 8-byte [Min, Max] suffix-bound
// header overlaps [qMinU64, qMaxU64]. Pages with the empty interval
// (0xFF..FF, 0x00..00) hold zero suffixed entries and never match.
func (f *suffixFilter) matchPage(cfg *node.Config, page []byte) bool {
	pmn, pmx := node.SuffixBoundsU64(cfg, page)
	return pmn <= pmx && pmn <= f.qMaxU64 && f.qMinU64 <= pmx
}

// matchKey reports whether full key has length >= w and its trailing
// w-byte suffix falls within inclusive [min, max].
func (f *suffixFilter) matchKey(w int, key []byte) bool {
	if len(key) < w {
		return false
	}
	if w >= 8 {
		s := key[len(key)-w:]
		sv := binary.BigEndian.Uint64(s)
		if sv < f.qMinU64 || sv > f.qMaxU64 {
			return false
		}
		if !f.tailActive || (sv > f.qMinU64 && sv < f.qMaxU64) {
			return true
		}
		return f.matchKeyTail(s[8:], sv)
	}
	return f.matchKeyShort(key[len(key)-w:])
}

func (f *suffixFilter) matchKeyTail(sTail []byte, sv uint64) bool {
	if f.hasMin && sv == f.qMinU64 && bytes.Compare(sTail, f.minBuf[8:]) < 0 {
		return false
	}
	if f.hasMax && sv == f.qMaxU64 && bytes.Compare(sTail, f.maxBuf[8:]) > 0 {
		return false
	}
	return true
}

func (f *suffixFilter) matchKeyShort(s []byte) bool {
	var padded [8]byte
	copy(padded[:], s)
	sv := binary.BigEndian.Uint64(padded[:])
	return sv >= f.qMinU64 && sv <= f.qMaxU64
}

// SetSuffixBounds restricts all positioning and stepping on c to
// entries with len(key) >= SuffixWidth whose trailing SuffixWidth-byte
// suffix lies within inclusive [min, max] (nil min unbounded below, nil
// max unbounded above; both nil clearing the filter on any tree;
// min > max producing an empty scan), failing and invalidating c if
// either bound is non-nil when SuffixWidth == 0 or len(bound) !=
// SuffixWidth (REQ-core-suffix-scan).
func (c *Cursor) SetSuffixBounds(min, max []byte) {
	if !c.live() {
		c.invalidate()
		if c.mc != nil {
			c.mc.fail(c.err)
		}
		return
	}
	c.reset()
	c.fenceMiss = 0
	c.ents = c.ents[:0]
	if c.mc != nil {
		c.mc.valid = false
		c.mc.truncate(0)
		c.mc.ents = c.mc.ents[:0]
		c.mc.leafID, c.mc.leafPage, c.mc.leafEpoch = 0, nil, 0
		c.mc.prunedID, c.mc.prunedEpoch = 0, 0
	}
	if min == nil && max == nil {
		c.sfxOn, c.sfxEmpty = false, false
		if c.sfx != nil {
			c.sfx.clear()
		}
		return
	}
	if c.sfx == nil {
		c.sfx = &suffixFilter{}
		if c.mcPool != nil {
			c.mcPool.sfx = c.sfx
		}
	}
	if err := c.sfx.set(c.t.cfg.SuffixWidth, min, max); err != nil {
		c.sfxOn, c.sfxEmpty = false, false
		c.sfx.clear()
		c.fail(err)
		if c.mc != nil {
			c.mc.fail(err)
		}
		return
	}
	c.sfxOn = c.sfx.active
	c.sfxEmpty = c.sfx.empty
}

func (c *Cursor) settleForwardMatch(i int) bool {
	sfx := c.sfx
	w := c.t.cfg.SuffixWidth
	hasHi := c.boundsOn && c.bounds.hasHi
	hasLo := c.boundsOn && c.bounds.hasLo
	var hi, lo []byte
	if hasHi {
		hi = c.bounds.hi
	}
	if hasLo {
		lo = c.bounds.lo
	}
	for {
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
		k := c.key(i)
		if hasHi && bytes.Compare(k, hi) >= 0 {
			c.valid, c.idx, c.plainWin = false, 0, 0
			return false
		}
		if sfx.matchKey(w, k) {
			if hasLo && bytes.Compare(k, lo) < 0 {
				c.fail(errCorruptSeekOrder)
				return false
			}
			c.idx, c.valid, c.plainWin = i, true, 0
			return true
		}
		i++
	}
}

func (c *Cursor) settleBackwardMatch(i int) bool {
	sfx := c.sfx
	w := c.t.cfg.SuffixWidth
	hasLo := c.boundsOn && c.bounds.hasLo
	hasHi := c.boundsOn && c.bounds.hasHi
	var lo, hi []byte
	if hasLo {
		lo = c.bounds.lo
	}
	if hasHi {
		hi = c.bounds.hi
	}
	for {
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
		k := c.key(i)
		if hasLo && bytes.Compare(k, lo) < 0 {
			c.valid, c.idx, c.plainWin = false, 0, 0
			return false
		}
		if sfx.matchKey(w, k) {
			if hasHi && bytes.Compare(k, hi) >= 0 {
				c.fail(errCorruptSeekOrder)
				return false
			}
			c.idx, c.valid, c.plainWin = i, true, 0
			return true
		}
		i--
	}
}

func (c *Cursor) checkEmptySuffixRoot(rootB []byte, rootIsLeaf bool) bool {
	if c.t.root == 0 {
		return false
	}
	b, isLeaf := rootB, rootIsLeaf
	if b == nil {
		var err error
		b, isLeaf, _, err = c.plainNodePage(c.t.root)
		if err != nil {
			c.fail(err)
			return false
		}
	}
	if !isLeaf && c.t.branch.Ptr0(&c.t.cfg, b) == 0 {
		c.fail(fmt.Errorf("%w: descent chose the null page", ErrCorrupt))
	}
	return false
}

// stepNextSibling advances c.stack to the next unexplored right sibling
// ID, popping exhausted branch levels. False at the tree's right edge
// or on error.
func (c *Cursor) stepNextSibling() (node.UnitID, bool) {
	c.leafID, c.leafPage, c.leafEpoch = 0, nil, 0
	c.fenceState, c.winFenceChecked = fenceUnknown, false
	for len(c.stack) > 0 {
		lv := &c.stack[len(c.stack)-1]
		if !c.ensureKids(lv) {
			c.leafID, c.leafPage = 0, nil
			c.fenceState = fenceUnknown
			c.invalidate()
			return 0, false
		}
		lv.idx++
		if lv.idx < len(lv.kids) {
			kid := lv.kids[lv.idx]
			if kid == 0 {
				c.fail(fmt.Errorf("%w: descent chose the null page", ErrCorrupt))
				return 0, false
			}
			if c.boundsOn && c.bounds.hasHi {
				s, err := c.t.branch.SepAt(&c.t.cfg, lv.page, lv.idx-1, &c.t.kb)
				if err != nil {
					c.fail(c.t.verdict(lv.id, err))
					return 0, false
				}
				if bytes.Compare(s.Key, c.bounds.hi) >= 0 {
					c.stack = c.stack[:0]
					c.leafID, c.leafPage = 0, nil
					c.fenceState = fenceUnknown
					c.invalidate()
					return 0, false
				}
			}
			return kid, true
		}
		c.stack = c.stack[:len(c.stack)-1]
	}
	c.leafID, c.leafPage = 0, nil
	c.fenceState = fenceUnknown
	c.invalidate()
	return 0, false
}

// stepPrevSibling steps c.stack to the preceding left sibling ID,
// popping exhausted branch levels. False at the tree's left edge or on
// error.
func (c *Cursor) stepPrevSibling() (node.UnitID, bool) {
	c.leafID, c.leafPage, c.leafEpoch = 0, nil, 0
	c.fenceState, c.winFenceChecked = fenceUnknown, false
	for len(c.stack) > 0 {
		lv := &c.stack[len(c.stack)-1]
		if !c.ensureKids(lv) {
			c.leafID, c.leafPage = 0, nil
			c.fenceState = fenceUnknown
			c.invalidate()
			return 0, false
		}
		lv.idx--
		if lv.idx >= 0 {
			kid := lv.kids[lv.idx]
			if kid == 0 {
				c.fail(fmt.Errorf("%w: descent chose the null page", ErrCorrupt))
				return 0, false
			}
			if c.boundsOn && c.bounds.hasLo {
				s, err := c.t.branch.SepAt(&c.t.cfg, lv.page, lv.idx, &c.t.kb)
				if err != nil {
					c.fail(c.t.verdict(lv.id, err))
					return 0, false
				}
				if s.KeyExt == nil && bytes.Compare(s.Key, c.bounds.lo) <= 0 {
					c.stack = c.stack[:0]
					c.leafID, c.leafPage = 0, nil
					c.fenceState = fenceUnknown
					c.invalidate()
					return 0, false
				}
			}
			return kid, true
		}
		c.stack = c.stack[:len(c.stack)-1]
	}
	c.leafID, c.leafPage = 0, nil
	c.fenceState = fenceUnknown
	c.invalidate()
	return 0, false
}

// descendFirstMatch iteratively finds the leftmost leaf at or to the
// right of curID (walking c.stack siblings when subtrees are disjoint)
// whose page suffix bounds overlap c.sfx.
func (c *Cursor) descendFirstMatch(curID node.UnitID, firstB []byte, firstIsLeaf bool, firstEpoch uint8) bool {
	for {
		if len(c.stack) > maxDepth {
			c.fail(fmt.Errorf("%w: descent exceeded depth %d", ErrCorrupt, maxDepth))
			return false
		}
		var b []byte
		var isLeaf bool
		var ep uint8
		if firstB != nil {
			b, isLeaf, ep = firstB, firstIsLeaf, firstEpoch
			firstB = nil
		} else {
			var err error
			b, isLeaf, ep, err = c.plainNodePage(curID)
			if err != nil {
				c.fail(err)
				return false
			}
		}
		if !c.sfx.matchPage(&c.t.cfg, b) {
			var ok bool
			curID, ok = c.stepNextSibling()
			if !ok {
				return false
			}
			continue
		}
		if isLeaf {
			c.bindLeaf(curID, b, ep)
			return true
		}
		lv := c.pushBranch(curID, b, ep)
		child := c.t.branch.Ptr0(&c.t.cfg, b)
		if child == 0 {
			c.fail(fmt.Errorf("%w: descent chose the null page", ErrCorrupt))
			return false
		}
		lv.idx = 0
		curID = child
	}
}

// descendLastMatch iteratively finds the rightmost leaf at or to the
// left of curID (walking c.stack siblings when subtrees are disjoint)
// whose page suffix bounds overlap c.sfx.
func (c *Cursor) descendLastMatch(curID node.UnitID, firstB []byte, firstIsLeaf bool, firstEpoch uint8) bool {
	for {
		if len(c.stack) > maxDepth {
			c.fail(fmt.Errorf("%w: descent exceeded depth %d", ErrCorrupt, maxDepth))
			return false
		}
		var b []byte
		var isLeaf bool
		var ep uint8
		if firstB != nil {
			b, isLeaf, ep = firstB, firstIsLeaf, firstEpoch
			firstB = nil
		} else {
			var err error
			b, isLeaf, ep, err = c.plainNodePage(curID)
			if err != nil {
				c.fail(err)
				return false
			}
		}
		if !c.sfx.matchPage(&c.t.cfg, b) {
			var ok bool
			curID, ok = c.stepPrevSibling()
			if !ok {
				return false
			}
			continue
		}
		if isLeaf {
			c.bindLeaf(curID, b, ep)
			return true
		}
		lv := c.pushBranch(curID, b, ep)
		n := c.t.branch.SepCount(&c.t.cfg, b)
		child, err := c.t.branch.ChildAt(&c.t.cfg, b, n)
		if err != nil {
			c.fail(c.t.verdict(curID, err))
			return false
		}
		lv.idx = n
		if child == 0 {
			c.fail(fmt.Errorf("%w: descent chose the null page", ErrCorrupt))
			return false
		}
		curID = child
	}
}

// seekDescendMatch descends along probe while pages match c.sfx. If any
// branch or leaf on the probe path is suffix-disjoint, it pivots
// immediately to the next matching right leaf (forward) or previous
// matching left leaf (!forward, with its last group decoded) and
// returns hitProbeLeaf == false, ok == true.
func (c *Cursor) seekDescendMatch(probe []byte, forward bool, rootB []byte, rootIsLeaf bool, rootEpoch uint8) (hitProbeLeaf bool, ok bool) {
	curID := c.t.root
	for depth := 0; ; depth++ {
		if depth > maxDepth {
			c.fail(fmt.Errorf("%w: descent exceeded depth %d", ErrCorrupt, maxDepth))
			return false, false
		}
		var b []byte
		var isLeaf bool
		var ep uint8
		if depth == 0 && rootB != nil {
			b, isLeaf, ep = rootB, rootIsLeaf, rootEpoch
		} else {
			var err error
			b, isLeaf, ep, err = c.plainNodePage(curID)
			if err != nil {
				c.fail(err)
				return false, false
			}
		}
		if !c.sfx.matchPage(&c.t.cfg, b) {
			if forward {
				if !c.advanceLeaf() {
					return false, false
				}
				return false, true
			}
			if !c.prevLeaf() {
				return false, false
			}
			return false, true
		}
		if isLeaf {
			c.bindLeaf(curID, b, ep)
			return true, true
		}
		lv := c.pushBranch(curID, b, ep)
		if c.t.w != nil {
			c.t.hasReadEpoch, c.t.readMaxEpoch = ep < 2, ep
		}
		i, child, err := c.t.branch.DescendIdx(&c.t.cfg, b, probe, c.t.tcFn)
		c.t.hasReadEpoch = false
		if err != nil {
			c.fail(c.t.verdict(curID, err))
			return false, false
		}
		if err := c.t.checkTC(); err != nil {
			c.fail(err)
			return false, false
		}
		if child == 0 {
			c.fail(fmt.Errorf("%w: descent chose the null page", ErrCorrupt))
			return false, false
		}
		lv.idx = i + 1
		curID = child
	}
}

func (m *mergeCursor) sfxActive() bool {
	return m.sfx != nil && m.sfx.active
}

func (m *mergeCursor) sfxEmpty() bool {
	return m.sfx != nil && m.sfx.empty
}

func (m *mergeCursor) checkEmptySuffixRoot() bool {
	m.truncate(0)
	m.leafID, m.leafEpoch = 0, 0
	m.prunedID, m.prunedEpoch = 0, 0
	if m.t.root == 0 {
		return false
	}
	b, isLeaf, _, ok := m.nodeOf(m.t.root)
	if !ok {
		return false
	}
	if !isLeaf && m.t.branch.Ptr0(&m.t.cfg, b) == 0 {
		m.fail(fmt.Errorf("%w: descent chose the null page", ErrCorrupt))
	}
	return false
}
