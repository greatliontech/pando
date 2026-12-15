package tree

import "bytes"

// AppendPrefixEnd appends the smallest key strictly greater than every
// key carrying prefix to dst[:0] and reports whether an upper bound
// exists. When prefix is empty or consists solely of 0xFF bytes, no
// upper bound exists and AppendPrefixEnd returns (dst[:0], false).
func AppendPrefixEnd(dst, prefix []byte) ([]byte, bool) {
	for i := len(prefix) - 1; i >= 0; i-- {
		if prefix[i] != 0xff {
			out := append(dst[:0], prefix[:i+1]...)
			out[i]++
			return out, true
		}
	}
	return dst[:0], false
}

type keyBounds struct {
	active bool
	empty  bool
	hasLo  bool
	hasHi  bool
	lo     []byte
	hi     []byte
	loBuf  []byte
	hiBuf  []byte
}

func (b *keyBounds) clear() {
	b.active = false
	b.empty = false
	b.hasLo = false
	b.hasHi = false
	b.lo = nil
	b.hi = nil
	b.loBuf = b.loBuf[:0]
	b.hiBuf = b.hiBuf[:0]
}

func (b *keyBounds) scrubPlaintext() {
	clear(b.loBuf[:cap(b.loBuf)])
	clear(b.hiBuf[:cap(b.hiBuf)])
	b.loBuf = b.loBuf[:0]
	b.hiBuf = b.hiBuf[:0]
}

// stageSeekProbe normalizes a nil probe to a non-nil empty key (keeping nil
// reserved for unbounded internal merge bounds) and detaches non-empty probes
// into *dst whenever the cursor has already populated a key arena, protecting
// caller slices borrowed from c.Key() across filter changes and re-seeks while
// keeping cold first seeks zero-copy and warm seeks zero-allocation.
func stageSeekProbe(probe []byte, hasArena bool, dst *[]byte) []byte {
	if probe == nil {
		return emptyKey()
	}
	if len(probe) > 0 && hasArena {
		*dst = append((*dst)[:0], probe...)
		return *dst
	}
	return probe
}

// clampSeekGE clamps probe into an active [lo, hi) range for SeekGE, returning
// ok=false when the bounded scan is empty (empty range or probe >= hi).
func (b *keyBounds) clampSeekGE(probe []byte) ([]byte, bool) {
	if b.empty {
		return nil, false
	}
	if b.hasLo && bytes.Compare(probe, b.lo) < 0 {
		probe = b.lo
	}
	if b.hasHi && bytes.Compare(probe, b.hi) >= 0 {
		return nil, false
	}
	return probe, true
}

// clampSeekLT clamps probe into an active [lo, hi) range for SeekLT, returning
// ok=false when no key strictly below probe can lie within [lo, hi).
func (b *keyBounds) clampSeekLT(probe []byte) ([]byte, bool) {
	if b.empty {
		return nil, false
	}
	if b.hasHi && bytes.Compare(probe, b.hi) > 0 {
		probe = b.hi
	}
	if len(probe) == 0 || (b.hasLo && bytes.Compare(probe, b.lo) <= 0) {
		return nil, false
	}
	return probe, true
}

func (b *keyBounds) setRange(lo, hi []byte) {
	if lo == nil && hi == nil {
		b.clear()
		return
	}
	b.active = true
	b.hasLo = lo != nil
	if lo != nil {
		b.lo = append(b.loBuf[:0], lo...)
		b.loBuf = b.lo
		if b.lo == nil {
			b.lo = emptyKey()
		}
	} else {
		b.lo = nil
	}
	b.hasHi = hi != nil
	if hi != nil {
		b.hi = append(b.hiBuf[:0], hi...)
		b.hiBuf = b.hi
		if b.hi == nil {
			b.hi = emptyKey()
		}
	} else {
		b.hi = nil
	}
	b.empty = hi != nil && bytes.Compare(lo, hi) >= 0
}

func (b *keyBounds) setPrefix(prefix []byte) {
	if len(prefix) == 0 {
		b.clear()
		return
	}
	// Copy prefix before computing hi in case prefix aliases b.hiBuf.
	b.lo = append(b.loBuf[:0], prefix...)
	b.loBuf = b.lo
	b.hasLo = true
	hi, hasHi := AppendPrefixEnd(b.hiBuf[:0], b.lo)
	b.hiBuf = hi
	if hasHi {
		b.hi = hi
		b.hasHi = true
	} else {
		b.hi = nil
		b.hasHi = false
	}
	b.active = true
	b.empty = false
}

// SetBounds restricts all positioning and stepping on c to keys within
// half-open [lo, hi) (nil lo unbounded below, nil hi unbounded above;
// both nil clearing key bounds; lo >= hi with hi != nil producing an
// empty scan), copying non-nil bounds into cursor-owned scratch,
// unpositioning c, and composing orthogonally with SetSuffixBounds
// (REQ-core-cursor-bounds).
func (c *Cursor) SetBounds(lo, hi []byte) {
	if !c.prepareBoundsChange() {
		return
	}
	if lo == nil && hi == nil {
		c.boundsOn, c.boundsEmpty = false, false
		if c.bounds != nil {
			c.bounds.clear()
		}
		return
	}
	b := c.ensureBounds()
	b.setRange(lo, hi)
	c.boundsOn = b.active
	c.boundsEmpty = b.empty
}

// SetPrefix restricts all positioning and stepping on c to keys carrying
// prefix ([prefix, PrefixEnd(prefix)), clearing key bounds when
// len(prefix) == 0 and leaving the upper bound open when prefix is
// non-empty all-0xFF), copying prefix into cursor-owned scratch with
// zero heap allocations on warm cursors, unpositioning c, and composing
// orthogonally with SetSuffixBounds (REQ-core-cursor-bounds).
func (c *Cursor) SetPrefix(prefix []byte) {
	if !c.prepareBoundsChange() {
		return
	}
	if len(prefix) == 0 {
		c.boundsOn, c.boundsEmpty = false, false
		if c.bounds != nil {
			c.bounds.clear()
		}
		return
	}
	b := c.ensureBounds()
	b.setPrefix(prefix)
	c.boundsOn = b.active
	c.boundsEmpty = b.empty
}

func (c *Cursor) prepareBoundsChange() bool {
	if !c.live() {
		c.invalidate()
		if c.mc != nil {
			c.mc.fail(c.err)
		}
		return false
	}
	c.valid, c.idx, c.plainWin = false, 0, 0
	c.fwdRun = 0
	if c.mc != nil {
		c.mc.valid = false
		c.mc.lastFromLeaf = false
	}
	return true
}

func (c *Cursor) ensureBounds() *keyBounds {
	if c.bounds == nil {
		c.bounds = &keyBounds{}
		if c.mcPool != nil {
			c.mcPool.bounds = c.bounds
		}
	}
	return c.bounds
}

func (c *Cursor) settleForwardBounded(i int) bool {
	b := c.bounds
	hiWin := len(c.ents) - 1
	if b.hasHi && bytes.Compare(c.key(hiWin), b.hi) >= 0 {
		if i == hiWin || bytes.Compare(c.key(i), b.hi) >= 0 {
			c.valid, c.idx, c.plainWin = false, 0, 0
			return false
		}
		hiWin = c.searchEnts(b.hi) - 1
		if hiWin < i {
			c.fail(errCorruptSeekOrder)
			return false
		}
	}
	if b.hasLo && bytes.Compare(c.key(0), b.lo) < 0 {
		if bytes.Compare(c.key(i), b.lo) < 0 {
			c.fail(errCorruptSeekOrder)
			return false
		}
		hiWin = 0
	}
	if c.t.w != nil {
		hiWin = 0
	}
	c.idx, c.valid, c.plainWin = i, true, hiWin
	return true
}

func (c *Cursor) settleBackwardBounded(i int) bool {
	b := c.bounds
	hiWin := len(c.ents) - 1
	if b.hasLo && bytes.Compare(c.key(0), b.lo) < 0 {
		if i == 0 || bytes.Compare(c.key(i), b.lo) < 0 {
			c.valid, c.idx, c.plainWin = false, 0, 0
			return false
		}
		hiWin = 0
	}
	if b.hasHi && bytes.Compare(c.key(len(c.ents)-1), b.hi) >= 0 {
		if bytes.Compare(c.key(i), b.hi) >= 0 {
			c.fail(errCorruptSeekOrder)
			return false
		}
		if hiWin > 0 {
			hiWin = c.searchEnts(b.hi) - 1
			if hiWin < i {
				c.fail(errCorruptSeekOrder)
				return false
			}
		}
	}
	if c.t.w != nil {
		hiWin = 0
	}
	c.idx, c.valid, c.plainWin = i, true, hiWin
	return true
}

func (m *mergeCursor) boundsActive() bool {
	return m.bounds != nil && m.bounds.active
}

func (m *mergeCursor) boundsEmpty() bool {
	return m.bounds != nil && m.bounds.empty
}
