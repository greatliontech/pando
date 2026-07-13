package leaflayout

// Splice for the segregated layout. The key-region cases mirror the
// interleaved predecessor splice; the extra work is the second region:
// values pack in entry order, so an edit shifts part of the value region and
// patches the absolute VOff of every entry whose value moved — the walk this
// layout pays for its read-side wins.

import "bytes"

// segCursor walks one group of a segregated page's key region.
type segCursor struct {
	p          []byte
	off, end   int
	idx        int
	s, u, voff int
}

func (c *segCursor) startGroup(j int) {
	c.off = restartOff(c.p, j)
	kl := int(le.Uint16(c.p[c.off+1:]))
	c.voff = int(le.Uint16(c.p[c.off+3:]))
	c.s, c.u = 0, kl
	c.end = c.off + 5 + kl
	c.idx = 0
	scrKey = append(scrKey[:0], c.p[c.off+5:c.off+5+kl]...)
}

func (c *segCursor) next() {
	c.off = c.end
	c.s = int(le.Uint16(c.p[c.off+1:]))
	c.u = int(le.Uint16(c.p[c.off+3:]))
	c.voff = int(le.Uint16(c.p[c.off+5:]))
	c.end = c.off + 7 + c.u
	c.idx++
	scrKey = append(scrKey[:c.s], c.p[c.off+7:c.off+7+c.u]...)
}

func (c *segCursor) uns() []byte { return c.p[c.off+7 : c.off+7+c.u] }

func writeSegRestart(dst []byte, key []byte, voff int) int {
	dst[0] = 1
	le.PutUint16(dst[1:], uint16(len(key)))
	le.PutUint16(dst[3:], uint16(voff))
	copy(dst[5:], key)
	return 5 + len(key)
}

func writeSegDelta(dst []byte, s int, uns []byte, voff int) int {
	dst[0] = 0
	le.PutUint16(dst[1:], uint16(s))
	le.PutUint16(dst[3:], uint16(len(uns)))
	le.PutUint16(dst[5:], uint16(voff))
	copy(dst[7:], uns)
	return 7 + len(uns)
}

// patchVOffs rewrites every entry's VOff through fn — the O(entries) walk.
// fn receives the entry's page-wide index: patching decisions are made by
// entry order, never by value address, because zero-length values make
// adjacent entries share an address and an address rule misclassifies the
// boundary entry.
func patchVOffs(p []byte, fn func(idx, v int) int) {
	nR := pageRestarts(p)
	gi := 0
	for j := 0; j < nR; j++ {
		off := restartOff(p, j)
		cnt := restartCnt(p, j)
		kl := int(le.Uint16(p[off+1:]))
		le.PutUint16(p[off+3:], uint16(fn(gi, int(le.Uint16(p[off+3:])))))
		gi++
		off += 5 + kl
		for i := 1; i < cnt; i++ {
			u := int(le.Uint16(p[off+3:]))
			le.PutUint16(p[off+5:], uint16(fn(gi, int(le.Uint16(p[off+5:])))))
			gi++
			off += 7 + u
		}
	}
}

// groupIndexBase returns the page-wide index of group j's restart entry.
func groupIndexBase(p []byte, j int) int {
	base := 0
	for g := 0; g < j; g++ {
		base += restartCnt(p, g)
	}
	return base
}

// vlenAt computes the value length of the entry at cursor position c within
// group j of cnt entries: the next entry's VOff in page order bounds it.
func (l seg) vlenAt(p []byte, c *segCursor, j, cnt int) int {
	if c.idx < cnt-1 {
		return int(le.Uint16(p[c.end+5:])) - c.voff // next is a delta
	}
	if j+1 < pageRestarts(p) {
		no := restartOff(p, j+1)
		return int(le.Uint16(p[no+3:])) - c.voff // next group's restart
	}
	return l.vregEnd(p) - c.voff
}

func (l seg) Delete(page []byte, key []byte) bool {
	j := phase1(page, key, func(g int) []byte {
		off := restartOff(page, g)
		kl := int(le.Uint16(page[off+1:]))
		return page[off+5 : off+5+kl]
	})
	if j < 0 {
		return false
	}
	dataEnd := int(le.Uint16(page[4:]))
	nR := pageRestarts(page)
	cnt := restartCnt(page, j)
	vb := vbase(page)
	c := segCursor{p: page}
	c.startGroup(j)
	for !bytes.Equal(scrKey, key) {
		if c.idx == cnt-1 || bytes.Compare(scrKey, key) > 0 {
			return false
		}
		c.next()
	}
	voffDel := c.voff
	giDel := groupIndexBase(page, j) + c.idx
	vlen := l.vlenAt(page, &c, j, cnt)
	slotRemoved := false

	// Key region.
	switch {
	case c.idx == 0 && cnt == 1:
		sz := c.end - c.off
		shiftData(page, c.end, dataEnd, -sz, j+1)
		removeGroupSlot(page, j)
		putHeader(page, pageCount(page)-1, nR-1, dataEnd-sz)
		slotRemoved = true
		nR--

	case c.idx == 0:
		// Promote the successor; later deltas reference its unchanged key.
		start := c.off
		c.next()
		nb := append(scrNB[:0], scrTmp[:writeSegRestart(scrTmp, scrKey, c.voff)]...)
		delta := len(nb) - (c.end - start)
		shiftData(page, c.end, dataEnd, delta, j+1)
		copy(page[start:], nb)
		page[ContentEnd-restartSize*(j+1)+2]--
		putHeader(page, pageCount(page)-1, nR, dataEnd+delta)
		scrNB = nb[:0]

	case c.idx == cnt-1:
		sz := c.end - c.off
		shiftData(page, c.end, dataEnd, -sz, j+1)
		page[ContentEnd-restartSize*(j+1)+2]--
		putHeader(page, pageCount(page)-1, nR, dataEnd-sz)

	default:
		start := c.off
		sDel := c.s
		scrDel = append(scrDel[:0], scrKey...)
		c.next()
		sN := min(sDel, c.s)
		scrUns = append(scrUns[:0], scrDel[sN:c.s]...)
		scrUns = append(scrUns, c.uns()...)
		nb := append(scrNB[:0], scrTmp[:writeSegDelta(scrTmp, sN, scrUns, c.voff)]...)
		delta := len(nb) - (c.end - start)
		if dataEnd+delta > vb {
			return false
		}
		shiftData(page, c.end, dataEnd, delta, j+1)
		copy(page[start:], nb)
		page[ContentEnd-restartSize*(j+1)+2]--
		putHeader(page, pageCount(page)-1, nR, dataEnd+delta)
		scrNB = nb[:0]
	}

	// Value region: close the hole, then absorb the freed table slot.
	// Post-splice, survivors at walk index < giDel are the entries whose
	// values sat below the hole.
	copy(page[vb+vlen:voffDel+vlen], page[vb:voffDel])
	addAll := 0
	if slotRemoved {
		copy(page[vb+vlen+4:ContentEnd-restartSize*nR], page[vb+vlen:ContentEnd-restartSize*(nR+1)])
		addAll = 4
	}
	patchVOffs(page, func(idx, v int) int {
		if idx < giDel {
			return v + vlen + addAll
		}
		return v + addAll
	})
	le.PutUint16(page[6:], uint16(vb+vlen+addAll))
	return true
}

func (l seg) Insert(page []byte, e Entry) bool {
	dataEnd := int(le.Uint16(page[4:]))
	nR := pageRestarts(page)
	vb := vbase(page)
	j := phase1(page, e.Key, func(g int) []byte {
		off := restartOff(page, g)
		kl := int(le.Uint16(page[off+1:]))
		return page[off+5 : off+5+kl]
	})
	vlen := len(e.Val)

	if j < 0 {
		// New head of group 0: e becomes the restart, the old restart
		// demotes; its value address is the insertion point, so no older
		// value sits below the hole and nothing needs patching.
		start := restartOff(page, 0)
		c := segCursor{p: page}
		c.startGroup(0)
		voffAt := c.voff
		scrDel = append(scrDel[:0], scrKey...)
		nb := append(scrNB[:0], scrTmp[:writeSegRestart(scrTmp, e.Key, voffAt-vlen)]...)
		s1 := lcp(e.Key, scrDel)
		nb = append(nb, scrTmp[:writeSegDelta(scrTmp, s1, scrDel[s1:], voffAt)]...)
		delta := len(nb) - (c.end - start)
		if dataEnd+delta+vlen > vb {
			return false
		}
		// The new entry is index 0: no older entry sits below the hole, so
		// nothing patches.
		shiftData(page, c.end, dataEnd, delta, 1)
		copy(page[start:], nb)
		page[ContentEnd-restartSize*1+2]++
		putHeader(page, pageCount(page)+1, nR, dataEnd+delta)
		scrNB = nb[:0]
		l.openValueHole(page, e.Val, voffAt, vb)
		return true
	}

	cnt := restartCnt(page, j)
	c := segCursor{p: page}
	c.startGroup(j)
	for c.idx < cnt-1 {
		save := c
		scrPrev = append(scrPrev[:0], scrKey...)
		c.next()
		if bytes.Compare(scrKey, e.Key) > 0 {
			c = save
			scrKey = append(scrKey[:0], scrPrev...)
			break
		}
	}
	// Value insertion point: the next entry's value address, page-wide.
	insIdx := c.idx // predecessor's index within the group
	voffAt := l.vregEnd(page)
	if c.idx < cnt-1 {
		voffAt = int(le.Uint16(page[c.end+5:]))
	} else if j+1 < nR {
		no := restartOff(page, j+1)
		voffAt = int(le.Uint16(page[no+3:]))
	}
	s := lcp(scrKey, e.Key)
	// New entry carries its final VOff; older values below the hole are
	// patched before the key splice, so the walk sees only old entries.
	nb := append(scrNB[:0], scrTmp[:writeSegDelta(scrTmp, s, e.Key[s:], voffAt-vlen)]...)
	spliceEnd := c.end
	delta := len(nb)
	if c.idx < cnt-1 {
		c.next()
		scrSucc = append(scrSucc[:0], scrKey...)
		sN := lcp(e.Key, scrSucc)
		// The successor's own value does not move (it sits at voffAt).
		nb = append(nb, scrTmp[:writeSegDelta(scrTmp, sN, scrSucc[sN:], c.voff)]...)
		delta = len(nb) - (c.end - spliceEnd)
		spliceEnd = c.end
	}
	if dataEnd+delta+vlen > vb {
		return false
	}
	// Pre-insert entries below the insertion index sit below the hole.
	giNew := groupIndexBase(page, j) + insIdx + 1
	patchVOffs(page, func(idx, v int) int {
		if idx < giNew {
			return v - vlen
		}
		return v
	})
	start := spliceEnd - (len(nb) - delta)
	shiftData(page, spliceEnd, dataEnd, delta, j+1)
	copy(page[start:], nb)
	page[ContentEnd-restartSize*(j+1)+2]++
	putHeader(page, pageCount(page)+1, nR, dataEnd+delta)
	scrNB = nb[:0]
	l.openValueHole(page, e.Val, voffAt, vb)
	return true
}

// openValueHole shifts [vbase, voffAt) down by len(val), writes val into the
// hole at voffAt-len(val), and lowers the stored value-region base. VOff
// patching is the caller's job, done before the key-region splice.
func (l seg) openValueHole(page, val []byte, voffAt, vb int) {
	vlen := len(val)
	copy(page[vb-vlen:voffAt-vlen], page[vb:voffAt])
	copy(page[voffAt-vlen:], val)
	le.PutUint16(page[6:], uint16(vb-vlen))
}
