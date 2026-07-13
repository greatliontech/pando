package leaflayout

// Splice: in-place single-entry insert and delete, the mutation half of the
// layout decision. Implemented for the gmdb field order only (the read
// benchmarks already retired grove's order): interleaved predecessor deltas
// and interleaved anchor deltas here; the segregated layout in
// splice_seg.go.
//
// The spike is single-goroutine; scratch buffers are package globals so the
// benchmarks measure splice work, not allocator traffic.

import "bytes"

var (
	scrKey  []byte // full key of the entry under the cursor
	scrPrev []byte // its predecessor's full key
	scrDel  []byte // saved copy of a key about to be overwritten
	scrSucc []byte // saved copy of a successor key
	scrVal  []byte // saved copy of a value
	scrUns  []byte // unshared-bytes assembly
	scrNB   []byte // replacement-block assembly
	scrTmp  = make([]byte, PageSize)
)

// Splicer is a Layout that supports in-place mutation.
type Splicer interface {
	Layout
	// Insert splices e into its sorted position; returns false (page
	// unchanged) when it does not fit. e.Key must be absent.
	Insert(page []byte, e Entry) bool
	// Delete splices e out; returns false when key is absent.
	Delete(page []byte, key []byte) bool
}

func tableBytes(n int) int { return restartSize * n }

// shiftData moves page data [from, dataEnd) by delta and adds delta to the
// restart offsets of groups >= fromGroup.
func shiftData(p []byte, from, dataEnd, delta, fromGroup int) {
	if delta != 0 && dataEnd > from {
		copy(p[from+delta:dataEnd+delta], p[from:dataEnd])
	}
	if delta == 0 {
		return
	}
	nR := pageRestarts(p)
	for g := fromGroup; g < nR; g++ {
		base := ContentEnd - restartSize*(g+1)
		le.PutUint16(p[base:], uint16(int(le.Uint16(p[base:]))+delta))
	}
}

// removeGroupSlot deletes restart-table slot j; slot values are preserved
// (the table lives at descending addresses, lower-index slots higher).
func removeGroupSlot(p []byte, j int) {
	nR := pageRestarts(p)
	copy(p[ContentEnd-restartSize*(nR-1):ContentEnd-restartSize*j],
		p[ContentEnd-restartSize*nR:ContentEnd-restartSize*(j+1)])
}

// writeRestart / writeDelta encode gmdb-order interleaved entries into dst,
// returning the encoded size.
func writeRestart(dst []byte, key, val []byte) int {
	dst[0] = 1
	le.PutUint16(dst[1:], uint16(len(key)))
	le.PutUint32(dst[3:], uint32(len(val)))
	copy(dst[7:], key)
	copy(dst[7+len(key):], val)
	return 7 + len(key) + len(val)
}

func writeDelta(dst []byte, s int, uns, val []byte) int {
	dst[0] = 0
	le.PutUint16(dst[1:], uint16(s))
	le.PutUint16(dst[3:], uint16(len(uns)))
	le.PutUint32(dst[5:], uint32(len(val)))
	copy(dst[9:], uns)
	copy(dst[9+len(uns):], val)
	return 9 + len(uns) + len(val)
}

// ivlCursor walks one group of a gmdb-order interleaved page, maintaining
// the full key in scrKey and the predecessor in scrPrev.
type ivlCursor struct {
	p        []byte
	off, end int // current entry byte range
	idx      int // index within group
	s, u, vl int
}

func (c *ivlCursor) startGroup(j int) {
	c.off = restartOff(c.p, j)
	kl := int(le.Uint16(c.p[c.off+1:]))
	c.vl = int(le.Uint32(c.p[c.off+3:]))
	c.s, c.u = 0, kl
	c.end = c.off + 7 + kl + c.vl
	c.idx = 0
	scrKey = append(scrKey[:0], c.p[c.off+7:c.off+7+kl]...)
	scrPrev = scrPrev[:0]
}

// next advances; anchor selects anchored reconstruction (nil = predecessor).
func (c *ivlCursor) next(anchor []byte) {
	scrPrev = append(scrPrev[:0], scrKey...)
	c.off = c.end
	c.s = int(le.Uint16(c.p[c.off+1:]))
	c.u = int(le.Uint16(c.p[c.off+3:]))
	c.vl = int(le.Uint32(c.p[c.off+5:]))
	c.end = c.off + 9 + c.u + c.vl
	c.idx++
	if anchor != nil {
		scrKey = append(scrKey[:0], anchor[:c.s]...)
		scrKey = append(scrKey, c.p[c.off+9:c.off+9+c.u]...)
	} else {
		scrKey = append(scrKey[:c.s], c.p[c.off+9:c.off+9+c.u]...)
	}
}

func (c *ivlCursor) uns() []byte {
	return c.p[c.off+9 : c.off+9+c.u]
}

func (c *ivlCursor) val() []byte {
	if c.idx == 0 {
		return c.p[c.off+7+c.u : c.end]
	}
	return c.p[c.off+9+c.u : c.end]
}

func (l ivl) mustSpliceable() {
	if l.groveOrder {
		panic("splice implemented for the gmdb field order only")
	}
}

// pageAnchor returns group j's restart key, borrowed from the page (valid
// until the page mutates).
func pageAnchor(p []byte, j int) []byte {
	off := restartOff(p, j)
	kl := int(le.Uint16(p[off+1:]))
	return p[off+7 : off+7+kl]
}

func (l ivl) Delete(page []byte, key []byte) bool {
	l.mustSpliceable()
	j := phase1(page, key, func(g int) []byte {
		return l.restartKey(page, restartOff(page, g))
	})
	if j < 0 {
		return false
	}
	dataEnd := int(le.Uint16(page[4:]))
	nR := pageRestarts(page)
	cnt := restartCnt(page, j)
	var anchor []byte
	if l.anchor {
		anchor = pageAnchor(page, j)
	}
	c := ivlCursor{p: page}
	c.startGroup(j)
	for !bytes.Equal(scrKey, key) {
		if c.idx == cnt-1 || bytes.Compare(scrKey, key) > 0 {
			return false
		}
		c.next(anchor)
	}

	switch {
	case c.idx == 0 && cnt == 1:
		// The group dies with its only entry.
		sz := c.end - c.off
		shiftData(page, c.end, dataEnd, -sz, j+1)
		removeGroupSlot(page, j)
		putHeader(page, pageCount(page)-1, nR-1, dataEnd-sz)
		return true

	case c.idx == 0:
		// The restart dies; the successor is promoted to restart. Under
		// anchoring every remaining delta re-anchors to the successor.
		start := c.off
		scrDel = append(scrDel[:0], scrKey...)
		c.next(anchor)
		scrSucc = append(scrSucc[:0], scrKey...)
		scrVal = append(scrVal[:0], c.val()...)
		nb := append(scrNB[:0], scrTmp[:writeRestart(scrTmp, scrSucc, scrVal)]...)
		if l.anchor {
			s1 := lcp(scrSucc, scrDel)
			for c.idx < cnt-1 {
				c.next(scrDel)
				sN := min(s1, c.s)
				scrUns = append(scrUns[:0], scrDel[sN:c.s]...)
				scrUns = append(scrUns, c.uns()...)
				nb = append(nb, scrTmp[:writeDelta(scrTmp, sN, scrUns, c.val())]...)
			}
		}
		groupEnd := c.end
		if !l.anchor && cnt > 2 {
			// Later predecessor deltas reference the promoted successor's
			// unchanged key; carry them verbatim.
			c2 := c
			for c2.idx < cnt-1 {
				c2.next(nil)
			}
			nb = append(nb, page[groupEnd:c2.end]...)
			groupEnd = c2.end
		}
		delta := len(nb) - (groupEnd - start)
		if dataEnd+delta > ContentEnd-tableBytes(nR) {
			return false
		}
		shiftData(page, groupEnd, dataEnd, delta, j+1)
		copy(page[start:], nb)
		page[ContentEnd-restartSize*(j+1)+2]--
		putHeader(page, pageCount(page)-1, nR, dataEnd+delta)
		scrNB = nb[:0]
		return true

	case l.anchor || c.idx == cnt-1:
		// Anchored deltas never reference each other; a last entry has no
		// successor. Pure removal.
		sz := c.end - c.off
		shiftData(page, c.end, dataEnd, -sz, j+1)
		page[ContentEnd-restartSize*(j+1)+2]--
		putHeader(page, pageCount(page)-1, nR, dataEnd-sz)
		return true

	default:
		// A predecessor delta dies mid-group: its successor re-encodes
		// against the deleted entry's predecessor. The bridged bytes come
		// from the deleted key: S' = min(S_del, S_succ).
		start := c.off
		sDel := c.s
		scrDel = append(scrDel[:0], scrKey...)
		c.next(nil)
		sN := min(sDel, c.s)
		scrUns = append(scrUns[:0], scrDel[sN:c.s]...)
		scrUns = append(scrUns, c.uns()...)
		nb := append(scrNB[:0], scrTmp[:writeDelta(scrTmp, sN, scrUns, c.val())]...)
		delta := len(nb) - (c.end - start)
		if dataEnd+delta > ContentEnd-tableBytes(nR) {
			return false
		}
		shiftData(page, c.end, dataEnd, delta, j+1)
		copy(page[start:], nb)
		page[ContentEnd-restartSize*(j+1)+2]--
		putHeader(page, pageCount(page)-1, nR, dataEnd+delta)
		scrNB = nb[:0]
		return true
	}
}

func (l ivl) Insert(page []byte, e Entry) bool {
	l.mustSpliceable()
	dataEnd := int(le.Uint16(page[4:]))
	nR := pageRestarts(page)
	j := phase1(page, e.Key, func(g int) []byte {
		return l.restartKey(page, restartOff(page, g))
	})
	if j < 0 {
		return l.insertAtGroupHead(page, e, 0, dataEnd)
	}
	cnt := restartCnt(page, j)
	var anchor []byte
	if l.anchor {
		anchor = pageAnchor(page, j)
	}
	c := ivlCursor{p: page}
	c.startGroup(j)
	// Advance until scrKey holds e.Key's predecessor within the group.
	for c.idx < cnt-1 {
		save := c
		scrPrev = append(scrPrev[:0], scrKey...)
		c.next(anchor)
		if bytes.Compare(scrKey, e.Key) > 0 {
			c = save
			scrKey = append(scrKey[:0], scrPrev...)
			break
		}
	}
	base := scrKey
	if l.anchor {
		base = anchor
	}
	s := lcp(base, e.Key)
	nb := append(scrNB[:0], scrTmp[:writeDelta(scrTmp, s, e.Key[s:], e.Val)]...)
	spliceEnd := c.end
	delta := len(nb)
	if !l.anchor && c.idx < cnt-1 {
		// The old successor re-encodes against e.Key.
		c.next(nil)
		scrSucc = append(scrSucc[:0], scrKey...)
		sN := lcp(e.Key, scrSucc)
		nb = append(nb, scrTmp[:writeDelta(scrTmp, sN, scrSucc[sN:], c.val())]...)
		delta = len(nb) - (c.end - spliceEnd)
		spliceEnd = c.end
	}
	if dataEnd+delta > ContentEnd-tableBytes(nR) {
		return false
	}
	start := spliceEnd - (len(nb) - delta)
	shiftData(page, spliceEnd, dataEnd, delta, j+1)
	copy(page[start:], nb)
	page[ContentEnd-restartSize*(j+1)+2]++
	putHeader(page, pageCount(page)+1, nR, dataEnd+delta)
	scrNB = nb[:0]
	return true
}

// insertAtGroupHead makes e the new restart of group j; the old restart
// demotes to a delta. Anchored groups re-encode every delta against e.Key,
// using lcp(e.Key, k_i) = min(lcp(e.Key, oldAnchor), lcp(oldAnchor, k_i)).
func (l ivl) insertAtGroupHead(page []byte, e Entry, j, dataEnd int) bool {
	nR := pageRestarts(page)
	cnt := restartCnt(page, j)
	start := restartOff(page, j)
	c := ivlCursor{p: page}
	c.startGroup(j)
	scrDel = append(scrDel[:0], scrKey...) // old anchor
	scrVal = append(scrVal[:0], c.val()...)

	nb := append(scrNB[:0], scrTmp[:writeRestart(scrTmp, e.Key, e.Val)]...)
	s1 := lcp(e.Key, scrDel)
	nb = append(nb, scrTmp[:writeDelta(scrTmp, s1, scrDel[s1:], scrVal)]...)
	groupEnd := c.end
	if l.anchor {
		for c.idx < cnt-1 {
			c.next(scrDel)
			sN := min(s1, c.s)
			scrUns = append(scrUns[:0], scrDel[sN:c.s]...)
			scrUns = append(scrUns, c.uns()...)
			nb = append(nb, scrTmp[:writeDelta(scrTmp, sN, scrUns, c.val())]...)
		}
		groupEnd = c.end
	} else if cnt > 1 {
		// Predecessor deltas reference the old restart's unchanged key.
		c2 := c
		for c2.idx < cnt-1 {
			c2.next(nil)
		}
		nb = append(nb, page[groupEnd:c2.end]...)
		groupEnd = c2.end
	}
	delta := len(nb) - (groupEnd - start)
	if dataEnd+delta > ContentEnd-tableBytes(nR) {
		return false
	}
	shiftData(page, groupEnd, dataEnd, delta, j+1)
	copy(page[start:], nb)
	page[ContentEnd-restartSize*(j+1)+2]++
	putHeader(page, pageCount(page)+1, nR, dataEnd+delta)
	scrNB = nb[:0]
	return true
}
