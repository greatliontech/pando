package node

import "bytes"

// LeafInterleaved is the interleaved leaf layout: each entry's value bytes
// sit immediately after its key bytes, every fixed-length field before the
// variable bytes (next-entry arithmetic overlaps the key copy). Deltas
// share against the immediate predecessor.
//
// Entry forms (restart / delta):
//
//	[F][KL u16][VL u32][key][val]      [F][S u16][U u16][VL u32][uns][val]
//
// The layout suits write-heavy trees: a splice touches one region and
// nothing else moves.
type LeafInterleaved struct{}

func (LeafInterleaved) Type() byte { return PageLeafInterleaved }

func ivlRestartSize(e Entry) int      { return 7 + len(e.Key) + len(e.Val) }
func ivlDeltaSize(u int, e Entry) int { return 9 + u + len(e.Val) }

// Build fills page with as many entries as fit and returns how many it
// consumed. Suffix bounds, when declared, are recomputed exactly.
func (l LeafInterleaved) Build(c *Config, page []byte, es []Entry) int {
	clear(page[:c.PageSize])
	putPageType(page, l.Type())
	if c.SuffixWidth > 0 {
		resetSuffixBounds(page)
	}
	ce := c.contentEnd()
	de := c.contentStart()
	nR, count, groupCnt := 0, 0, 0
	var prev []byte
	for _, e := range es {
		restart := groupCnt == 0 || groupCnt == c.GroupTarget
		var s, u, sz int
		if restart {
			sz = ivlRestartSize(e)
		} else {
			s = lcp(prev, e.Key)
			u = len(e.Key) - s
			sz = ivlDeltaSize(u, e)
		}
		table := restartSize * nR
		if restart {
			table += restartSize
		}
		if de+sz > ce-table {
			break
		}
		if restart {
			putRestart(c, page, nR, de, 1)
			nR++
			groupCnt = 0
			page[de] = 1
			le.PutUint16(page[de+1:], uint16(len(e.Key)))
			le.PutUint32(page[de+3:], uint32(len(e.Val)))
			copy(page[de+7:], e.Key)
			copy(page[de+7+len(e.Key):], e.Val)
		} else {
			bumpRestartCnt(c, page, nR-1, 1)
			page[de] = 0
			le.PutUint16(page[de+1:], uint16(s))
			le.PutUint16(page[de+3:], uint16(u))
			le.PutUint32(page[de+5:], uint32(len(e.Val)))
			copy(page[de+9:], e.Key[s:])
			copy(page[de+9+u:], e.Val)
		}
		widenSuffixBoundsKey(c, page, e.Key)
		de += sz
		groupCnt++
		count++
		prev = e.Key
	}
	putHeader(page, count, nR, de)
	return count
}

// decodeRestart returns the key, value, and next-entry offset at off.
func ivlDecodeRestart(p []byte, off int) (key, val []byte, next int) {
	kl := int(le.Uint16(p[off+1:]))
	vl := int(le.Uint32(p[off+3:]))
	key = p[off+7 : off+7+kl]
	val = p[off+7+kl : off+7+kl+vl]
	return key, val, off + 7 + kl + vl
}

// decodeDelta returns the shared length, unshared bytes, value, and next
// offset at off.
func ivlDecodeDelta(p []byte, off int) (s int, uns, val []byte, next int) {
	s = int(le.Uint16(p[off+1:]))
	u := int(le.Uint16(p[off+3:]))
	vl := int(le.Uint32(p[off+5:]))
	uns = p[off+9 : off+9+u]
	val = p[off+9+u : off+9+u+vl]
	return s, uns, val, off + 9 + u + vl
}

func ivlRestartKey(p []byte, off int) []byte {
	kl := int(le.Uint16(p[off+1:]))
	return p[off+7 : off+7+kl]
}

// Search returns the value stored under key. The returned slice borrows
// the page. kb is the caller's key-reconstruction buffer.
func (l LeafInterleaved) Search(c *Config, page []byte, key []byte, kb *[]byte) ([]byte, bool) {
	j := phase1(page, key, func(j int) []byte {
		return ivlRestartKey(page, restartOff(c, page, j))
	})
	if j < 0 {
		return nil, false
	}
	off, cnt := restartOff(c, page, j), restartCnt(c, page, j)
	rk, rv, next := ivlDecodeRestart(page, off)
	cmp, _ := compareLCP(rk, key)
	if cmp == 0 {
		return rv, true
	}
	if cmp > 0 {
		return nil, false
	}
	buf := append((*kb)[:0], rk...)
	for i := 1; i < cnt; i++ {
		s, uns, val, nx := ivlDecodeDelta(page, next)
		buf = append(buf[:s], uns...)
		cc := bytes.Compare(buf, key)
		if cc == 0 {
			*kb = buf
			return val, true
		}
		if cc > 0 {
			*kb = buf
			return nil, false
		}
		next = nx
	}
	*kb = buf
	return nil, false
}

// DecodeAll walks every entry in order; the key slice passed to sink is
// only valid until the next call.
func (l LeafInterleaved) DecodeAll(c *Config, page []byte, kb *[]byte, sink func(k, v []byte)) {
	nR := pageRestarts(page)
	buf := (*kb)[:0]
	for j := 0; j < nR; j++ {
		off, cnt := restartOff(c, page, j), restartCnt(c, page, j)
		rk, rv, next := ivlDecodeRestart(page, off)
		buf = append(buf[:0], rk...)
		sink(buf, rv)
		for i := 1; i < cnt; i++ {
			s, uns, val, nx := ivlDecodeDelta(page, next)
			buf = append(buf[:s], uns...)
			sink(buf, val)
			next = nx
		}
	}
	*kb = buf
}

// ivlWriteRestart / ivlWriteDelta encode entries into dst, returning the
// encoded size.
func ivlWriteRestart(dst []byte, key, val []byte) int {
	dst[0] = 1
	le.PutUint16(dst[1:], uint16(len(key)))
	le.PutUint32(dst[3:], uint32(len(val)))
	copy(dst[7:], key)
	copy(dst[7+len(key):], val)
	return 7 + len(key) + len(val)
}

func ivlWriteDelta(dst []byte, s int, uns, val []byte) int {
	dst[0] = 0
	le.PutUint16(dst[1:], uint16(s))
	le.PutUint16(dst[3:], uint16(len(uns)))
	le.PutUint32(dst[5:], uint32(len(val)))
	copy(dst[9:], uns)
	copy(dst[9+len(uns):], val)
	return 9 + len(uns) + len(val)
}

// ivlCursor walks one group of an interleaved page, maintaining the full
// key in sc.key and the predecessor in sc.prev.
type ivlCursor struct {
	c        *Config
	p        []byte
	sc       *Scratch
	off, end int // current entry byte range
	idx      int // index within group
	s, u, vl int
}

func (cu *ivlCursor) startGroup(j int) {
	cu.off = restartOff(cu.c, cu.p, j)
	kl := int(le.Uint16(cu.p[cu.off+1:]))
	cu.vl = int(le.Uint32(cu.p[cu.off+3:]))
	cu.s, cu.u = 0, kl
	cu.end = cu.off + 7 + kl + cu.vl
	cu.idx = 0
	cu.sc.key = append(cu.sc.key[:0], cu.p[cu.off+7:cu.off+7+kl]...)
	cu.sc.prev = cu.sc.prev[:0]
}

func (cu *ivlCursor) next() {
	cu.sc.prev = append(cu.sc.prev[:0], cu.sc.key...)
	cu.off = cu.end
	cu.s = int(le.Uint16(cu.p[cu.off+1:]))
	cu.u = int(le.Uint16(cu.p[cu.off+3:]))
	cu.vl = int(le.Uint32(cu.p[cu.off+5:]))
	cu.end = cu.off + 9 + cu.u + cu.vl
	cu.idx++
	cu.sc.key = append(cu.sc.key[:cu.s], cu.p[cu.off+9:cu.off+9+cu.u]...)
}

func (cu *ivlCursor) val() []byte {
	if cu.idx == 0 {
		return cu.p[cu.off+7+cu.u : cu.end]
	}
	return cu.p[cu.off+9+cu.u : cu.end]
}

// Delete splices key out; returns false when key is absent.
func (l LeafInterleaved) Delete(c *Config, page []byte, sc *Scratch, key []byte) bool {
	sc.ensure(c)
	j := phase1(page, key, func(g int) []byte {
		return ivlRestartKey(page, restartOff(c, page, g))
	})
	if j < 0 {
		return false
	}
	ce := c.contentEnd()
	dataEnd := pageDataEnd(page)
	nR := pageRestarts(page)
	cnt := restartCnt(c, page, j)
	cu := ivlCursor{c: c, p: page, sc: sc}
	cu.startGroup(j)
	for !bytes.Equal(sc.key, key) {
		if cu.idx == cnt-1 || bytes.Compare(sc.key, key) > 0 {
			return false
		}
		cu.next()
	}

	switch {
	case cu.idx == 0 && cnt == 1:
		// The group dies with its only entry.
		sz := cu.end - cu.off
		shiftData(c, page, cu.end, dataEnd, -sz, j+1)
		removeGroupSlot(c, page, j)
		putHeader(page, pageCount(page)-1, nR-1, dataEnd-sz)
		return true

	case cu.idx == 0:
		// The restart dies; the successor is promoted to restart. Later
		// predecessor deltas reference the promoted successor's unchanged
		// key; carry them verbatim.
		start := cu.off
		cu.next()
		sc.succ = append(sc.succ[:0], sc.key...)
		sc.val = append(sc.val[:0], cu.val()...)
		nb := append(sc.nb[:0], sc.tmp[:ivlWriteRestart(sc.tmp, sc.succ, sc.val)]...)
		groupEnd := cu.end
		if cnt > 2 {
			cu2 := cu
			for cu2.idx < cnt-1 {
				cu2.next()
			}
			nb = append(nb, page[groupEnd:cu2.end]...)
			groupEnd = cu2.end
		}
		delta := len(nb) - (groupEnd - start)
		// Provably shrinking (delta = s - kl_del - vl_del - 9 < 0); the
		// check is a cheap belt kept for symmetry with the growing paths.
		if dataEnd+delta > ce-restartSize*nR {
			return false
		}
		shiftData(c, page, groupEnd, dataEnd, delta, j+1)
		copy(page[start:], nb)
		bumpRestartCnt(c, page, j, -1)
		putHeader(page, pageCount(page)-1, nR, dataEnd+delta)
		sc.nb = nb[:0]
		return true

	case cu.idx == cnt-1:
		// A last entry has no successor. Pure removal.
		sz := cu.end - cu.off
		shiftData(c, page, cu.end, dataEnd, -sz, j+1)
		bumpRestartCnt(c, page, j, -1)
		putHeader(page, pageCount(page)-1, nR, dataEnd-sz)
		return true

	default:
		// A predecessor delta dies mid-group: its successor re-encodes
		// against the deleted entry's predecessor. The bridged bytes come
		// from the deleted key: S' = min(S_del, S_succ).
		start := cu.off
		sDel := cu.s
		sc.del = append(sc.del[:0], sc.key...)
		cu.next()
		sN := min(sDel, cu.s)
		sc.uns = append(sc.uns[:0], sc.del[sN:cu.s]...)
		sc.uns = append(sc.uns, cu.p[cu.off+9:cu.off+9+cu.u]...)
		nb := append(sc.nb[:0], sc.tmp[:ivlWriteDelta(sc.tmp, sN, sc.uns, cu.val())]...)
		delta := len(nb) - (cu.end - start)
		if dataEnd+delta > ce-restartSize*nR {
			return false
		}
		shiftData(c, page, cu.end, dataEnd, delta, j+1)
		copy(page[start:], nb)
		bumpRestartCnt(c, page, j, -1)
		putHeader(page, pageCount(page)-1, nR, dataEnd+delta)
		sc.nb = nb[:0]
		return true
	}
}

// Insert splices e into its sorted position; returns false (page
// unchanged) when it does not fit. e.Key must be absent. Suffix bounds
// widen on success and never narrow.
func (l LeafInterleaved) Insert(c *Config, page []byte, sc *Scratch, e Entry) bool {
	sc.ensure(c)
	if pageRestarts(page) == 0 {
		// First entry of a fresh page.
		return l.Build(c, page, []Entry{e}) == 1
	}
	ce := c.contentEnd()
	if ivlRestartSize(e)+restartSize > ce-c.contentStart() {
		// Larger than an empty page can hold; encoding it into scratch
		// would overrun before any fit check ran.
		return false
	}
	dataEnd := pageDataEnd(page)
	nR := pageRestarts(page)
	j := phase1(page, e.Key, func(g int) []byte {
		return ivlRestartKey(page, restartOff(c, page, g))
	})
	if restartCnt(c, page, max(j, 0)) >= groupCap(c) {
		// The receiving group is at cap: one more bump risks the u8
		// count's wire bound. Re-group the whole page instead.
		return rebuildWithInsert(c, l, page, sc, e)
	}
	if j < 0 {
		return l.insertAtGroupHead(c, page, sc, e, 0, dataEnd)
	}
	cnt := restartCnt(c, page, j)
	cu := ivlCursor{c: c, p: page, sc: sc}
	cu.startGroup(j)
	// Advance until sc.key holds e.Key's predecessor within the group.
	for cu.idx < cnt-1 {
		save := cu
		sc.prev = append(sc.prev[:0], sc.key...)
		cu.next()
		if bytes.Compare(sc.key, e.Key) > 0 {
			cu = save
			sc.key = append(sc.key[:0], sc.prev...)
			break
		}
	}
	s := lcp(sc.key, e.Key)
	nb := append(sc.nb[:0], sc.tmp[:ivlWriteDelta(sc.tmp, s, e.Key[s:], e.Val)]...)
	spliceEnd := cu.end
	delta := len(nb)
	if cu.idx < cnt-1 {
		// The old successor re-encodes against e.Key.
		cu.next()
		sc.succ = append(sc.succ[:0], sc.key...)
		sN := lcp(e.Key, sc.succ)
		nb = append(nb, sc.tmp[:ivlWriteDelta(sc.tmp, sN, sc.succ[sN:], cu.val())]...)
		delta = len(nb) - (cu.end - spliceEnd)
		spliceEnd = cu.end
	}
	if dataEnd+delta > ce-restartSize*nR {
		return false
	}
	start := spliceEnd - (len(nb) - delta)
	shiftData(c, page, spliceEnd, dataEnd, delta, j+1)
	copy(page[start:], nb)
	bumpRestartCnt(c, page, j, 1)
	putHeader(page, pageCount(page)+1, nR, dataEnd+delta)
	sc.nb = nb[:0]
	widenSuffixBoundsKey(c, page, e.Key)
	return true
}

// insertAtGroupHead makes e the new restart of group j; the old restart
// demotes to a delta. Later predecessor deltas reference the old restart's
// unchanged key.
func (l LeafInterleaved) insertAtGroupHead(c *Config, page []byte, sc *Scratch, e Entry, j, dataEnd int) bool {
	ce := c.contentEnd()
	nR := pageRestarts(page)
	cnt := restartCnt(c, page, j)
	start := restartOff(c, page, j)
	cu := ivlCursor{c: c, p: page, sc: sc}
	cu.startGroup(j)
	sc.del = append(sc.del[:0], sc.key...) // old restart key
	sc.val = append(sc.val[:0], cu.val()...)

	nb := append(sc.nb[:0], sc.tmp[:ivlWriteRestart(sc.tmp, e.Key, e.Val)]...)
	s1 := lcp(e.Key, sc.del)
	nb = append(nb, sc.tmp[:ivlWriteDelta(sc.tmp, s1, sc.del[s1:], sc.val)]...)
	groupEnd := cu.end
	if cnt > 1 {
		cu2 := cu
		for cu2.idx < cnt-1 {
			cu2.next()
		}
		nb = append(nb, page[groupEnd:cu2.end]...)
		groupEnd = cu2.end
	}
	delta := len(nb) - (groupEnd - start)
	if dataEnd+delta > ce-restartSize*nR {
		return false
	}
	shiftData(c, page, groupEnd, dataEnd, delta, j+1)
	copy(page[start:], nb)
	bumpRestartCnt(c, page, j, 1)
	putHeader(page, pageCount(page)+1, nR, dataEnd+delta)
	sc.nb = nb[:0]
	widenSuffixBoundsKey(c, page, e.Key)
	return true
}
