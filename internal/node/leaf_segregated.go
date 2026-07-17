package node

import "bytes"

// LeafSegregated is the key-segregated leaf layout: entry headers and key
// bytes pack contiguously from the front (the search region), value bytes
// pack in entry order into their own region just below the restart table.
// A search touches only the search region until the hit, then one jump for
// the value. Deltas share against the immediate predecessor.
//
// Entry forms (restart / delta):
//
//	[F][KL u16][VOff u16][key]        [F][S u16][U u16][VOff u16][uns]
//
// VOff is the absolute page offset of the entry's value; its length is the
// next entry's VOff (values pack in entry order) or the value-region end.
// Any maintenance of value offsets decides which entries to adjust by
// entry order, never by comparing value addresses: zero-length values make
// adjacent entries share an address, and an address rule misclassifies the
// boundary entry.
type LeafSegregated struct{}

func (LeafSegregated) Type() byte { return PageLeafSegregated }

// vregEnd is the end of the value region: the restart-table base.
func segVregEnd(c *Config, p []byte) int {
	return c.contentEnd() - restartSize*pageRestarts(p)
}

// entryVOff reads the VOff field of the entry at off; restart is whether
// the entry is a restart form.
func segEntryVOff(p []byte, off int, restart bool) int {
	if restart {
		return int(le.Uint16(p[off+3:]))
	}
	return int(le.Uint16(p[off+5:]))
}

// valBound returns the end of the value of the entry whose successor
// starts at nextOff — the successor's VOff in page order. rem is how many
// entries remain in the current group after the current one (zero means
// the successor, if any, is group j+1's restart); the last entry page-wide
// is bounded by the value-region end. O(1): only the j+1 slot is
// consulted.
func segValBound(c *Config, p []byte, nextOff, rem, j int) int {
	if rem > 0 {
		return segEntryVOff(p, nextOff, false)
	}
	if j+1 < pageRestarts(p) {
		return segEntryVOff(p, restartOff(c, p, j+1), true)
	}
	return segVregEnd(c, p)
}

func segRestartKey(p []byte, off int) []byte {
	kl := int(le.Uint16(p[off+1:]))
	return p[off+5 : off+5+kl]
}

// Build fills page with as many entries as fit and returns how many it
// consumed. Values end exactly at the restart-table base. Suffix bounds,
// when declared, are recomputed exactly.
func (l LeafSegregated) Build(c *Config, page []byte, es []Entry) int {
	clear(page[:c.PageSize])
	putPageType(page, l.Type())
	if c.SuffixWidth > 0 {
		resetSuffixBounds(page)
	}
	ce := c.contentEnd()
	cs := c.contentStart()
	// Pass 1: greedy fit — key-region bytes + value bytes + restart table.
	keyBytes, valBytes, nR, count, groupCnt := 0, 0, 0, 0, 0
	var prev []byte
	for _, e := range es {
		restart := groupCnt == 0 || groupCnt == c.GroupTarget
		var ksz int
		if restart {
			ksz = 5 + len(e.Key)
		} else {
			ksz = 7 + len(e.Key) - lcp(prev, e.Key)
		}
		table := restartSize * nR
		if restart {
			table += restartSize
		}
		if cs+keyBytes+ksz+valBytes+len(e.Val)+table > ce {
			break
		}
		keyBytes += ksz
		valBytes += len(e.Val)
		if restart {
			nR++
			groupCnt = 0
		}
		groupCnt++
		count++
		prev = e.Key
	}
	// Pass 2: encode.
	de := cs
	voff := ce - restartSize*nR - valBytes
	vb := voff
	nR, groupCnt = 0, 0
	prev = nil
	for _, e := range es[:count] {
		restart := groupCnt == 0 || groupCnt == c.GroupTarget
		if restart {
			putRestart(c, page, nR, de, 1)
			nR++
			groupCnt = 0
			page[de] = 1
			le.PutUint16(page[de+1:], uint16(len(e.Key)))
			le.PutUint16(page[de+3:], uint16(voff))
			copy(page[de+5:], e.Key)
			de += 5 + len(e.Key)
		} else {
			bumpRestartCnt(c, page, nR-1, 1)
			s := lcp(prev, e.Key)
			u := len(e.Key) - s
			page[de] = 0
			le.PutUint16(page[de+1:], uint16(s))
			le.PutUint16(page[de+3:], uint16(u))
			le.PutUint16(page[de+5:], uint16(voff))
			copy(page[de+7:], e.Key[s:])
			de += 7 + u
		}
		copy(page[voff:], e.Val)
		voff += len(e.Val)
		widenSuffixBoundsKey(c, page, e.Key)
		groupCnt++
		prev = e.Key
	}
	putHeader(page, count, nR, de)
	putVBase(page, vb)
	return count
}

// Search returns the value stored under key. The returned slice borrows
// the page. kb is the caller's key-reconstruction buffer.
func (l LeafSegregated) Search(c *Config, page []byte, key []byte, kb *[]byte) ([]byte, bool) {
	j := phase1(page, key, func(j int) []byte {
		return segRestartKey(page, restartOff(c, page, j))
	})
	if j < 0 {
		return nil, false
	}
	off, cnt := restartOff(c, page, j), restartCnt(c, page, j)
	kl := int(le.Uint16(page[off+1:]))
	rk := page[off+5 : off+5+kl]
	voff := segEntryVOff(page, off, true)
	next := off + 5 + kl
	cmp, _ := compareLCP(rk, key)
	if cmp == 0 {
		return page[voff:segValBound(c, page, next, cnt-1, j)], true
	}
	if cmp > 0 {
		return nil, false
	}
	buf := append((*kb)[:0], rk...)
	for i := 1; i < cnt; i++ {
		s := int(le.Uint16(page[next+1:]))
		u := int(le.Uint16(page[next+3:]))
		vo := int(le.Uint16(page[next+5:]))
		uns := page[next+7 : next+7+u]
		nx := next + 7 + u
		rem := cnt - 1 - i
		buf = append(buf[:s], uns...)
		cc := bytes.Compare(buf, key)
		if cc == 0 {
			*kb = buf
			return page[vo:segValBound(c, page, nx, rem, j)], true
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
func (l LeafSegregated) DecodeAll(c *Config, page []byte, kb *[]byte, sink func(k, v []byte)) {
	nR := pageRestarts(page)
	buf := (*kb)[:0]
	for j := 0; j < nR; j++ {
		off, cnt := restartOff(c, page, j), restartCnt(c, page, j)
		kl := int(le.Uint16(page[off+1:]))
		voff := segEntryVOff(page, off, true)
		buf = append(buf[:0], page[off+5:off+5+kl]...)
		next := off + 5 + kl
		sink(buf, page[voff:segValBound(c, page, next, cnt-1, j)])
		for i := 1; i < cnt; i++ {
			s := int(le.Uint16(page[next+1:]))
			u := int(le.Uint16(page[next+3:]))
			vo := int(le.Uint16(page[next+5:]))
			buf = append(buf[:s], page[next+7:next+7+u]...)
			next = next + 7 + u
			sink(buf, page[vo:segValBound(c, page, next, cnt-1-i, j)])
		}
	}
	*kb = buf
}

// segWriteRestart / segWriteDelta encode key-region entries into dst,
// returning the encoded size.
func segWriteRestart(dst []byte, key []byte, voff int) int {
	dst[0] = 1
	le.PutUint16(dst[1:], uint16(len(key)))
	le.PutUint16(dst[3:], uint16(voff))
	copy(dst[5:], key)
	return 5 + len(key)
}

func segWriteDelta(dst []byte, s int, uns []byte, voff int) int {
	dst[0] = 0
	le.PutUint16(dst[1:], uint16(s))
	le.PutUint16(dst[3:], uint16(len(uns)))
	le.PutUint16(dst[5:], uint16(voff))
	copy(dst[7:], uns)
	return 7 + len(uns)
}

// patchVOffs rewrites every entry's VOff through fn, which receives the
// entry's page-wide index — patching decisions by entry order, never by
// value address.
func patchVOffs(c *Config, p []byte, fn func(idx, v int) int) {
	nR := pageRestarts(p)
	gi := 0
	for j := 0; j < nR; j++ {
		off := restartOff(c, p, j)
		cnt := restartCnt(c, p, j)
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
func groupIndexBase(c *Config, p []byte, j int) int {
	base := 0
	for g := 0; g < j; g++ {
		base += restartCnt(c, p, g)
	}
	return base
}

// segCursor walks one group of a segregated page's key region, maintaining
// the full key in sc.key.
type segCursor struct {
	c          *Config
	p          []byte
	sc         *Scratch
	off, end   int
	idx        int
	s, u, voff int
}

func (cu *segCursor) startGroup(j int) {
	cu.off = restartOff(cu.c, cu.p, j)
	kl := int(le.Uint16(cu.p[cu.off+1:]))
	cu.voff = int(le.Uint16(cu.p[cu.off+3:]))
	cu.s, cu.u = 0, kl
	cu.end = cu.off + 5 + kl
	cu.idx = 0
	cu.sc.key = append(cu.sc.key[:0], cu.p[cu.off+5:cu.off+5+kl]...)
}

func (cu *segCursor) next() {
	cu.off = cu.end
	cu.s = int(le.Uint16(cu.p[cu.off+1:]))
	cu.u = int(le.Uint16(cu.p[cu.off+3:]))
	cu.voff = int(le.Uint16(cu.p[cu.off+5:]))
	cu.end = cu.off + 7 + cu.u
	cu.idx++
	cu.sc.key = append(cu.sc.key[:cu.s], cu.p[cu.off+7:cu.off+7+cu.u]...)
}

func (cu *segCursor) uns() []byte { return cu.p[cu.off+7 : cu.off+7+cu.u] }

// vlenAt computes the value length of the entry at cursor position cu
// within group j of cnt entries: the next entry's VOff in page order
// bounds it.
func segVlenAt(c *Config, p []byte, cu *segCursor, j, cnt int) int {
	if cu.idx < cnt-1 {
		return int(le.Uint16(p[cu.end+5:])) - cu.voff // next is a delta
	}
	if j+1 < pageRestarts(p) {
		no := restartOff(c, p, j+1)
		return int(le.Uint16(p[no+3:])) - cu.voff // next group's restart
	}
	return segVregEnd(c, p) - cu.voff
}

// openValueHole shifts [vbase, voffAt) down by len(val), writes val into
// the hole at voffAt-len(val), and lowers the stored value-region base.
// VOff patching is the caller's job, done before the key-region splice.
func segOpenValueHole(page, val []byte, voffAt, vb int) {
	vlen := len(val)
	copy(page[vb-vlen:voffAt-vlen], page[vb:voffAt])
	copy(page[voffAt-vlen:], val)
	putVBase(page, vb-vlen)
}

// Delete splices key out; returns false when key is absent.
func (l LeafSegregated) Delete(c *Config, page []byte, sc *Scratch, key []byte) bool {
	sc.ensure(c)
	j := phase1(page, key, func(g int) []byte {
		return segRestartKey(page, restartOff(c, page, g))
	})
	if j < 0 {
		return false
	}
	ce := c.contentEnd()
	dataEnd := pageDataEnd(page)
	nR := pageRestarts(page)
	cnt := restartCnt(c, page, j)
	vb := vbase(page)
	cu := segCursor{c: c, p: page, sc: sc}
	cu.startGroup(j)
	for !bytes.Equal(sc.key, key) {
		if cu.idx == cnt-1 || bytes.Compare(sc.key, key) > 0 {
			return false
		}
		cu.next()
	}
	voffDel := cu.voff
	giDel := groupIndexBase(c, page, j) + cu.idx
	vlen := segVlenAt(c, page, &cu, j, cnt)
	slotRemoved := false

	// Key region.
	switch {
	case cu.idx == 0 && cnt == 1:
		sz := cu.end - cu.off
		shiftData(c, page, cu.end, dataEnd, -sz, j+1)
		removeGroupSlot(c, page, j)
		putHeader(page, pageCount(page)-1, nR-1, dataEnd-sz)
		slotRemoved = true
		nR--
		if nR == 0 {
			// Emptied page: VBase is meaningless at Count == 0, and the
			// value-region end (contentEnd) exceeds u16 at 64 KiB pages
			// without checksums — store 0 by convention.
			putVBase(page, 0)
			return true
		}

	case cu.idx == 0:
		// Promote the successor; later deltas reference its unchanged key.
		// Always shrinks: the restart form of the successor costs
		// 5+kl_succ against the removed 5+kl_del + 7+u_succ, a delta of
		// s_succ - kl_del - 7 <= -7 — no fit check needed.
		start := cu.off
		cu.next()
		nb := append(sc.nb[:0], sc.tmp[:segWriteRestart(sc.tmp, sc.key, cu.voff)]...)
		delta := len(nb) - (cu.end - start)
		shiftData(c, page, cu.end, dataEnd, delta, j+1)
		copy(page[start:], nb)
		bumpRestartCnt(c, page, j, -1)
		putHeader(page, pageCount(page)-1, nR, dataEnd+delta)
		sc.nb = nb[:0]

	case cu.idx == cnt-1:
		sz := cu.end - cu.off
		shiftData(c, page, cu.end, dataEnd, -sz, j+1)
		bumpRestartCnt(c, page, j, -1)
		putHeader(page, pageCount(page)-1, nR, dataEnd-sz)

	default:
		start := cu.off
		sDel := cu.s
		sc.del = append(sc.del[:0], sc.key...)
		cu.next()
		sN := min(sDel, cu.s)
		sc.uns = append(sc.uns[:0], sc.del[sN:cu.s]...)
		sc.uns = append(sc.uns, cu.uns()...)
		nb := append(sc.nb[:0], sc.tmp[:segWriteDelta(sc.tmp, sN, sc.uns, cu.voff)]...)
		delta := len(nb) - (cu.end - start)
		if dataEnd+delta > vb {
			return false
		}
		shiftData(c, page, cu.end, dataEnd, delta, j+1)
		copy(page[start:], nb)
		bumpRestartCnt(c, page, j, -1)
		putHeader(page, pageCount(page)-1, nR, dataEnd+delta)
		sc.nb = nb[:0]
	}

	// Value region: close the hole, then absorb the freed table slot.
	// Post-splice, survivors at walk index < giDel are the entries whose
	// values sat below the hole.
	copy(page[vb+vlen:voffDel+vlen], page[vb:voffDel])
	addAll := 0
	if slotRemoved {
		copy(page[vb+vlen+restartSize:ce-restartSize*nR], page[vb+vlen:ce-restartSize*(nR+1)])
		addAll = restartSize
	}
	patchVOffs(c, page, func(idx, v int) int {
		if idx < giDel {
			return v + vlen + addAll
		}
		return v + addAll
	})
	putVBase(page, vb+vlen+addAll)
	return true
}

// Insert splices e into its sorted position; returns false (page
// unchanged) when it does not fit. e.Key must be absent. Suffix bounds
// widen on success and never narrow.
func (l LeafSegregated) Insert(c *Config, page []byte, sc *Scratch, e Entry) bool {
	sc.ensure(c)
	if pageRestarts(page) == 0 {
		// First entry of a fresh page.
		return l.Build(c, page, []Entry{e}) == 1
	}
	if 5+len(e.Key)+len(e.Val)+restartSize > c.contentEnd()-c.contentStart() {
		// Larger than an empty page can hold; encoding it into scratch
		// would overrun before any fit check ran.
		return false
	}
	dataEnd := pageDataEnd(page)
	nR := pageRestarts(page)
	vb := vbase(page)
	j := phase1(page, e.Key, func(g int) []byte {
		return segRestartKey(page, restartOff(c, page, g))
	})
	if restartCnt(c, page, max(j, 0)) >= groupCap(c) {
		// The receiving group is at cap: one more bump risks the u8
		// count's wire bound. Re-group the whole page instead.
		return rebuildWithInsert(c, l, page, sc, e)
	}
	vlen := len(e.Val)

	if j < 0 {
		// New head of group 0: e becomes the restart, the old restart
		// demotes; its value address is the insertion point, so no older
		// value sits below the hole and nothing needs patching.
		start := restartOff(c, page, 0)
		cu := segCursor{c: c, p: page, sc: sc}
		cu.startGroup(0)
		voffAt := cu.voff
		sc.del = append(sc.del[:0], sc.key...)
		nb := append(sc.nb[:0], sc.tmp[:segWriteRestart(sc.tmp, e.Key, voffAt-vlen)]...)
		s1 := lcp(e.Key, sc.del)
		nb = append(nb, sc.tmp[:segWriteDelta(sc.tmp, s1, sc.del[s1:], voffAt)]...)
		delta := len(nb) - (cu.end - start)
		if dataEnd+delta+vlen > vb {
			return false
		}
		// The new entry is index 0: no older entry sits below the hole, so
		// nothing patches.
		shiftData(c, page, cu.end, dataEnd, delta, 1)
		copy(page[start:], nb)
		bumpRestartCnt(c, page, 0, 1)
		putHeader(page, pageCount(page)+1, nR, dataEnd+delta)
		sc.nb = nb[:0]
		segOpenValueHole(page, e.Val, voffAt, vb)
		widenSuffixBoundsKey(c, page, e.Key)
		return true
	}

	cnt := restartCnt(c, page, j)
	cu := segCursor{c: c, p: page, sc: sc}
	cu.startGroup(j)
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
	// Value insertion point: the next entry's value address, page-wide.
	insIdx := cu.idx // predecessor's index within the group
	voffAt := segVregEnd(c, page)
	if cu.idx < cnt-1 {
		voffAt = int(le.Uint16(page[cu.end+5:]))
	} else if j+1 < nR {
		no := restartOff(c, page, j+1)
		voffAt = int(le.Uint16(page[no+3:]))
	}
	s := lcp(sc.key, e.Key)
	// New entry carries its final VOff; older values below the hole are
	// patched before the key splice, so the walk sees only old entries.
	nb := append(sc.nb[:0], sc.tmp[:segWriteDelta(sc.tmp, s, e.Key[s:], voffAt-vlen)]...)
	spliceEnd := cu.end
	delta := len(nb)
	if cu.idx < cnt-1 {
		cu.next()
		sc.succ = append(sc.succ[:0], sc.key...)
		sN := lcp(e.Key, sc.succ)
		// The successor's own value does not move (it sits at voffAt).
		nb = append(nb, sc.tmp[:segWriteDelta(sc.tmp, sN, sc.succ[sN:], cu.voff)]...)
		delta = len(nb) - (cu.end - spliceEnd)
		spliceEnd = cu.end
	}
	if dataEnd+delta+vlen > vb {
		return false
	}
	// Pre-insert entries below the insertion index sit below the hole.
	giNew := groupIndexBase(c, page, j) + insIdx + 1
	patchVOffs(c, page, func(idx, v int) int {
		if idx < giNew {
			return v - vlen
		}
		return v
	})
	start := spliceEnd - (len(nb) - delta)
	shiftData(c, page, spliceEnd, dataEnd, delta, j+1)
	copy(page[start:], nb)
	bumpRestartCnt(c, page, j, 1)
	putHeader(page, pageCount(page)+1, nR, dataEnd+delta)
	sc.nb = nb[:0]
	segOpenValueHole(page, e.Val, voffAt, vb)
	widenSuffixBoundsKey(c, page, e.Key)
	return true
}
