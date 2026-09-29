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
// Overflow forms ride the flags byte: a value extent stores its 16-byte
// reference in place of the value (VL = 16); an overflow key stores its
// resident first T bytes as the key, followed by the 12-byte key-extent
// reference, then the value bytes. Overflow-key entries are always the
// restart entry of a group of one — deltas never share bytes with or
// against a key whose bytes are not page-resident.
//
// The layout suits write-heavy trees: a splice touches one region and
// nothing else moves.
type LeafInterleaved struct{}

func (LeafInterleaved) Type() byte { return PageLeafInterleaved }

// residentLen is the on-page key length: the full key, or the resident
// cut for overflow keys.
func residentLen(c *Config, e Entry) int {
	if e.KeyExt != nil {
		return min(len(e.Key), c.inlineT())
	}
	return len(e.Key)
}

// storedValLen is the on-page value-field length.
func storedValLen(e Entry) int {
	if e.ValExt != nil {
		return valExtSize
	}
	return len(e.Val)
}

func ivlRestartSize(c *Config, e Entry) int {
	sz := 7 + residentLen(c, e) + storedValLen(e)
	if e.KeyExt != nil {
		sz += keyExtSize
	}
	return sz
}

func ivlDeltaSize(u int, e Entry) int { return 9 + u + storedValLen(e) }

// widenSuffixBoundsEntry widens with the entry's suffix region. A
// resident-only overflow key (its full form truncated to T) cannot name
// its suffix — the suffix may live in the extent — so it widens to the
// full interval: maximally conservative, never wrong.
func widenSuffixBoundsEntry(c *Config, page []byte, e Entry) {
	if c.SuffixWidth == 0 {
		return
	}
	if e.KeyExt != nil && len(e.Key) <= c.inlineT() {
		var lo, hi [boundLen]byte
		for i := range hi {
			hi[i] = 0xff
		}
		widenSuffixBounds(page, &lo)
		widenSuffixBounds(page, &hi)
		return
	}
	widenSuffixBoundsKey(c, page, e.Key)
}

// Build fills page with as many entries as fit and returns how many it
// consumed. Suffix bounds, when declared, are recomputed exactly.
func (l LeafInterleaved) Build(c *Config, page []byte, es []Entry) int {
	return l.build(c, page, es, nil)
}

// Fit is Build's dry run: how many of es fit one page, sized by the
// same loop, no page written. lcps is AdjacentLCPs(es) or nil.
func (l LeafInterleaved) Fit(c *Config, es []Entry, lcps []int) int {
	return l.build(c, nil, es, lcps)
}

// build is the one sizing loop behind Build and Fit: page nil sizes
// only. lcps, when given, supplies lcp(es[i-1].Key, es[i].Key) at i
// (index 0 unused) so a caller fitting many suffixes of one set pays
// the prefix comparisons once.
func (l LeafInterleaved) build(c *Config, page []byte, es []Entry, lcps []int) int {
	if page != nil {
		clear(page[:c.PageSize])
		putPageType(page, l.Type())
		if c.SuffixWidth > 0 {
			resetSuffixBounds(page)
		}
	}
	ce := c.contentEnd()
	de := c.contentStart()
	nR, count, groupCnt := 0, 0, 0
	var prev []byte
	for i, e := range es {
		restart := groupCnt == 0 || groupCnt == c.GroupTarget || e.KeyExt != nil
		var s, u, sz int
		if restart {
			sz = ivlRestartSize(c, e)
		} else {
			if lcps != nil {
				s = lcps[i]
			} else {
				s = lcp(prev, e.Key)
			}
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
			if page != nil {
				putRestart(c, page, nR, de, 1)
				ivlPutRestart(c, page[de:], e)
			}
			nR++
			groupCnt = 0
		} else if page != nil {
			bumpRestartCnt(c, page, nR-1, 1)
			ivlPutDelta(page[de:], s, e.Key[s:], e)
		}
		de += sz
		if page != nil {
			widenSuffixBoundsEntry(c, page, e)
		}
		if e.KeyExt != nil {
			groupCnt = c.GroupTarget // the singleton closes; the next entry restarts
		} else {
			groupCnt++
		}
		count++
		prev = e.Key
	}
	if page != nil {
		putHeader(page, count, nR, de)
	}
	return count
}

// ivlPutRestart encodes e's restart form at dst, returning its size.
func ivlPutRestart(c *Config, dst []byte, e Entry) int {
	flags := byte(entryRestart)
	kl := residentLen(c, e)
	vl := storedValLen(e)
	if e.ValExt != nil {
		flags |= entryValExt
	}
	if e.KeyExt != nil {
		flags |= entryKeyExt
	}
	dst[0] = flags
	le.PutUint16(dst[1:], uint16(kl))
	le.PutUint32(dst[3:], uint32(vl))
	copy(dst[7:], e.Key[:kl])
	off := 7 + kl
	if e.KeyExt != nil {
		putKeyExt(dst[off:], *e.KeyExt)
		off += keyExtSize
	}
	if e.ValExt != nil {
		putValExt(dst[off:], *e.ValExt)
	} else {
		copy(dst[off:], e.Val)
	}
	return off + vl
}

// ivlPutDelta encodes e's delta form (inline key) at dst.
func ivlPutDelta(dst []byte, s int, uns []byte, e Entry) int {
	flags := byte(0)
	vl := storedValLen(e)
	if e.ValExt != nil {
		flags |= entryValExt
	}
	dst[0] = flags
	le.PutUint16(dst[1:], uint16(s))
	le.PutUint16(dst[3:], uint16(len(uns)))
	le.PutUint32(dst[5:], uint32(vl))
	copy(dst[9:], uns)
	off := 9 + len(uns)
	if e.ValExt != nil {
		putValExt(dst[off:], *e.ValExt)
	} else {
		copy(dst[off:], e.Val)
	}
	return off + vl
}

// ivlRestartView decodes the restart entry at off into an Entry view
// (slices borrow the page) plus the next-entry offset.
func ivlRestartView(p []byte, off int) (e Entry, next int) {
	flags := p[off]
	kl := int(le.Uint16(p[off+1:]))
	vl := int(le.Uint32(p[off+3:]))
	pos := off + 7
	e.Key = p[pos : pos+kl]
	pos += kl
	if flags&entryKeyExt != 0 {
		ke := getKeyExt(p[pos:])
		e.KeyExt = &ke
		pos += keyExtSize
	}
	if flags&entryValExt != 0 {
		ve := getValExt(p[pos:])
		e.ValExt = &ve
	} else {
		e.Val = p[pos : pos+vl]
	}
	return e, pos + vl
}

// ivlDeltaView decodes the delta entry at off: shared length, unshared
// bytes, the value view, and the next offset.
func ivlDeltaView(p []byte, off int) (s int, uns []byte, val []byte, ve *ExtentRef, next int) {
	flags := p[off]
	s = int(le.Uint16(p[off+1:]))
	u := int(le.Uint16(p[off+3:]))
	vl := int(le.Uint32(p[off+5:]))
	uns = p[off+9 : off+9+u]
	pos := off + 9 + u
	if flags&entryValExt != 0 {
		r := getValExt(p[pos:])
		ve = &r
	} else {
		val = p[pos : pos+vl]
	}
	return s, uns, val, ve, pos + vl
}

// ivlCmpRestart orders group j's restart key against a full probe key.
func ivlCmpRestart(p []byte, off int, key []byte, tc TailCompare) int {
	flags := p[off]
	kl := int(le.Uint16(p[off+1:]))
	rk := p[off+7 : off+7+kl]
	if flags&entryKeyExt != 0 {
		return cmpOvf(rk, getKeyExt(p[off+7+kl:]), key, tc)
	}
	return bytes.Compare(rk, key)
}

// Search returns the entry stored under key. The group scan is a
// skip-scan: predecessor-delta shared lengths against the running
// lcp(entry, key) decide order without comparing bytes when possible —
// reconstruction still runs (later deltas reference the running key),
// the saving is comparisons. Hand-flattened per the search profile
// (comparison work dominates; the view helpers do not inline here).
func (l LeafInterleaved) Search(c *Config, page []byte, key []byte, kb *[]byte, tc TailCompare) ([]byte, *ExtentRef, bool) {
	ce := c.contentEnd()
	lo, hi, j := 0, pageRestarts(page)-1, -1
	for lo <= hi {
		m := int(uint(lo+hi) >> 1)
		if ivlCmpRestart(page, int(le.Uint16(page[ce-restartSize*(m+1):])), key, tc) <= 0 {
			j = m
			lo = m + 1
		} else {
			hi = m - 1
		}
	}
	if j < 0 {
		return nil, nil, false
	}
	base := ce - restartSize*(j+1)
	off := int(le.Uint16(page[base:]))
	cnt := int(page[base+2])
	flags := page[off]
	kl := int(le.Uint16(page[off+1:]))
	vl := int(le.Uint32(page[off+3:]))
	rk := page[off+7 : off+7+kl]
	pos := off + 7 + kl
	// One pass yields both the restart's order and the scan's starting
	// lcp; overflow restarts route through the tail comparison instead.
	var cmp, l0 int
	if flags&entryKeyExt != 0 {
		cmp = cmpOvf(rk, getKeyExt(page[pos:]), key, tc)
	} else {
		cmp, l0 = compareLCP(rk, key)
	}
	if cmp == 0 {
		if flags&entryKeyExt != 0 {
			pos += keyExtSize
		}
		if flags&entryValExt != 0 {
			ve := getValExt(page[pos:])
			return nil, &ve, true
		}
		return page[pos : pos+vl], nil, true
	}
	if cmp > 0 || flags&entryKeyExt != 0 {
		// An overflow restart is a singleton: nothing follows it.
		return nil, nil, false
	}
	buf := append((*kb)[:0], rk...)
	next := pos + vl
	for i := 1; i < cnt; i++ {
		dflags := page[next]
		sh := int(le.Uint16(page[next+1:]))
		u := int(le.Uint16(page[next+3:]))
		dvl := int(le.Uint32(page[next+5:]))
		uns := page[next+9 : next+9+u]
		vpos := next + 9 + u
		nx := vpos + dvl
		switch {
		case sh > l0: // entry diverges where the predecessor did: entry < key
			buf = append(buf[:sh], uns...)
			next = nx
			continue
		case sh < l0: // entry's first unshared byte exceeds key's: entry > key
			*kb = buf
			return nil, nil, false
		}
		cc, li := compareLCP(uns, key[l0:])
		buf = append(buf[:sh], uns...)
		if cc == 0 {
			*kb = buf
			if dflags&entryValExt != 0 {
				ve := getValExt(page[vpos:])
				return nil, &ve, true
			}
			return page[vpos : vpos+dvl], nil, true
		}
		if cc > 0 {
			*kb = buf
			return nil, nil, false
		}
		l0 += li
		next = nx
	}
	*kb = buf
	return nil, nil, false
}

// DecodeAll walks every entry in order; views and ref pointers are
// valid only until the next sink call. Overflow keys surface resident
// bytes plus their reference. The loop is hand-flattened and mirrors
// ivlRestartView/ivlDeltaView — keep the offset arithmetic in sync
// (the round-trip tests pin the two against each other): this is the
// rebuild and scan workhorse, and per-entry helper calls measured as a
// parity regression against the spike.
func (l LeafInterleaved) DecodeAll(c *Config, page []byte, kb *[]byte, sink func(k, v []byte, ke *KeyExtentRef, ve *ExtentRef)) {
	nR := pageRestarts(page)
	buf := (*kb)[:0]
	for j := 0; j < nR; j++ {
		buf = ivlDecodeGroup(c, page, j, buf, sink)
	}
	*kb = buf
}

// ivlDecodeGroup is DecodeAll's per-group body, shared with the
// cursor's group-granular DecodeGroup — keep the offset arithmetic in
// sync with the view helpers (the round-trip tests pin them).
func ivlDecodeGroup(c *Config, page []byte, j int, buf []byte, sink func(k, v []byte, ke *KeyExtentRef, ve *ExtentRef)) []byte {
	ce := c.contentEnd()
	{
		base := ce - restartSize*(j+1)
		off := int(le.Uint16(page[base:]))
		cnt := int(page[base+2])
		flags := page[off]
		kl := int(le.Uint16(page[off+1:]))
		vl := int(le.Uint32(page[off+3:]))
		pos := off + 7
		buf = append(buf[:0], page[pos:pos+kl]...)
		pos += kl
		if flags&(entryKeyExt|entryValExt) == 0 {
			sink(buf, page[pos:pos+vl], nil, nil)
		} else {
			var ke *KeyExtentRef
			var ve *ExtentRef
			var val []byte
			if flags&entryKeyExt != 0 {
				keRef := getKeyExt(page[pos:])
				ke = &keRef
				pos += keyExtSize
			}
			if flags&entryValExt != 0 {
				veRef := getValExt(page[pos:])
				ve = &veRef
			} else {
				val = page[pos : pos+vl]
			}
			sink(buf, val, ke, ve)
		}
		next := pos + vl
		for i := 1; i < cnt; i++ {
			dflags := page[next]
			sh := int(le.Uint16(page[next+1:]))
			u := int(le.Uint16(page[next+3:]))
			dvl := int(le.Uint32(page[next+5:]))
			buf = append(buf[:sh], page[next+9:next+9+u]...)
			pos = next + 9 + u
			if dflags&entryValExt == 0 {
				sink(buf, page[pos:pos+dvl], nil, nil)
			} else {
				veRef := getValExt(page[pos:])
				sink(buf, nil, nil, &veRef)
			}
			next = pos + dvl
		}
	}
	return buf
}

// ivlCursor walks one group of an interleaved page, maintaining the full
// key in sc.key and the predecessor in sc.prev. It only walks inline-key
// groups; overflow singletons are handled at the restart.
type ivlCursor struct {
	c        *Config
	p        []byte
	sc       *Scratch
	off, end int // current entry byte range
	idx      int // index within group
	s, u, vl int
	valExt   bool
}

func (cu *ivlCursor) startGroup(j int) {
	cu.off = restartOff(cu.c, cu.p, j)
	kl := int(le.Uint16(cu.p[cu.off+1:]))
	cu.vl = int(le.Uint32(cu.p[cu.off+3:]))
	cu.s, cu.u = 0, kl
	cu.valExt = cu.p[cu.off]&entryValExt != 0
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
	cu.valExt = cu.p[cu.off]&entryValExt != 0
	cu.end = cu.off + 9 + cu.u + cu.vl
	cu.idx++
	cu.sc.key = append(cu.sc.key[:cu.s], cu.p[cu.off+9:cu.off+9+cu.u]...)
}

// val returns the raw stored value field (inline bytes or an encoded
// reference — re-encodes carry it verbatim with the valExt flag).
func (cu *ivlCursor) val() []byte {
	if cu.idx == 0 {
		return cu.p[cu.off+7+cu.u : cu.end]
	}
	return cu.p[cu.off+9+cu.u : cu.end]
}

// ivlWriteRestartRaw / ivlWriteDeltaRaw encode an inline-key entry whose
// value field is carried verbatim (valb may be inline bytes or an
// already-encoded reference; valExt sets the flag).
func ivlWriteRestartRaw(dst []byte, key, valb []byte, valExt bool) int {
	flags := byte(entryRestart)
	if valExt {
		flags |= entryValExt
	}
	dst[0] = flags
	le.PutUint16(dst[1:], uint16(len(key)))
	le.PutUint32(dst[3:], uint32(len(valb)))
	copy(dst[7:], key)
	copy(dst[7+len(key):], valb)
	return 7 + len(key) + len(valb)
}

func ivlWriteDeltaRaw(dst []byte, s int, uns, valb []byte, valExt bool) int {
	flags := byte(0)
	if valExt {
		flags |= entryValExt
	}
	dst[0] = flags
	le.PutUint16(dst[1:], uint16(s))
	le.PutUint16(dst[3:], uint16(len(uns)))
	le.PutUint32(dst[5:], uint32(len(valb)))
	copy(dst[9:], uns)
	copy(dst[9+len(uns):], valb)
	return 9 + len(uns) + len(valb)
}

// Delete splices the entry under key out, returning unreferenced extent
// references; false when absent.
func (l LeafInterleaved) Delete(c *Config, page []byte, sc *Scratch, key []byte, tc TailCompare) ([]ExtentRef, bool) {
	sc.ensure(c)
	j := phase1(page, func(g int) int {
		return ivlCmpRestart(page, restartOff(c, page, g), key, tc)
	})
	if j < 0 {
		return nil, false
	}
	ce := c.contentEnd()
	dataEnd := pageDataEnd(page)
	nR := pageRestarts(page)
	cnt := restartCnt(c, page, j)
	off := restartOff(c, page, j)
	if page[off]&entryKeyExt != 0 {
		// Overflow singleton: it matches iff the restart comparison ties
		// to zero; the group dies with it.
		if cnt != 1 {
			return nil, false // corrupt: a marked restart must be a singleton
		}
		if ivlCmpRestart(page, off, key, tc) != 0 {
			return nil, false
		}
		e, end := ivlRestartView(page, off)
		var freed []ExtentRef
		freed = append(freed, freedFromKeyExt(c, *e.KeyExt))
		if e.ValExt != nil {
			freed = append(freed, *e.ValExt)
		}
		sz := end - off
		shiftData(c, page, end, dataEnd, -sz, j+1)
		removeGroupSlot(c, page, j)
		putHeader(page, pageCount(page)-1, nR-1, dataEnd-sz)
		return freed, true
	}
	cu := ivlCursor{c: c, p: page, sc: sc}
	cu.startGroup(j)
	for !bytes.Equal(sc.key, key) {
		if cu.idx == cnt-1 || bytes.Compare(sc.key, key) > 0 {
			return nil, false
		}
		cu.next()
	}
	var freed []ExtentRef
	if cu.valExt {
		r := getValExt(cu.val())
		freed = append(freed, r)
	}

	switch {
	case cu.idx == 0 && cnt == 1:
		// The group dies with its only entry.
		sz := cu.end - cu.off
		shiftData(c, page, cu.end, dataEnd, -sz, j+1)
		removeGroupSlot(c, page, j)
		putHeader(page, pageCount(page)-1, nR-1, dataEnd-sz)
		return freed, true

	case cu.idx == 0:
		// The restart dies; the successor is promoted to restart. Later
		// predecessor deltas reference the promoted successor's unchanged
		// key; carry them verbatim.
		start := cu.off
		cu.next()
		sc.succ = append(sc.succ[:0], sc.key...)
		sc.val = append(sc.val[:0], cu.val()...)
		nb := append(sc.nb[:0], sc.tmp[:ivlWriteRestartRaw(sc.tmp, sc.succ, sc.val, cu.valExt)]...)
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
			return nil, false
		}
		shiftData(c, page, groupEnd, dataEnd, delta, j+1)
		copy(page[start:], nb)
		bumpRestartCnt(c, page, j, -1)
		putHeader(page, pageCount(page)-1, nR, dataEnd+delta)
		sc.nb = nb[:0]
		return freed, true

	case cu.idx == cnt-1:
		// A last entry has no successor. Pure removal.
		sz := cu.end - cu.off
		shiftData(c, page, cu.end, dataEnd, -sz, j+1)
		bumpRestartCnt(c, page, j, -1)
		putHeader(page, pageCount(page)-1, nR, dataEnd-sz)
		return freed, true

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
		nb := append(sc.nb[:0], sc.tmp[:ivlWriteDeltaRaw(sc.tmp, sN, sc.uns, cu.val(), cu.valExt)]...)
		delta := len(nb) - (cu.end - start)
		if dataEnd+delta > ce-restartSize*nR {
			return nil, false
		}
		shiftData(c, page, cu.end, dataEnd, delta, j+1)
		copy(page[start:], nb)
		bumpRestartCnt(c, page, j, -1)
		putHeader(page, pageCount(page)-1, nR, dataEnd+delta)
		sc.nb = nb[:0]
		return freed, true
	}
}

// encStoredVal returns e's stored value field bytes, encoding a
// reference through sc.val when needed.
func encStoredVal(sc *Scratch, e Entry) ([]byte, bool) {
	if e.ValExt != nil {
		sc.val = sc.val[:0]
		sc.val = append(sc.val, make([]byte, valExtSize)...)
		putValExt(sc.val, *e.ValExt)
		return sc.val, true
	}
	return e.Val, false
}

// Insert splices e into its sorted position; false (page unchanged) when
// it does not fit. e.Key must be absent and full-length. Suffix bounds
// widen on success and never narrow.
func (l LeafInterleaved) Insert(c *Config, page []byte, sc *Scratch, e Entry, tc TailCompare) bool {
	sc.ensure(c)
	if pageRestarts(page) == 0 {
		// First entry of a fresh page.
		return l.Build(c, page, []Entry{e}) == 1
	}
	ce := c.contentEnd()
	if ivlRestartSize(c, e)+restartSize > ce-c.contentStart() {
		// Larger than an empty page can hold; encoding it into scratch
		// would overrun before any fit check ran.
		return false
	}
	dataEnd := pageDataEnd(page)
	nR := pageRestarts(page)
	j := phase1(page, func(g int) int {
		return ivlCmpRestart(page, restartOff(c, page, g), e.Key, tc)
	})
	tbase := ce - restartSize*(max(j, 0)+1)
	if int(page[tbase+2]) >= groupCap(c) ||
		e.KeyExt != nil || page[int(le.Uint16(page[tbase:]))]&entryKeyExt != 0 {
		// The receiving group is at cap (one more bump risks the u8
		// count's wire bound), or overflow keys are involved (singletons
		// never share delta bytes): re-group the whole page instead.
		return rebuildWithInsert(c, l, page, sc, e, tc)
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
	valb, vx := encStoredVal(sc, e)
	nb := append(sc.nb[:0], sc.tmp[:ivlWriteDeltaRaw(sc.tmp, s, e.Key[s:], valb, vx)]...)
	spliceEnd := cu.end
	delta := len(nb)
	if cu.idx < cnt-1 {
		// The old successor re-encodes against e.Key.
		cu.next()
		sc.succ = append(sc.succ[:0], sc.key...)
		sN := lcp(e.Key, sc.succ)
		nb = append(nb, sc.tmp[:ivlWriteDeltaRaw(sc.tmp, sN, sc.succ[sN:], cu.val(), cu.valExt)]...)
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
	widenSuffixBoundsEntry(c, page, e)
	return true
}

// insertAtGroupHead makes e the new restart of group j; the old restart
// demotes to a delta. Later predecessor deltas reference the old
// restart's unchanged key. Both keys are inline (overflow routed to the
// rebuild path by the caller).
func (l LeafInterleaved) insertAtGroupHead(c *Config, page []byte, sc *Scratch, e Entry, j, dataEnd int) bool {
	ce := c.contentEnd()
	nR := pageRestarts(page)
	cnt := restartCnt(c, page, j)
	start := restartOff(c, page, j)
	cu := ivlCursor{c: c, p: page, sc: sc}
	cu.startGroup(j)
	sc.del = append(sc.del[:0], sc.key...) // old restart key
	oldVal := append(sc.succ[:0], cu.val()...)
	sc.succ = oldVal
	oldVX := cu.valExt

	valb, vx := encStoredVal(sc, e)
	nb := append(sc.nb[:0], sc.tmp[:ivlWriteRestartRaw(sc.tmp, e.Key, valb, vx)]...)
	s1 := lcp(e.Key, sc.del)
	nb = append(nb, sc.tmp[:ivlWriteDeltaRaw(sc.tmp, s1, sc.del[s1:], oldVal, oldVX)]...)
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
	widenSuffixBoundsEntry(c, page, e)
	return true
}
