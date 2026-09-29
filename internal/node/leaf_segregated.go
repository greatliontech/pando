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
// VOff is the absolute page offset of the entry's value-region content;
// its length is the next entry's VOff (content packs in entry order) or
// the value-region end. Any maintenance of value offsets decides which
// entries to adjust by entry order, never by comparing value addresses:
// zero-length values make adjacent entries share an address, and an
// address rule misclassifies the boundary entry.
//
// Overflow forms ride the flags byte. A value extent stores its 16-byte
// reference as the entry's value-region content. An overflow key stores
// its resident first T bytes in the key region and prepends the 12-byte
// key-extent reference to the entry's value-region content — reference
// placement in the value region keeps the search region pure key bytes;
// the reference is read only when a comparison ties through all resident
// bytes. Overflow-key entries are always the restart entry of a group of
// one.
type LeafSegregated struct{}

func (LeafSegregated) Type() byte { return PageLeafSegregated }

// segContentLen is the entry's value-region content length.
func segContentLen(e Entry) int {
	n := storedValLen(e)
	if e.KeyExt != nil {
		n += keyExtSize
	}
	return n
}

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

// valBound returns the end of the value-region content of the entry whose
// successor starts at nextOff — the successor's VOff in page order. rem is
// how many entries remain in the current group after the current one
// (zero means the successor, if any, is group j+1's restart); the last
// entry page-wide is bounded by the value-region end. O(1): only the j+1
// slot is consulted.
func segValBound(c *Config, p []byte, nextOff, rem, j int) int {
	if rem > 0 {
		return segEntryVOff(p, nextOff, false)
	}
	if j+1 < pageRestarts(p) {
		return segEntryVOff(p, restartOff(c, p, j+1), true)
	}
	return segVregEnd(c, p)
}

// segEntryAt decodes the value-region content [voff, bound) per flags
// into value / reference views.
func segEntryContent(p []byte, flags byte, voff, bound int) (val []byte, ke *KeyExtentRef, ve *ExtentRef) {
	pos := voff
	if flags&entryKeyExt != 0 {
		r := getKeyExt(p[pos:])
		ke = &r
		pos += keyExtSize
	}
	if flags&entryValExt != 0 {
		r := getValExt(p[pos:])
		ve = &r
	} else {
		val = p[pos:bound]
	}
	return val, ke, ve
}

// segCmpRestart orders group j's restart key (at off) against a full
// probe key, resolving overflow ties through the reference stored at the
// head of the entry's value-region content.
func segCmpRestart(c *Config, p []byte, off int, key []byte, tc TailCompare) int {
	flags := p[off]
	kl := int(le.Uint16(p[off+1:]))
	rk := p[off+5 : off+5+kl]
	if flags&entryKeyExt != 0 {
		voff := int(le.Uint16(p[off+3:]))
		return cmpOvf(rk, getKeyExt(p[voff:]), key, tc)
	}
	return bytes.Compare(rk, key)
}

// Fit is Build's dry run: how many of es fit one page, sized by the
// same greedy pass, no page written. lcps is AdjacentLCPs(es) or nil.
func (l LeafSegregated) Fit(c *Config, es []Entry, lcps []int) int {
	count, _, _ := segFit(c, es, lcps)
	return count
}

// segFit is the greedy fit pass behind Build and Fit: key-region bytes
// + content bytes + table against the page. lcps, when given, supplies
// lcp(es[i-1].Key, es[i].Key) at i (index 0 unused) so a caller
// fitting many suffixes of one set pays the prefix comparisons once.
func segFit(c *Config, es []Entry, lcps []int) (count, nR, valBytes int) {
	ce := c.contentEnd()
	cs := c.contentStart()
	keyBytes, groupCnt := 0, 0
	var prev []byte
	for i, e := range es {
		restart := groupCnt == 0 || groupCnt == c.GroupTarget || e.KeyExt != nil
		var ksz int
		if restart {
			ksz = 5 + residentLen(c, e)
		} else if lcps != nil {
			ksz = 7 + len(e.Key) - lcps[i]
		} else {
			ksz = 7 + len(e.Key) - lcp(prev, e.Key)
		}
		table := restartSize * nR
		if restart {
			table += restartSize
		}
		if cs+keyBytes+ksz+valBytes+segContentLen(e)+table > ce {
			break
		}
		keyBytes += ksz
		valBytes += segContentLen(e)
		if restart {
			nR++
			groupCnt = 0
		}
		if e.KeyExt != nil {
			groupCnt = c.GroupTarget
		} else {
			groupCnt++
		}
		count++
		prev = e.Key
	}
	return count, nR, valBytes
}

// Build fills page with as many entries as fit and returns how many it
// consumed. Content ends exactly at the restart-table base. Suffix
// bounds, when declared, are recomputed exactly.
func (l LeafSegregated) Build(c *Config, page []byte, es []Entry) int {
	clear(page[:c.PageSize])
	putPageType(page, l.Type())
	if c.SuffixWidth > 0 {
		resetSuffixBounds(page)
	}
	ce := c.contentEnd()
	cs := c.contentStart()
	count, nR, valBytes := segFit(c, es, nil)
	// Pass 2: encode.
	de := cs
	voff := ce - restartSize*nR - valBytes
	vb := voff
	nR, groupCnt := 0, 0
	var prev []byte
	for _, e := range es[:count] {
		restart := groupCnt == 0 || groupCnt == c.GroupTarget || e.KeyExt != nil
		if restart {
			putRestart(c, page, nR, de, 1)
			nR++
			groupCnt = 0
			flags := byte(entryRestart)
			if e.ValExt != nil {
				flags |= entryValExt
			}
			if e.KeyExt != nil {
				flags |= entryKeyExt
			}
			kl := residentLen(c, e)
			page[de] = flags
			le.PutUint16(page[de+1:], uint16(kl))
			le.PutUint16(page[de+3:], uint16(voff))
			copy(page[de+5:], e.Key[:kl])
			de += 5 + kl
		} else {
			bumpRestartCnt(c, page, nR-1, 1)
			s := lcp(prev, e.Key)
			u := len(e.Key) - s
			flags := byte(0)
			if e.ValExt != nil {
				flags |= entryValExt
			}
			page[de] = flags
			le.PutUint16(page[de+1:], uint16(s))
			le.PutUint16(page[de+3:], uint16(u))
			le.PutUint16(page[de+5:], uint16(voff))
			copy(page[de+7:], e.Key[s:])
			de += 7 + u
		}
		if e.KeyExt != nil {
			putKeyExt(page[voff:], *e.KeyExt)
			voff += keyExtSize
		}
		if e.ValExt != nil {
			putValExt(page[voff:], *e.ValExt)
			voff += valExtSize
		} else {
			copy(page[voff:], e.Val)
			voff += len(e.Val)
		}
		widenSuffixBoundsEntry(c, page, e)
		if e.KeyExt != nil {
			groupCnt = c.GroupTarget
		} else {
			groupCnt++
		}
		prev = e.Key
	}
	putHeader(page, count, nR, de)
	putVBase(page, vb)
	return count
}

// Search returns the entry stored under key. The group scan is a
// skip-scan over the key region: shared lengths against the running
// lcp(entry, key) decide order without comparing bytes when possible.
// Hand-flattened per the search profile.
func (l LeafSegregated) Search(c *Config, page []byte, key []byte, kb *[]byte, tc TailCompare) ([]byte, *ExtentRef, bool) {
	ce := c.contentEnd()
	lo, hi, j := 0, pageRestarts(page)-1, -1
	for lo <= hi {
		m := int(uint(lo+hi) >> 1)
		if segCmpRestart(c, page, int(le.Uint16(page[ce-restartSize*(m+1):])), key, tc) <= 0 {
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
	voff := int(le.Uint16(page[off+3:]))
	rk := page[off+5 : off+5+kl]
	next := off + 5 + kl
	// One pass yields both the restart's order and the scan's starting
	// lcp; overflow restarts route through the tail comparison instead.
	var cmp, l0 int
	if flags&entryKeyExt != 0 {
		cmp = cmpOvf(rk, getKeyExt(page[voff:]), key, tc)
	} else {
		cmp, l0 = compareLCP(rk, key)
	}
	if cmp == 0 {
		bound := segValBound(c, page, next, cnt-1, j)
		val, _, ve := segEntryContent(page, flags, voff, bound)
		return val, ve, true
	}
	if cmp > 0 || flags&entryKeyExt != 0 {
		// An overflow restart is a singleton: nothing follows it.
		return nil, nil, false
	}
	buf := append((*kb)[:0], rk...)
	for i := 1; i < cnt; i++ {
		dflags := page[next]
		sh := int(le.Uint16(page[next+1:]))
		u := int(le.Uint16(page[next+3:]))
		vo := int(le.Uint16(page[next+5:]))
		uns := page[next+7 : next+7+u]
		nx := next + 7 + u
		switch {
		case sh > l0: // entry < key
			buf = append(buf[:sh], uns...)
			next = nx
			continue
		case sh < l0: // entry > key
			*kb = buf
			return nil, nil, false
		}
		cc, li := compareLCP(uns, key[l0:])
		buf = append(buf[:sh], uns...)
		if cc == 0 {
			*kb = buf
			bound := segValBound(c, page, nx, cnt-1-i, j)
			val, _, ve := segEntryContent(page, dflags, vo, bound)
			return val, ve, true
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

// DecodeAll walks every entry in order; the pointed-to Entry is reused —
// valid only until the next call. Overflow keys surface resident bytes
// plus their reference.
func (l LeafSegregated) DecodeAll(c *Config, page []byte, kb *[]byte, sink func(k, v []byte, ke *KeyExtentRef, ve *ExtentRef)) {
	nR := pageRestarts(page)
	buf := (*kb)[:0]
	for j := 0; j < nR; j++ {
		buf = segDecodeGroup(c, page, j, buf, sink)
	}
	*kb = buf
}

// segDecodeGroup is DecodeAll's per-group body, shared with the
// cursor's group-granular DecodeGroup.
func segDecodeGroup(c *Config, page []byte, j int, buf []byte, sink func(k, v []byte, ke *KeyExtentRef, ve *ExtentRef)) []byte {
	ce := c.contentEnd()
	nR := pageRestarts(page)
	vregEnd := ce - restartSize*nR
	{
		base := ce - restartSize*(j+1)
		off := int(le.Uint16(page[base:]))
		cnt := int(page[base+2])
		// The group's content ceiling: the next group's restart VOff, or
		// the value-region end for the last group.
		groupEnd := vregEnd
		if j+1 < nR {
			no := int(le.Uint16(page[base-restartSize:]))
			groupEnd = int(le.Uint16(page[no+3:]))
		}
		flags := page[off]
		kl := int(le.Uint16(page[off+1:]))
		voff := int(le.Uint16(page[off+3:]))
		buf = append(buf[:0], page[off+5:off+5+kl]...)
		next := off + 5 + kl
		// Lookahead bound: the successor delta's VOff, else the ceiling.
		bound := groupEnd
		if cnt > 1 {
			bound = int(le.Uint16(page[next+5:]))
		}
		if flags&(entryKeyExt|entryValExt) == 0 {
			sink(buf, page[voff:bound], nil, nil)
		} else {
			var ke *KeyExtentRef
			var ve *ExtentRef
			var val []byte
			pos := voff
			if flags&entryKeyExt != 0 {
				keRef := getKeyExt(page[pos:])
				ke = &keRef
				pos += keyExtSize
			}
			if flags&entryValExt != 0 {
				veRef := getValExt(page[pos:])
				ve = &veRef
			} else {
				val = page[pos:bound]
			}
			sink(buf, val, ke, ve)
		}
		for i := 1; i < cnt; i++ {
			dflags := page[next]
			sh := int(le.Uint16(page[next+1:]))
			u := int(le.Uint16(page[next+3:]))
			vo := int(le.Uint16(page[next+5:]))
			buf = append(buf[:sh], page[next+7:next+7+u]...)
			next = next + 7 + u
			dbound := groupEnd
			if i < cnt-1 {
				dbound = int(le.Uint16(page[next+5:]))
			}
			if dflags&entryValExt == 0 {
				sink(buf, page[vo:dbound], nil, nil)
			} else {
				veRef := getValExt(page[vo:])
				sink(buf, nil, nil, &veRef)
			}
		}
	}
	return buf
}

// segWriteRestartRaw / segWriteDeltaRaw encode inline-key key-region
// entries (flags carried explicitly for value-extent preservation).
func segWriteRestartRaw(dst []byte, key []byte, voff int, valExt bool) int {
	flags := byte(entryRestart)
	if valExt {
		flags |= entryValExt
	}
	dst[0] = flags
	le.PutUint16(dst[1:], uint16(len(key)))
	le.PutUint16(dst[3:], uint16(voff))
	copy(dst[5:], key)
	return 5 + len(key)
}

func segWriteDeltaRaw(dst []byte, s int, uns []byte, voff int, valExt bool) int {
	flags := byte(0)
	if valExt {
		flags |= entryValExt
	}
	dst[0] = flags
	le.PutUint16(dst[1:], uint16(s))
	le.PutUint16(dst[3:], uint16(len(uns)))
	le.PutUint16(dst[5:], uint16(voff))
	copy(dst[7:], uns)
	return 7 + len(uns)
}

// patchVOffs adds deltaBelow to the VOff of every entry whose page-wide
// index is < belowIdx and deltaRest to the others — patching decisions
// by entry order, never by value address. Every caller's patch has
// exactly this two-band shape; plain integers keep the per-entry loop
// free of indirect calls.
func patchVOffs(c *Config, p []byte, belowIdx, deltaBelow, deltaRest int) {
	ce := c.contentEnd()
	nR := pageRestarts(p)
	gi := 0
	for j := 0; j < nR; j++ {
		base := ce - restartSize*(j+1)
		off := int(le.Uint16(p[base:]))
		cnt := int(p[base+2])
		kl := int(le.Uint16(p[off+1:]))
		d := deltaRest
		if gi < belowIdx {
			d = deltaBelow
		}
		le.PutUint16(p[off+3:], uint16(int(le.Uint16(p[off+3:]))+d))
		gi++
		off += 5 + kl
		for i := 1; i < cnt; i++ {
			u := int(le.Uint16(p[off+3:]))
			d = deltaRest
			if gi < belowIdx {
				d = deltaBelow
			}
			le.PutUint16(p[off+5:], uint16(int(le.Uint16(p[off+5:]))+d))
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

// segCursor walks one group of a segregated page's key region,
// maintaining the full key in sc.key. Only inline-key groups are walked;
// overflow singletons are handled at the restart.
type segCursor struct {
	c          *Config
	p          []byte
	sc         *Scratch
	off, end   int
	idx        int
	s, u, voff int
	valExt     bool
}

func (cu *segCursor) startGroup(j int) {
	cu.off = restartOff(cu.c, cu.p, j)
	kl := int(le.Uint16(cu.p[cu.off+1:]))
	cu.voff = int(le.Uint16(cu.p[cu.off+3:]))
	cu.s, cu.u = 0, kl
	cu.valExt = cu.p[cu.off]&entryValExt != 0
	cu.end = cu.off + 5 + kl
	cu.idx = 0
	cu.sc.key = append(cu.sc.key[:0], cu.p[cu.off+5:cu.off+5+kl]...)
}

func (cu *segCursor) next() {
	cu.off = cu.end
	cu.s = int(le.Uint16(cu.p[cu.off+1:]))
	cu.u = int(le.Uint16(cu.p[cu.off+3:]))
	cu.voff = int(le.Uint16(cu.p[cu.off+5:]))
	cu.valExt = cu.p[cu.off]&entryValExt != 0
	cu.end = cu.off + 7 + cu.u
	cu.idx++
	cu.sc.key = append(cu.sc.key[:cu.s], cu.p[cu.off+7:cu.off+7+cu.u]...)
}

func (cu *segCursor) uns() []byte { return cu.p[cu.off+7 : cu.off+7+cu.u] }

// segVlenAt computes the value-region content length of the entry at
// cursor position cu within group j of cnt entries.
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

// segOpenValueHole shifts [vbase, voffAt) down by len(content), writes
// content into the hole at voffAt-len(content), and lowers the stored
// value-region base. VOff patching is the caller's job, done before the
// key-region splice.
func segOpenValueHole(page, content []byte, voffAt, vb int) {
	n := len(content)
	copy(page[vb-n:voffAt-n], page[vb:voffAt])
	copy(page[voffAt-n:], content)
	putVBase(page, vb-n)
}

// Delete splices the entry under key out, returning unreferenced extent
// references; false when absent.
func (l LeafSegregated) Delete(c *Config, page []byte, sc *Scratch, key []byte, tc TailCompare) ([]ExtentRef, bool) {
	sc.ensure(c)
	j := phase1(page, func(g int) int {
		return segCmpRestart(c, page, restartOff(c, page, g), key, tc)
	})
	if j < 0 {
		return nil, false
	}
	ce := c.contentEnd()
	dataEnd := pageDataEnd(page)
	nR := pageRestarts(page)
	cnt := restartCnt(c, page, j)
	vb := vbase(page)
	off := restartOff(c, page, j)

	if page[off]&entryKeyExt != 0 {
		// Overflow singleton: matches iff the restart comparison ties to
		// zero; the group dies with it.
		if cnt != 1 {
			return nil, false // corrupt: a marked restart must be a singleton
		}
		if segCmpRestart(c, page, off, key, tc) != 0 {
			return nil, false
		}
		kl := int(le.Uint16(page[off+1:]))
		voffDel := segEntryVOff(page, off, true)
		giDel := groupIndexBase(c, page, j)
		vlen := segVregEnd(c, page) - voffDel
		if j+1 < nR {
			vlen = segEntryVOff(page, restartOff(c, page, j+1), true) - voffDel
		}
		var freed []ExtentRef
		_, ke, ve := segEntryContent(page, page[off], voffDel, voffDel+vlen)
		if ke != nil {
			freed = append(freed, freedFromKeyExt(c, *ke))
		}
		if ve != nil {
			freed = append(freed, *ve)
		}
		sz := 5 + kl
		shiftData(c, page, off+sz, dataEnd, -sz, j+1)
		removeGroupSlot(c, page, j)
		putHeader(page, pageCount(page)-1, nR-1, dataEnd-sz)
		nR--
		if nR == 0 {
			putVBase(page, 0)
			return freed, true
		}
		copy(page[vb+vlen:voffDel+vlen], page[vb:voffDel])
		copy(page[vb+vlen+restartSize:ce-restartSize*nR], page[vb+vlen:ce-restartSize*(nR+1)])
		patchVOffs(c, page, giDel, vlen+restartSize, restartSize)
		putVBase(page, vb+vlen+restartSize)
		return freed, true
	}

	cu := segCursor{c: c, p: page, sc: sc}
	cu.startGroup(j)
	for !bytes.Equal(sc.key, key) {
		if cu.idx == cnt-1 || bytes.Compare(sc.key, key) > 0 {
			return nil, false
		}
		cu.next()
	}
	voffDel := cu.voff
	giDel := groupIndexBase(c, page, j) + cu.idx
	vlen := segVlenAt(c, page, &cu, j, cnt)
	var freed []ExtentRef
	if cu.valExt {
		r := getValExt(page[voffDel:])
		freed = append(freed, r)
	}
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
			return freed, true
		}

	case cu.idx == 0:
		// Promote the successor; later deltas reference its unchanged key.
		// Always shrinks: the restart form of the successor costs
		// 5+kl_succ against the removed 5+kl_del + 7+u_succ, a delta of
		// s_succ - kl_del - 7 <= -7 — no fit check needed.
		start := cu.off
		cu.next()
		nb := append(sc.nb[:0], sc.tmp[:segWriteRestartRaw(sc.tmp, sc.key, cu.voff, cu.valExt)]...)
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
		nb := append(sc.nb[:0], sc.tmp[:segWriteDeltaRaw(sc.tmp, sN, sc.uns, cu.voff, cu.valExt)]...)
		delta := len(nb) - (cu.end - start)
		if dataEnd+delta > vb {
			return nil, false
		}
		shiftData(c, page, cu.end, dataEnd, delta, j+1)
		copy(page[start:], nb)
		bumpRestartCnt(c, page, j, -1)
		putHeader(page, pageCount(page)-1, nR, dataEnd+delta)
		sc.nb = nb[:0]
	}

	// Value region: close the hole, then absorb the freed table slot.
	// Post-splice, survivors at walk index < giDel are the entries whose
	// content sat below the hole.
	copy(page[vb+vlen:voffDel+vlen], page[vb:voffDel])
	addAll := 0
	if slotRemoved {
		copy(page[vb+vlen+restartSize:ce-restartSize*nR], page[vb+vlen:ce-restartSize*(nR+1)])
		addAll = restartSize
	}
	patchVOffs(c, page, giDel, vlen+addAll, addAll)
	putVBase(page, vb+vlen+addAll)
	return freed, true
}

// segEncContent assembles e's value-region content into sc.val. Inline
// keys only: overflow inserts are routed to the rebuild path before any
// encoder runs.
func segEncContent(sc *Scratch, e Entry) []byte {
	sc.val = sc.val[:0]
	if e.ValExt != nil {
		sc.val = append(sc.val, make([]byte, valExtSize)...)
		putValExt(sc.val, *e.ValExt)
	} else {
		sc.val = append(sc.val, e.Val...)
	}
	return sc.val
}

// Insert splices e into its sorted position; false (page unchanged) when
// it does not fit. e.Key must be absent and full-length. Suffix bounds
// widen on success and never narrow.
func (l LeafSegregated) Insert(c *Config, page []byte, sc *Scratch, e Entry, tc TailCompare) bool {
	sc.ensure(c)
	if pageRestarts(page) == 0 {
		// First entry of a fresh page.
		return l.Build(c, page, []Entry{e}) == 1
	}
	if 5+residentLen(c, e)+segContentLen(e)+restartSize > c.contentEnd()-c.contentStart() {
		// Larger than an empty page can hold; encoding it into scratch
		// would overrun before any fit check ran.
		return false
	}
	dataEnd := pageDataEnd(page)
	nR := pageRestarts(page)
	vb := vbase(page)
	j := phase1(page, func(g int) int {
		return segCmpRestart(c, page, restartOff(c, page, g), e.Key, tc)
	})
	tbase := c.contentEnd() - restartSize*(max(j, 0)+1)
	if int(page[tbase+2]) >= groupCap(c) ||
		e.KeyExt != nil || page[int(le.Uint16(page[tbase:]))]&entryKeyExt != 0 {
		// The receiving group is at cap (one more bump risks the u8
		// count's wire bound), or overflow keys are involved (singletons
		// never share delta bytes): re-group the whole page instead.
		return rebuildWithInsert(c, l, page, sc, e, tc)
	}
	content := segEncContent(sc, e)
	vlen := len(content)

	if j < 0 {
		// New head of group 0: e becomes the restart, the old restart
		// demotes; its value address is the insertion point, so no older
		// content sits below the hole and nothing needs patching.
		start := restartOff(c, page, 0)
		cu := segCursor{c: c, p: page, sc: sc}
		cu.startGroup(0)
		voffAt := cu.voff
		sc.del = append(sc.del[:0], sc.key...)
		nb := append(sc.nb[:0], sc.tmp[:segWriteRestartRaw(sc.tmp, e.Key, voffAt-vlen, e.ValExt != nil)]...)
		s1 := lcp(e.Key, sc.del)
		nb = append(nb, sc.tmp[:segWriteDeltaRaw(sc.tmp, s1, sc.del[s1:], voffAt, cu.valExt)]...)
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
		segOpenValueHole(page, content, voffAt, vb)
		widenSuffixBoundsEntry(c, page, e)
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
	// New entry carries its final VOff; older content below the hole is
	// patched before the key splice, so the walk sees only old entries.
	nb := append(sc.nb[:0], sc.tmp[:segWriteDeltaRaw(sc.tmp, s, e.Key[s:], voffAt-vlen, e.ValExt != nil)]...)
	spliceEnd := cu.end
	delta := len(nb)
	if cu.idx < cnt-1 {
		cu.next()
		sc.succ = append(sc.succ[:0], sc.key...)
		sN := lcp(e.Key, sc.succ)
		// The successor's own content does not move (it sits at voffAt).
		nb = append(nb, sc.tmp[:segWriteDeltaRaw(sc.tmp, sN, sc.succ[sN:], cu.voff, cu.valExt)]...)
		delta = len(nb) - (cu.end - spliceEnd)
		spliceEnd = cu.end
	}
	if dataEnd+delta+vlen > vb {
		return false
	}
	// Pre-insert entries below the insertion index sit below the hole.
	giNew := groupIndexBase(c, page, j) + insIdx + 1
	patchVOffs(c, page, giNew, -vlen, 0)
	start := spliceEnd - (len(nb) - delta)
	shiftData(c, page, spliceEnd, dataEnd, delta, j+1)
	copy(page[start:], nb)
	bumpRestartCnt(c, page, j, 1)
	putHeader(page, pageCount(page)+1, nR, dataEnd+delta)
	sc.nb = nb[:0]
	segOpenValueHole(page, content, voffAt, vb)
	widenSuffixBoundsEntry(c, page, e)
	return true
}
