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

// errIvlEntry is the interleaved leaf's verdict on an entry whose
// header, key, value or reference does not lie inside the content, or
// whose delta shares more than its predecessor holds.
const (
	errIvlTable StructError = "type 0x1 page: restart table overruns the content"
	errIvlEntry StructError = "type 0x1 page: entry outside the content"
	errIvlGroup StructError = "type 0x1 page: group index past the restart table"
)

func (LeafInterleaved) Type() byte { return PageLeafInterleaved }

func ivlRestartSize(c *Config, e Entry) int {
	sz := 7 + residentLen(c, e) + storedValLen(e)
	if e.KeyExt != nil {
		sz += keyExtSize
	}
	return sz
}

func ivlDeltaSize(u int, e Entry) int { return 9 + u + storedValLen(e) }

// Build fills page with as many entries as fit and returns how many it
// consumed. Suffix bounds, when declared, are recomputed exactly.
func (l LeafInterleaved) Build(c *Config, page []byte, es []Entry) int {
	return l.build(c, page, es, nil, nil)
}

// Fit is Build's dry run: how many of es fit one page, sized by the
// same loop, no page written. lcps is AdjacentLCPs(es) or nil.
func (l LeafInterleaved) Fit(c *Config, es []Entry, lcps []int) int {
	return l.build(c, nil, es, lcps, nil)
}

// build is the one sizing loop behind Build, Fit, and BuildLeafGroups:
// page nil sizes only; groups non-nil overrides uniform c.GroupTarget with
// explicit per-group entry counts. lcps, when given, supplies
// lcp(es[i-1].Key, es[i].Key) at i (index 0 unused) so a caller fitting
// many suffixes of one set pays the prefix comparisons once.
func (l LeafInterleaved) build(c *Config, page []byte, es []Entry, lcps []int, groups []uint8) int {
	if page != nil {
		clear(page[:headerSize])
		putPageType(page, l.Type())
		if c.SuffixWidth > 0 {
			resetSuffixBounds(page)
		}
	}
	ce := c.contentEnd()
	de := c.contentStart()
	nR, count, groupCnt, extCnt := 0, 0, 0, 0
	target := c.GroupTarget
	var prev []byte
	for i, e := range es {
		restart := groupCnt == 0 || groupCnt == target || e.KeyExt != nil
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
			if groups != nil && nR < len(groups) && groups[nR] > 0 {
				target = int(groups[nR])
			} else {
				target = c.GroupTarget
			}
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
			groupCnt = target // the singleton closes; the next entry restarts
		} else {
			groupCnt++
		}
		extCnt += b2i(e.KeyExt != nil) + b2i(e.ValExt != nil)
		count++
		prev = e.Key
	}
	if page != nil {
		clear(page[de : ce-restartSize*nR])
		clear(page[ce:c.PageSize])
		putHeader(page, count, nR, de, extCnt)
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

// ivlCmpRestart orders the restart entry at off against a full probe
// key, bounding the entry to [lo, lim): ok=false when the entry does
// not lie there or carries a malformed overflow cut.
func ivlCmpRestart(c *Config, p []byte, off, lo, lim int, key []byte, tc TailCompare) (int, bool) {
	if !within(off, 7, lo, lim) {
		return 0, false
	}
	flags := p[off]
	if !validRestartFlags(flags) {
		return 0, false
	}
	kl := int(le.Uint16(p[off+1:]))
	if !within(off+7, kl, lo, lim) {
		return 0, false
	}
	rk := p[off+7 : off+7+kl]
	if flags&entryKeyExt != 0 {
		it := c.inlineT()
		if kl != it || off+7+kl+keyExtSize > lim {
			return 0, false
		}
		ke := getKeyExt(p[off+7+kl:])
		if ke.Len <= uint32(it) {
			return 0, false
		}
		return cmpOvf(rk, ke, key, tc), true
	}
	return bytes.Compare(rk, key), true
}

// Search returns the entry stored under key. The group scan is a
// zero-copy skip-scan: predecessor-delta shared lengths against the
// running lcp(entry, key) decide order without reconstructing keys into
// *kb (tracking curKeyLen := sh + u preserves structural sh > curKeyLen
// corruption checks), and sh == l0 compares the unshared suffix directly
// against key[l0:]. Hand-flattened per the search profile.
func (l LeafInterleaved) Search(c *Config, page []byte, key []byte, kb *[]byte, tc TailCompare) ([]byte, ExtentRef, bool, bool, error) {
	_ = kb
	nR, lim, ok := leafTable(c, page)
	if !ok {
		return nil, ExtentRef{}, false, false, errIvlTable
	}
	cs, ce := c.contentStart(), c.contentEnd()
	lo, hi, j := 0, nR-1, -1
	for lo <= hi {
		m := int(uint(lo+hi) >> 1)
		cc, ok := ivlCmpRestart(c, page, int(le.Uint16(page[ce-restartSize*(m+1):])), cs, lim, key, tc)
		if !ok {
			return nil, ExtentRef{}, false, false, errIvlEntry
		}
		if cc <= 0 {
			j = m
			lo = m + 1
		} else {
			hi = m - 1
		}
	}
	if j < 0 {
		return nil, ExtentRef{}, false, false, nil
	}
	base := ce - restartSize*(j+1)
	off := int(le.Uint16(page[base:]))
	cnt := int(page[base+2])
	content := page[:lim:lim] // as ivlDecodeGroup: the bounds cover the compiler's
	// The restart's fields are read again here, so they are bounded
	// again: the bytes may have changed since the search compared them.
	if cnt == 0 || !within(off, 7, cs, len(content)) {
		return nil, ExtentRef{}, false, false, errIvlEntry
	}
	rh := content[off : off+7]
	flags := rh[0]
	kl := int(le.Uint16(rh[1:3]))
	vl := int(le.Uint32(rh[3:7]))
	if flags != entryRestart {
		if !validRestartFlags(flags) || (flags&entryKeyExt != 0 && cnt != 1) || (flags&entryValExt != 0 && vl != valExtSize) {
			return nil, ExtentRef{}, false, false, errIvlEntry
		}
	}
	if !within(off+7, kl, cs, len(content)) {
		return nil, ExtentRef{}, false, false, errIvlEntry
	}
	rk := content[off+7 : off+7+kl]
	pos := off + 7 + kl
	// One pass yields both the restart's order and the scan's starting
	// lcp; overflow restarts route through the tail comparison instead.
	var cmp, l0 int
	if flags&entryKeyExt != 0 {
		it := c.inlineT()
		if kl != it || pos+keyExtSize+vl > len(content) {
			return nil, ExtentRef{}, false, false, errIvlEntry
		}
		ke := getKeyExt(content[pos:])
		if ke.Len <= uint32(it) {
			return nil, ExtentRef{}, false, false, errIvlEntry
		}
		cmp = cmpOvf(rk, ke, key, tc)
	} else {
		cmp, l0 = compareLCP(rk, key)
	}
	if cmp == 0 {
		if flags&entryKeyExt != 0 {
			pos += keyExtSize
		}
		if flags&entryValExt != 0 {
			if pos+valExtSize > len(content) {
				return nil, ExtentRef{}, false, false, errIvlEntry
			}
			return nil, getValExt(content[pos:]), true, true, nil
		}
		if pos+vl > len(content) {
			return nil, ExtentRef{}, false, false, errIvlEntry
		}
		return content[pos : pos+vl], ExtentRef{}, false, true, nil
	}
	if cmp > 0 || flags&entryKeyExt != 0 {
		// An overflow restart is a singleton: nothing follows it.
		return nil, ExtentRef{}, false, false, nil
	}
	if pos+vl > len(content) {
		return nil, ExtentRef{}, false, false, errIvlEntry
	}
	curKeyLen := kl
	rem := content[pos+vl:]
	for i := 1; i < cnt; i++ {
		if len(rem) < 9 {
			return nil, ExtentRef{}, false, false, errIvlEntry
		}
		hdr := rem[:9]
		dflags := hdr[0]
		sh := int(le.Uint16(hdr[1:3]))
		u := int(le.Uint16(hdr[3:5]))
		dvl := int(le.Uint32(hdr[5:9]))
		if dflags != 0 && (dflags != entryValExt || dvl != valExtSize) {
			return nil, ExtentRef{}, false, false, errIvlEntry
		}
		voff := 9 + u
		end := voff + dvl
		if sh > curKeyLen || end > len(rem) {
			return nil, ExtentRef{}, false, false, errIvlEntry
		}
		switch {
		case sh > l0: // entry diverges where the predecessor did: entry < key
			curKeyLen = sh + u
			rem = rem[end:]
			continue
		case sh < l0: // entry's first unshared byte exceeds key's: entry > key
			return nil, ExtentRef{}, false, false, nil
		}
		cc, li := compareLCP(rem[9:voff], key[l0:])
		if cc == 0 {
			if dflags&entryValExt != 0 {
				return nil, getValExt(rem[voff:]), true, true, nil
			}
			return rem[voff:end], ExtentRef{}, false, true, nil
		}
		if cc > 0 {
			return nil, ExtentRef{}, false, false, nil
		}
		curKeyLen = sh + u
		l0 += li
		rem = rem[end:]
	}
	return nil, ExtentRef{}, false, false, nil
}

// DecodeAll walks every entry in order; views and ref pointers are
// valid only until the next sink call. Overflow keys surface resident
// bytes plus their reference. The loop is hand-flattened and mirrors
// ivlRestartView and the delta wire layout — keep the offset arithmetic in
// sync (the round-trip tests pin the two against each other): this is the
// rebuild and scan workhorse, and per-entry helper calls measured as a
// parity regression against the spike.
func (l LeafInterleaved) DecodeAll(c *Config, page []byte, kb *[]byte, sink func(k, v []byte, ke *KeyExtentRef, ve *ExtentRef)) error {
	nR, lim, ok := leafTable(c, page)
	if !ok {
		return errIvlTable
	}
	buf := (*kb)[:0]
	var err error
	for j := 0; j < nR; j++ {
		if buf, err = ivlDecodeGroup(c, page, j, lim, buf, sink); err != nil {
			break
		}
	}
	*kb = buf
	return err
}

// ivlDecodeGroup is DecodeAll's per-group body, shared with the
// cursor's group-granular DecodeGroup — keep the offset arithmetic in
// sync with the view helpers (the round-trip tests pin them). lim is
// the content limit leafTable established; every entry field read
// from the page is bounded against it before it is indexed by.
func ivlDecodeGroup(c *Config, page []byte, j, lim int, buf []byte, sink func(k, v []byte, ke *KeyExtentRef, ve *ExtentRef)) ([]byte, error) {
	cs, ce := c.contentStart(), c.contentEnd()
	base := ce - restartSize*(j+1)
	off := int(le.Uint16(page[base:]))
	cnt := int(page[base+2])
	// The content below the table, resliced and capacity-capped: every
	// bound below is against its length, which lets the compiler drop
	// its own checks on the reads the bounds cover, and a bound missed
	// panics in the oracle instead of reading the table as content.
	content := page[:lim:lim]
	if cnt == 0 || !within(off, 7, cs, len(content)) {
		return buf, errIvlEntry
	}
	rh := content[off : off+7]
	flags := rh[0]
	kl := int(le.Uint16(rh[1:3]))
	vl := int(le.Uint32(rh[3:7]))
	if flags != entryRestart {
		if !validRestartFlags(flags) || (flags&entryKeyExt != 0 && cnt != 1) || (flags&entryValExt != 0 && vl != valExtSize) {
			return buf, errIvlEntry
		}
	}
	pos := off + 7
	if !within(pos, kl, cs, len(content)) {
		return buf, errIvlEntry
	}
	buf = append(buf[:0], content[pos:pos+kl]...)
	pos += kl
	if flags&(entryKeyExt|entryValExt) == 0 {
		if pos+vl > len(content) {
			return buf, errIvlEntry
		}
		sink(buf, content[pos:pos+vl], nil, nil)
	} else {
		var ke *KeyExtentRef
		var ve *ExtentRef
		var val []byte
		if flags&entryKeyExt != 0 {
			it := c.inlineT()
			if kl != it || pos+keyExtSize > len(content) {
				return buf, errIvlEntry
			}
			keRef := getKeyExt(content[pos:])
			if keRef.Len <= uint32(it) {
				return buf, errIvlEntry
			}
			ke = &keRef
			pos += keyExtSize
		}
		if flags&entryValExt != 0 {
			if pos+valExtSize > len(content) {
				return buf, errIvlEntry
			}
			veRef := getValExt(content[pos:])
			ve = &veRef
		} else {
			if pos+vl > len(content) {
				return buf, errIvlEntry
			}
			val = content[pos : pos+vl]
		}
		sink(buf, val, ke, ve)
	}
	if pos+vl > len(content) {
		return buf, errIvlEntry
	}
	rem := content[pos+vl:]
	for i := 1; i < cnt; i++ {
		if len(rem) < 9 {
			return buf, errIvlEntry
		}
		hdr := rem[:9]
		dflags := hdr[0]
		sh := int(le.Uint16(hdr[1:3]))
		u := int(le.Uint16(hdr[3:5]))
		dvl := int(le.Uint32(hdr[5:9]))
		if dflags != 0 && (dflags != entryValExt || dvl != valExtSize) {
			return buf, errIvlEntry
		}
		voff := 9 + u
		end := voff + dvl
		if sh > len(buf) || end > len(rem) {
			return buf, errIvlEntry
		}
		buf = append(buf[:sh], rem[9:voff]...)
		if dflags&entryValExt == 0 {
			sink(buf, rem[voff:end], nil, nil)
		} else {
			veRef := getValExt(rem[voff:])
			sink(buf, nil, nil, &veRef)
		}
		rem = rem[end:]
	}
	return buf, nil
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
func (l LeafInterleaved) Delete(c *Config, page []byte, sc *Scratch, key []byte, tc TailCompare) ([]ExtentRef, bool, error) {
	sc.ensure(c)
	nR, lim, ok := leafTable(c, page)
	if !ok {
		return nil, false, errIvlTable
	}
	cs, ce := c.contentStart(), c.contentEnd()
	lo, hi, j := 0, nR-1, -1
	for lo <= hi {
		m := int(uint(lo+hi) >> 1)
		cc, ok := ivlCmpRestart(c, page, int(le.Uint16(page[ce-restartSize*(m+1):])), cs, lim, key, tc)
		if !ok {
			return nil, false, errIvlEntry
		}
		if cc <= 0 {
			j = m
			lo = m + 1
		} else {
			hi = m - 1
		}
	}
	if j < 0 {
		return nil, false, nil
	}
	dataEnd := pageDataEnd(page)
	if dataEnd < cs || dataEnd > lim {
		return nil, false, errIvlShape
	}
	base := ce - restartSize*(j+1)
	off := int(le.Uint16(page[base:]))
	cnt := int(page[base+2])
	if cnt == 0 || !within(off, 7, cs, dataEnd) {
		return nil, false, errIvlEntry
	}
	flags := page[off]
	if !validRestartFlags(flags) {
		return nil, false, errIvlEntry
	}
	if flags&entryKeyExt != 0 {
		// Overflow singleton: it matches iff the restart comparison ties
		// to zero; the group dies with it.
		if cnt != 1 {
			return nil, false, errIvlEntry // a marked restart must be a singleton
		}
		if cc, ok := ivlCmpRestart(c, page, off, cs, lim, key, tc); !ok {
			return nil, false, errIvlEntry
		} else if cc != 0 {
			return nil, false, nil
		}
		kl := int(le.Uint16(page[off+1:]))
		vl := int(le.Uint32(page[off+3:]))
		if (flags&entryValExt != 0 && vl != valExtSize) || off+7+kl+keyExtSize+vl > dataEnd {
			return nil, false, errIvlEntry
		}
		e, end := ivlRestartView(page, off)
		var freed []ExtentRef
		freed = append(freed, freedFromKeyExt(c, *e.KeyExt))
		if e.ValExt != nil {
			freed = append(freed, *e.ValExt)
		}
		extCnt := ExtentCount(page)
		if extCnt < len(freed) {
			return nil, false, errIvlShape
		}
		sz := end - off
		shiftData(c, page, end, dataEnd, -sz, j+1)
		removeGroupSlot(c, page, j)
		putHeader(page, pageCount(page)-1, nR-1, dataEnd-sz, extCnt-len(freed))
		return freed, true, nil
	}
	kl := int(le.Uint16(page[off+1:]))
	vl := int(le.Uint32(page[off+3:]))
	end := off + 7 + kl + vl
	if (flags&entryValExt != 0 && vl != valExtSize) || !within(off+7, kl, cs, dataEnd) || end > dataEnd {
		return nil, false, errIvlEntry
	}
	rk := page[off+7 : off+7+kl]
	cmp, l0 := compareLCP(rk, key)
	if cmp > 0 {
		return nil, false, nil
	}
	if cmp == 0 {
		var freed []ExtentRef
		if flags&entryValExt != 0 {
			freed = append(freed, getValExt(page[off+7+kl:]))
		}
		extCnt := ExtentCount(page)
		if extCnt < len(freed) {
			return nil, false, errIvlShape
		}
		if cnt == 1 {
			sz := end - off
			shiftData(c, page, end, dataEnd, -sz, j+1)
			removeGroupSlot(c, page, j)
			putHeader(page, pageCount(page)-1, nR-1, dataEnd-sz, extCnt-len(freed))
			return freed, true, nil
		}
		// The restart dies; promote entry 1 to restart and shift the
		// unchanged remaining tail [end1, dataEnd) directly in O(1).
		if end+9 > dataEnd {
			return nil, false, errIvlEntry
		}
		hdr1 := page[end : end+9]
		dflags1 := hdr1[0]
		s1 := int(le.Uint16(hdr1[1:3]))
		u1 := int(le.Uint16(hdr1[3:5]))
		vl1 := int(le.Uint32(hdr1[5:9]))
		end1 := end + 9 + u1 + vl1
		if !validDeltaFlags(dflags1) || (dflags1&entryValExt != 0 && vl1 != valExtSize) || s1 > kl || end1 > dataEnd {
			return nil, false, errIvlEntry
		}
		newLen := 7 + s1 + u1 + vl1
		sc.tmp[0] = entryRestart | (dflags1 & entryValExt)
		le.PutUint16(sc.tmp[1:3], uint16(s1+u1))
		le.PutUint32(sc.tmp[3:7], uint32(vl1))
		copy(sc.tmp[7:], rk[:s1])
		copy(sc.tmp[7+s1:], page[end+9:end1])
		delta := newLen - (end1 - off)
		if dataEnd+delta > lim {
			return nil, false, nil
		}
		shiftData(c, page, end1, dataEnd, delta, j+1)
		copy(page[off:], sc.tmp[:newLen])
		bumpRestartCnt(c, page, j, -1)
		putHeader(page, pageCount(page)-1, nR, dataEnd+delta, extCnt-len(freed))
		return freed, true, nil
	}

	curKeyLen := kl
	curOff := end
	for idx := 1; idx < cnt; idx++ {
		if curOff+9 > dataEnd {
			return nil, false, errIvlEntry
		}
		hdr := page[curOff : curOff+9]
		dflags := hdr[0]
		sh := int(le.Uint16(hdr[1:3]))
		u := int(le.Uint16(hdr[3:5]))
		dvl := int(le.Uint32(hdr[5:9]))
		voff := curOff + 9 + u
		curEnd := voff + dvl
		if !validDeltaFlags(dflags) || (dflags&entryValExt != 0 && dvl != valExtSize) || sh > curKeyLen || curEnd > dataEnd {
			return nil, false, errIvlEntry
		}
		if sh > l0 {
			curKeyLen = sh + u
			curOff = curEnd
			continue
		}
		if sh < l0 {
			return nil, false, nil
		}
		cc, li := compareLCP(page[curOff+9:voff], key[l0:])
		if cc > 0 {
			return nil, false, nil
		}
		if cc < 0 {
			curKeyLen = sh + u
			l0 += li
			curOff = curEnd
			continue
		}
		var freed []ExtentRef
		if dflags&entryValExt != 0 {
			freed = append(freed, getValExt(page[voff:]))
		}
		extCnt := ExtentCount(page)
		if extCnt < len(freed) {
			return nil, false, errIvlShape
		}
		if idx == cnt-1 {
			sz := curEnd - curOff
			shiftData(c, page, curEnd, dataEnd, -sz, j+1)
			bumpRestartCnt(c, page, j, -1)
			putHeader(page, pageCount(page)-1, nR, dataEnd-sz, extCnt-len(freed))
			return freed, true, nil
		}
		// Mid-group delta dies: its full key equals probe key, so the
		// bridged bytes [min(sh, sSucc), sSucc) slice directly from key.
		if curEnd+9 > dataEnd {
			return nil, false, errIvlEntry
		}
		shdr := page[curEnd : curEnd+9]
		sflags := shdr[0]
		sSucc := int(le.Uint16(shdr[1:3]))
		uSucc := int(le.Uint16(shdr[3:5]))
		vlSucc := int(le.Uint32(shdr[5:9]))
		succEnd := curEnd + 9 + uSucc + vlSucc
		if !validDeltaFlags(sflags) || (sflags&entryValExt != 0 && vlSucc != valExtSize) || sSucc > len(key) || succEnd > dataEnd {
			return nil, false, errIvlEntry
		}
		sN := min(sh, sSucc)
		bridge := sSucc - sN
		newLen := 9 + bridge + uSucc + vlSucc
		sc.tmp[0] = sflags & entryValExt
		le.PutUint16(sc.tmp[1:3], uint16(sN))
		le.PutUint16(sc.tmp[3:5], uint16(bridge+uSucc))
		le.PutUint32(sc.tmp[5:9], uint32(vlSucc))
		copy(sc.tmp[9:], key[sN:sSucc])
		copy(sc.tmp[9+bridge:], page[curEnd+9:succEnd])
		delta := newLen - (succEnd - curOff)
		if dataEnd+delta > lim {
			return nil, false, nil
		}
		shiftData(c, page, succEnd, dataEnd, delta, j+1)
		copy(page[curOff:], sc.tmp[:newLen])
		bumpRestartCnt(c, page, j, -1)
		putHeader(page, pageCount(page)-1, nR, dataEnd+delta, extCnt-len(freed))
		return freed, true, nil
	}
	return nil, false, nil
}

// encStoredVal returns e's stored value field bytes, encoding a
// reference through sc.val when needed.
func encStoredVal(sc *Scratch, e Entry) ([]byte, bool) {
	if e.ValExt != nil {
		var raw [valExtSize]byte
		putValExt(raw[:], *e.ValExt)
		sc.val = append(sc.val[:0], raw[:]...)
		return sc.val, true
	}
	return e.Val, false
}

// Insert splices e into its sorted position; false (page unchanged) when
// it does not fit. e.Key must be absent and full-length. Suffix bounds
// widen on success and never narrow.
func (l LeafInterleaved) Insert(c *Config, page []byte, sc *Scratch, e Entry, tc TailCompare) (bool, error) {
	sc.ensure(c)
	nR, lim, ok := leafTable(c, page)
	if !ok {
		return false, errIvlTable
	}
	if nR == 0 {
		// First entry of a fresh or emptied page, staged so a failed fit
		// or tail read leaves page untouched.
		stage := StagingPage(c, sc)
		if l.Build(c, stage, []Entry{e}) != 1 {
			return false, nil
		}
		if err := RecomputeSuffixBounds(c, stage, []Entry{e}, sc.KeyTail); err != nil {
			return false, err
		}
		copy(page[:c.PageSize], stage)
		return true, nil
	}
	cs, ce := c.contentStart(), c.contentEnd()
	if ivlRestartSize(c, e)+restartSize > ce-cs {
		// Larger than an empty page can hold; encoding it into scratch
		// would overrun before any fit check ran.
		return false, nil
	}
	dataEnd := pageDataEnd(page)
	if dataEnd < cs || dataEnd > lim {
		return false, errIvlShape
	}
	lo, hi, j := 0, nR-1, -1
	for lo <= hi {
		m := int(uint(lo+hi) >> 1)
		cc, ok := ivlCmpRestart(c, page, int(le.Uint16(page[ce-restartSize*(m+1):])), cs, lim, e.Key, tc)
		if !ok {
			return false, errIvlEntry
		}
		if cc <= 0 {
			j = m
			lo = m + 1
		} else {
			hi = m - 1
		}
	}
	tbase := ce - restartSize*(max(j, 0)+1)
	targetOff := int(le.Uint16(page[tbase:]))
	cnt := int(page[tbase+2])
	if cnt == 0 || !within(targetOff, 7, cs, dataEnd) {
		return false, errIvlEntry
	}
	if cnt >= groupCap(c) || e.KeyExt != nil || page[targetOff]&entryKeyExt != 0 {
		// The receiving group is at cap (one more bump risks the u8
		// count's wire bound), or overflow keys are involved (singletons
		// never share delta bytes): re-group the whole page instead.
		return rebuildWithInsert(c, l, page, sc, e, tc)
	}
	if j < 0 {
		return l.insertAtGroupHead(c, page, sc, e, 0, dataEnd, lim)
	}
	flags0 := page[targetOff]
	kl0 := int(le.Uint16(page[targetOff+1:]))
	vl0 := int(le.Uint32(page[targetOff+3:]))
	predEnd := targetOff + 7 + kl0 + vl0
	if !validRestartFlags(flags0) || (flags0&entryValExt != 0 && vl0 != valExtSize) || !within(targetOff+7, kl0, cs, dataEnd) || predEnd > dataEnd {
		return false, errIvlEntry
	}
	ord, l0 := compareLCP(page[targetOff+7:targetOff+7+kl0], e.Key)
	if ord > 0 {
		return false, errIvlShape
	}
	curKeyLen := kl0
	hasSucc := false
	var succOff, succEnd, succS, succU, succVL, succLi int
	var succFlags byte
	curOff := predEnd
	for idx := 1; idx < cnt; idx++ {
		if curOff+9 > dataEnd {
			return false, errIvlEntry
		}
		hdr := page[curOff : curOff+9]
		dflags := hdr[0]
		ns := int(le.Uint16(hdr[1:3]))
		nu := int(le.Uint16(hdr[3:5]))
		nvl := int(le.Uint32(hdr[5:9]))
		nextEnd := curOff + 9 + nu + nvl
		if !validDeltaFlags(dflags) || (dflags&entryValExt != 0 && nvl != valExtSize) || ns > curKeyLen || nextEnd > dataEnd {
			return false, errIvlEntry
		}
		if ns <= l0 {
			cc, li := compareLCP(page[curOff+9:curOff+9+nu], e.Key[ns:])
			if cc > 0 {
				hasSucc = true
				succOff, succEnd = curOff, nextEnd
				succFlags, succS, succU, succVL, succLi = dflags, ns, nu, nvl, li
				break
			}
			l0 = ns + li
		}
		curKeyLen = ns + nu
		predEnd = nextEnd
		curOff = nextEnd
	}
	valb, vx := encStoredVal(sc, e)
	sfxRV, hasSfx := boundRegionU64(c.SuffixWidth, e.Key)
	newDeltaLen := 9 + (len(e.Key) - l0) + len(valb)
	if !hasSucc || succLi == 0 {
		if dataEnd+newDeltaLen > lim {
			return false, nil
		}
		n1 := ivlWriteDeltaRaw(sc.tmp, l0, e.Key[l0:], valb, vx)
		shiftData(c, page, predEnd, dataEnd, n1, j+1)
		copy(page[predEnd:], sc.tmp[:n1])
		bumpRestartCnt(c, page, j, 1)
		putHeader(page, pageCount(page)+1, nR, dataEnd+n1, ExtentCount(page)+b2i(vx))
		if hasSfx {
			widenSuffixBoundsU64(page, sfxRV)
		}
		return true, nil
	}
	delta := newDeltaLen - succLi
	if dataEnd+delta > lim {
		return false, nil
	}
	n1 := ivlWriteDeltaRaw(sc.tmp, l0, e.Key[l0:], valb, vx)
	sN := succS + succLi
	newSuccU := succU - succLi
	sc.tmp[n1] = succFlags & entryValExt
	le.PutUint16(sc.tmp[n1+1:n1+3], uint16(sN))
	le.PutUint16(sc.tmp[n1+3:n1+5], uint16(newSuccU))
	le.PutUint32(sc.tmp[n1+5:n1+9], uint32(succVL))
	copy(sc.tmp[n1+9:], page[succOff+9+succLi:succEnd])
	totalNew := n1 + 9 + newSuccU + succVL
	shiftData(c, page, succEnd, dataEnd, delta, j+1)
	copy(page[predEnd:], sc.tmp[:totalNew])
	bumpRestartCnt(c, page, j, 1)
	putHeader(page, pageCount(page)+1, nR, dataEnd+delta, ExtentCount(page)+b2i(vx))
	if hasSfx {
		widenSuffixBoundsU64(page, sfxRV)
	}
	return true, nil
}

// insertAtGroupHead makes e the new restart of group j; the old restart
// demotes to a delta. Later predecessor deltas reference the old
// restart's unchanged key and shift directly in O(1). Both keys are
// inline (overflow routed to the rebuild path by the caller).
func (l LeafInterleaved) insertAtGroupHead(c *Config, page []byte, sc *Scratch, e Entry, j, dataEnd, lim int) (bool, error) {
	nR := pageRestarts(page)
	start := restartOff(c, page, j)
	flags0 := page[start]
	kl0 := int(le.Uint16(page[start+1:]))
	vl0 := int(le.Uint32(page[start+3:]))
	end0 := start + 7 + kl0 + vl0
	if !validRestartFlags(flags0) || (flags0&entryValExt != 0 && vl0 != valExtSize) || !within(start+7, kl0, c.contentStart(), dataEnd) || end0 > dataEnd {
		return false, errIvlEntry
	}
	rk0 := page[start+7 : start+7+kl0]
	val0 := page[start+7+kl0 : end0]
	oldVX := flags0&entryValExt != 0

	valb, vx := encStoredVal(sc, e)
	sfxRV, hasSfx := boundRegionU64(c.SuffixWidth, e.Key)
	s1 := lcp(e.Key, rk0)
	newRestartLen := 7 + len(e.Key) + len(valb)
	demotedLen := 9 + (kl0 - s1) + vl0
	totalNew := newRestartLen + demotedLen
	delta := totalNew - (end0 - start)
	if dataEnd+delta > lim {
		return false, nil
	}
	n1 := ivlWriteRestartRaw(sc.tmp, e.Key, valb, vx)
	n2 := ivlWriteDeltaRaw(sc.tmp[n1:], s1, rk0[s1:], val0, oldVX)
	shiftData(c, page, end0, dataEnd, delta, j+1)
	copy(page[start:], sc.tmp[:n1+n2])
	bumpRestartCnt(c, page, j, 1)
	putHeader(page, pageCount(page)+1, nR, dataEnd+delta, ExtentCount(page)+b2i(vx))
	if hasSfx {
		widenSuffixBoundsU64(page, sfxRV)
	}
	return true, nil
}
