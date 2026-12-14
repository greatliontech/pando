package node

import "bytes"

// LeafSegregated is the key-segregated leaf layout: entry headers and
// post-prefix key bytes pack contiguously from the front (the search
// region), value bytes pack in entry order into their own region just
// below the page trailer, and the trailer at contentEnd holds ascending
// RestartMeta (nR x 4B), ascending 4-byte post-prefix RestartHeads
// (nR x 4B), SharedPrefix (p bytes), and PrefixLen (u16). A search
// gates SharedPrefix once, binary-searches RestartHeads in a dense
// cache-line array, and touches only the search region until the hit,
// then one jump for the value. Deltas share against the immediate
// predecessor past SharedPrefix.
//
// Entry forms (restart / delta):
//
//	[F][KL u16][VOff u16][keySuffix]   [F][S u16][U u16][VOff u16][uns]
//
// VOff is the absolute page offset of the entry's value-region content;
// its length is the next entry's VOff (content packs in entry order) or
// the value-region end (RestartMeta base). Any maintenance of value
// offsets decides which entries to adjust by entry order, never by
// comparing value addresses: zero-length values make adjacent entries
// share an address, and an address rule misclassifies the boundary entry.
//
// Overflow forms ride the flags byte. A value extent stores its 16-byte
// reference as the entry's value-region content. An overflow key stores
// its resident post-prefix bytes (bytes [p:T], always >= 4 bytes by
// capping p <= T-4 whenever any overflow key is present so RestartHeads
// remains exact) in the key region and prepends the 12-byte key-extent
// reference to the entry's value-region content — reference placement in
// the value region keeps the search region pure key bytes; the reference
// is read only when a comparison ties through all resident bytes.
// Overflow-key entries are always the restart entry of a group of one.
type LeafSegregated struct{}

// errSegEntry is the segregated leaf's verdict on an entry whose
// header, key bytes, value content or reference does not lie inside
// the content, whose value offsets are not ordered, or whose delta
// shares more than its predecessor holds.
const (
	errSegTable StructError = "type 0x2 page: restart table overruns the content"
	errSegEntry StructError = "type 0x2 page: entry outside the content"
	errSegGroup StructError = "type 0x2 page: group index past the restart table"
)

func (LeafSegregated) Type() byte { return PageLeafSegregated }

// segContentLen is the entry's value-region content length.
func segContentLen(e Entry) int {
	n := storedValLen(e)
	if e.KeyExt != nil {
		n += keyExtSize
	}
	return n
}

// segLeafTable bounds a segregated leaf page's trailer before anything is
// read through it: the restart count nR, page-wide shared prefix length p,
// RestartMeta base lim (= value-region end), RestartHeads base headsBase,
// and SharedPrefix base prefixBase. ok=false on a short page, a non-zero
// prefix on an empty page, or a trailer reaching into the header.
func segLeafTable(c *Config, page []byte) (nR, p, lim, headsBase, prefixBase int, ok bool) {
	if len(page) >= c.PageSize {
		prefixBase = c.contentEnd() - segPrefixLenSize
		nR = int(le.Uint16(page[4:]))
		p = int(le.Uint16(page[prefixBase:]))
		prefixBase -= p
		headsBase = prefixBase - head4Size*nR
		lim = headsBase - restartSize*nR
		ok = (nR > 0 || p == 0) && lim >= c.contentStart()
	}
	return
}

func segRestartOff(p []byte, lim, j int) int {
	return int(le.Uint16(p[lim+restartSize*j:]))
}

func segRestartCnt(p []byte, lim, j int) int {
	return int(p[lim+restartSize*j+2])
}

func segPutRestart(p []byte, lim, j, off, cnt int) {
	base := lim + restartSize*j
	le.PutUint16(p[base:], uint16(off))
	p[base+2] = uint8(cnt)
	p[base+3] = 0
}

func segBumpRestartCnt(p []byte, lim, j, delta int) {
	p[lim+restartSize*j+2] = uint8(segRestartCnt(p, lim, j) + delta)
}

func segPutHead(p []byte, headsBase, j int, suffix []byte) {
	putHead4(p[headsBase+head4Size*j:], suffix)
}

// segShiftData moves key-region bytes [from, dataEnd) by delta and adds
// delta to the RestartMeta offsets of groups >= fromGroup.
func segShiftData(p []byte, lim, nR, from, dataEnd, delta, fromGroup int) {
	if delta != 0 && dataEnd > from {
		copy(p[from+delta:dataEnd+delta], p[from:dataEnd])
	}
	if delta == 0 {
		return
	}
	for g := fromGroup; g < nR; g++ {
		base := lim + restartSize*g
		le.PutUint16(p[base:], uint16(int(le.Uint16(p[base:]))+delta))
	}
}

// segRemoveGroupSlot deletes group j from the ascending RestartMeta and
// RestartHeads arrays, sliding surviving slots up toward prefixBase so
// RestartMeta now begins at lim+segRestartEntrySize. Overlap order:
// Heads[0..j) up 4 -> Meta[j+1..nR) up 4 -> Meta[0..j) up 8.
func segRemoveGroupSlot(p []byte, lim, headsBase, nR, j int) {
	if j > 0 {
		copy(p[headsBase+head4Size:headsBase+head4Size*(j+1)],
			p[headsBase:headsBase+head4Size*j])
	}
	if j+1 < nR {
		copy(p[lim+restartSize*(j+1)+restartSize:headsBase+restartSize],
			p[lim+restartSize*(j+1):headsBase])
	}
	if j > 0 {
		copy(p[lim+segRestartEntrySize:lim+segRestartEntrySize+restartSize*j],
			p[lim:lim+restartSize*j])
	}
}

// segVregEnd is the end of the value region: the RestartMeta base.
func segVregEnd(c *Config, p []byte) int {
	ce := c.contentEnd()
	pref := int(le.Uint16(p[ce-segPrefixLenSize:]))
	return ce - segPrefixLenSize - pref - segRestartEntrySize*pageRestarts(p)
}

// segEntryVOff reads the VOff field of the entry at off; restart is whether
// the entry is a restart form.
func segEntryVOff(p []byte, off int, restart bool) int {
	if restart {
		return int(le.Uint16(p[off+3:]))
	}
	return int(le.Uint16(p[off+5:]))
}

// segValBound returns the end of the value-region content of the entry whose
// successor starts at nextOff — the successor's VOff in page order. rem is
// how many entries remain in the current group after the current one
// (zero means the successor, if any, is group j+1's restart); the last
// entry page-wide is bounded by the value-region end lim. O(1): only
// the j+1 slot is consulted. ok=false when the successor's header does
// not lie inside [lo, lim).
func segValBound(p []byte, nextOff, rem, j, nR, lo, lim int) (int, bool) {
	pos, need := nextOff, 7
	if rem <= 0 {
		if j+1 >= nR {
			return lim, true
		}
		pos, need = int(le.Uint16(p[lim+restartSize*(j+1):])), 5
	}
	if pos < lo || pos+need > lim {
		return 0, false
	}
	return int(le.Uint16(p[pos+need-2:])), true
}

// segEntryContent decodes the value-region content [voff, bound) per
// flags into value / reference views; ok=false when the content does
// not lie inside [lo, lim) or cannot hold the references its flags
// name.
func segEntryContent(p []byte, flags byte, voff, bound, lo, lim int) (val []byte, ke *KeyExtentRef, ve *ExtentRef, ok bool) {
	if voff < lo || bound < voff || bound > lim {
		return nil, nil, nil, false
	}
	pos := voff
	if flags&entryKeyExt != 0 {
		if pos+keyExtSize > bound {
			return nil, nil, nil, false
		}
		r := getKeyExt(p[pos:])
		ke = &r
		pos += keyExtSize
	}
	if flags&entryValExt != 0 {
		if pos+valExtSize != bound {
			return nil, nil, nil, false
		}
		r := getValExt(p[pos:])
		ve = &r
	} else {
		val = p[pos:bound]
	}
	return val, ke, ve, true
}

// segCmpRestartTail orders the post-prefix restart entry at off against a
// post-prefix probe tail, resolving overflow ties through the reference
// stored at the head of the entry's value-region content, bounding both to
// [lo, lim): ok=false when either does not lie there or carries a malformed
// overflow cut.
func segCmpRestartTail(c *Config, p []byte, off, prefLen, lo, lim int, tail []byte, tc TailCompare) (int, bool) {
	if !within(off, 5, lo, lim) {
		return 0, false
	}
	flags := p[off]
	if !validRestartFlags(flags) {
		return 0, false
	}
	kl := int(le.Uint16(p[off+1:]))
	if !within(off+5, kl, lo, lim) {
		return 0, false
	}
	rk := p[off+5 : off+5+kl]
	if flags&entryKeyExt != 0 {
		it := c.inlineT()
		voff := int(le.Uint16(p[off+3:]))
		if prefLen > it-head4Size || prefLen+kl != it || !within(voff, keyExtSize, lo, lim) {
			return 0, false
		}
		ke := getKeyExt(p[voff:])
		if ke.Len <= uint32(it) {
			return 0, false
		}
		return cmpOvf(rk, ke, tail, tc), true
	}
	return bytes.Compare(rk, tail), true
}

// segSeekTail binary-searches the ascending RestartHeads array for the last
// group whose restart key suffix orders <= tail (or -1 when tail precedes
// group 0), consulting the full key-region restart entry only when the
// 4-byte head ties. On parked conservative TailCompare ties (where an
// unreadable extent reports equality), the landing never undershoots the
// true position, matching SeekGroup's overshoot bound.
func segSeekTail(c *Config, page []byte, cs, nR, p, lim, headsBase int, tail []byte, tc TailCompare) (int, bool) {
	probeHead := head4(tail)
	heads := page[headsBase : headsBase+head4Size*nR]
	ub := upperBoundHead4(heads, probeHead)
	if ub == 0 || getHead4At(heads, ub-1) < probeHead {
		return ub - 1, true
	}
	return segSeekTailTie(c, page, cs, p, lim, heads, ub, probeHead, tail, tc)
}

func segSeekTailTie(c *Config, page []byte, cs, p, lim int, heads []byte, ub int, probeHead uint32, tail []byte, tc TailCompare) (int, bool) {
	if ub == 1 || getHead4At(heads, ub-2) < probeHead {
		cc, ok := segCmpRestartTail(c, page, segRestartOff(page, lim, ub-1), p, cs, lim, tail, tc)
		if !ok {
			return 0, false
		}
		if cc <= 0 {
			return ub - 1, true
		}
		return ub - 2, true
	}
	j := -1
	lo, hi := 0, ub-1
	for lo <= hi {
		m := int(uint(lo+hi) >> 1)
		if getHead4At(heads, m) < probeHead {
			j = m
			lo = m + 1
			continue
		}
		cc, ok := segCmpRestartTail(c, page, segRestartOff(page, lim, m), p, cs, lim, tail, tc)
		if !ok {
			return 0, false
		}
		if cc <= 0 {
			j = m
			lo = m + 1
		} else {
			hi = m - 1
		}
	}
	return j, true
}

// Fit is Build's dry run: how many of es fit one page, sized by the
// same greedy pass, no page written. lcps is AdjacentLCPs(es) or nil.
func (l LeafSegregated) Fit(c *Config, es []Entry, lcps []int) int {
	count, _, _, _ := segFit(c, es, lcps, nil, nil)
	return count
}

// segFit is the greedy fit pass behind Build, Fit, and BuildLeafGroups:
// post-prefix key-region bytes + content bytes + trailer (RestartMeta,
// RestartHeads, SharedPrefix, PrefixLen) against the page; groups non-nil
// overrides uniform c.GroupTarget with explicit per-group entry counts.
// When deltaLCPs is non-nil, each fitted delta entry's adjacent LCP is
// recorded at deltaLCPs[i] so Build's encode pass never recomputes lcp.
// Because prefix equality is transitive (lcp(K_0..K_i) == min(p, lcp(K_{i-1}, K_i)))
// and SharedPrefix shrinks monotonically as entries are added, one greedy
// pass finds the largest fitting prefix without redundant prefix scans.
func segFit(c *Config, es []Entry, lcps []int, groups []uint8, deltaLCPs []uint16) (count, nR, p, valBytes int) {
	ce := c.contentEnd()
	cs := c.contentStart()
	inlineT := c.inlineT()
	ovfCap := max(0, inlineT-head4Size)
	rawKeyBytes, groupCnt := 0, 0
	target := c.GroupTarget
	ovf := false
	var firstKey, prev []byte
	if len(es) > 0 {
		firstKey = es[0].Key
		if es[0].KeyExt != nil && len(firstKey) > inlineT {
			firstKey = firstKey[:inlineT]
		}
	}
	for i, e := range es {
		restart := groupCnt == 0 || groupCnt == target || e.KeyExt != nil
		ek := e.Key
		var ksz, adj int
		if restart {
			if e.KeyExt != nil {
				if len(ek) > inlineT {
					ek = ek[:inlineT]
				}
				ovf = true
				ovfCap = min(ovfCap, max(0, len(ek)-head4Size))
			}
			ksz = 5 + len(ek)
		} else {
			if lcps != nil {
				adj = lcps[i]
			} else {
				adj = lcp(prev, ek)
			}
			ksz = 7 + len(ek) - adj
			if i < len(deltaLCPs) {
				deltaLCPs[i] = uint16(adj)
			}
		}
		nnR := nR
		if restart {
			nnR++
		}
		np := 0
		if i > 0 {
			if !restart {
				if i == 1 {
					np = adj
				} else if p > 0 {
					np = min(p, adj)
				}
				if ovf {
					np = min(np, ovfCap)
				}
			} else if lcps != nil {
				if i == 1 {
					np = lcps[1]
				} else if p > 0 {
					np = min(p, lcps[i])
				}
				if ovf {
					np = min(np, ovfCap)
				}
			} else if i == 1 {
				a := firstKey
				if ovf && len(a) > ovfCap {
					a = a[:ovfCap]
				}
				np = lcp(a, ek)
			} else if p > 0 {
				lim := p
				if ovf && lim > ovfCap {
					lim = ovfCap
				}
				if lim > 0 {
					np = lcp(firstKey[:lim], ek)
				}
			}
		}
		// Net shared-prefix delta: +np in trailer, -nnR*np across restarts = -(nnR-1)*np.
		if cs+rawKeyBytes+ksz-(nnR-1)*np+valBytes+segContentLen(e)+segRestartEntrySize*nnR+segPrefixLenSize > ce {
			break
		}
		rawKeyBytes += ksz
		valBytes += segContentLen(e)
		if restart {
			if groups != nil && nR < len(groups) && groups[nR] > 0 {
				target = int(groups[nR])
			} else {
				target = c.GroupTarget
			}
			nR++
			groupCnt = 0
		}
		p = np
		if e.KeyExt != nil {
			groupCnt = target
		} else {
			groupCnt++
		}
		count++
		prev = e.Key
	}
	return count, nR, p, valBytes
}

// Build fills page with as many entries as fit and returns how many it
// consumed. Content ends exactly at the RestartMeta base. Suffix
// bounds, when declared, are recomputed exactly.
func (l LeafSegregated) Build(c *Config, page []byte, es []Entry) int {
	return l.build(c, page, es, nil)
}

func (l LeafSegregated) build(c *Config, page []byte, es []Entry, groups []uint8) int {
	if c.PageSize > UnitSize && len(es) > 256 {
		return l.buildLarge(c, page, es, groups)
	}
	var lcpSmall [256]uint16
	var deltaLCPs []uint16
	if len(es) > 1 {
		deltaLCPs = lcpSmall[:min(len(es), len(lcpSmall))]
	}
	return l.buildWithLCPs(c, page, es, groups, deltaLCPs)
}

//go:noinline
func (l LeafSegregated) buildLarge(c *Config, page []byte, es []Entry, groups []uint8) int {
	var lcpLarge [4096]uint16
	return l.buildWithLCPs(c, page, es, groups, lcpLarge[:min(len(es), len(lcpLarge))])
}

func (l LeafSegregated) buildWithLCPs(c *Config, page []byte, es []Entry, groups []uint8, deltaLCPs []uint16) int {
	clear(page[:headerSize])
	putPageType(page, l.Type())
	hasSuffix := c.SuffixWidth > 0
	if hasSuffix {
		resetSuffixBounds(page)
	}
	ce := c.contentEnd()
	cs := c.contentStart()
	inlineT := c.inlineT()
	count, nR, p, valBytes := segFit(c, es, nil, groups, deltaLCPs)
	prefixBase := ce - segPrefixLenSize - p
	headsBase := prefixBase - head4Size*nR
	lim := headsBase - restartSize*nR
	if p > 0 {
		copy(page[prefixBase:ce-segPrefixLenSize], es[0].Key[:p])
	}
	le.PutUint16(page[ce-segPrefixLenSize:], uint16(p))
	// Pass 2: encode.
	de := cs
	voff := lim - valBytes
	vb0 := voff
	nR, groupCnt, extCnt := 0, 0, 0
	target := c.GroupTarget
	var prev []byte
	for i, e := range es[:count] {
		restart := groupCnt == 0 || groupCnt == target || e.KeyExt != nil
		if restart {
			if groups != nil && nR < len(groups) && groups[nR] > 0 {
				target = int(groups[nR])
			} else {
				target = c.GroupTarget
			}
			segPutRestart(page, lim, nR, de, 1)
			flags := byte(entryRestart)
			if e.ValExt != nil {
				flags |= entryValExt
			}
			res := len(e.Key)
			if e.KeyExt != nil {
				flags |= entryKeyExt
				res = min(res, inlineT)
			}
			kl := res - p
			rk := e.Key[p : p+kl]
			segPutHead(page, headsBase, nR, rk)
			nR++
			groupCnt = 0
			page[de] = flags
			le.PutUint16(page[de+1:], uint16(kl))
			le.PutUint16(page[de+3:], uint16(voff))
			copy(page[de+5:], rk)
			de += 5 + kl
		} else {
			segBumpRestartCnt(page, lim, nR-1, 1)
			var sFull int
			if i < len(deltaLCPs) {
				sFull = int(deltaLCPs[i])
			} else {
				sFull = lcp(prev, e.Key)
			}
			s := sFull - p
			u := len(e.Key) - sFull
			flags := byte(0)
			if e.ValExt != nil {
				flags |= entryValExt
			}
			page[de] = flags
			le.PutUint16(page[de+1:], uint16(s))
			le.PutUint16(page[de+3:], uint16(u))
			le.PutUint16(page[de+5:], uint16(voff))
			copy(page[de+7:], e.Key[sFull:])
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
		extCnt += b2i(e.KeyExt != nil) + b2i(e.ValExt != nil)
		if hasSuffix {
			widenSuffixBoundsEntry(c, page, e)
		}
		if e.KeyExt != nil {
			groupCnt = target
		} else {
			groupCnt++
		}
		prev = e.Key
	}
	// Zero only the unwritten middle gap [de, vb0) and trailer [ce, PageSize)
	// rather than double-writing the entire frame ahead of encode.
	clear(page[de:vb0])
	clear(page[ce:c.PageSize])
	putHeader(page, count, nR, de, extCnt)
	vb := vb0
	if count == 0 {
		vb = 0 // the emptied-page convention: no value region
	}
	putVBase(page, vb)
	return count
}

// segSearchVal decodes a matched entry's value-region content [voff, bound)
// without allocating extent-reference pointers.
func segSearchVal(p []byte, flags byte, voff, bound, lo, lim int) (val []byte, ve ExtentRef, hasVE, ok bool) {
	if voff < lo || bound < voff || bound > lim {
		return
	}
	if flags&entryKeyExt != 0 {
		voff += keyExtSize
		if voff > bound {
			return
		}
	}
	if flags&entryValExt != 0 {
		if voff+valExtSize == bound {
			ve, hasVE, ok = getValExt(p[voff:]), true, true
		}
		return
	}
	return p[voff:bound], ve, false, true
}

// Search returns the entry stored under key. The group scan is a
// zero-copy skip-scan over the key region: shared lengths against the
// running lcp(entry, key) decide order without reconstructing keys into
// *kb (tracking curKeyLen := sh + u preserves structural sh > curKeyLen
// corruption checks). Hand-flattened per the search profile.
func (l LeafSegregated) Search(c *Config, page []byte, key []byte, kb *[]byte, tc TailCompare) ([]byte, ExtentRef, bool, bool, error) {
	_ = kb
	if len(page) < c.PageSize {
		return nil, ExtentRef{}, false, false, errSegTable
	}
	ce := c.contentEnd() - segPrefixLenSize
	cs := c.contentStart()
	nR := int(le.Uint16(page[4:]))
	p := int(le.Uint16(page[ce:]))
	prefixBase := ce - p
	headsBase := prefixBase - head4Size*nR
	lim := headsBase - restartSize*nR
	if (nR == 0 && p != 0) || lim < cs {
		return nil, ExtentRef{}, false, false, errSegTable
	}
	if nR == 0 {
		return nil, ExtentRef{}, false, false, nil
	}
	tail := key
	if p > 0 {
		if len(key) < p || !bytes.Equal(key[:p], page[prefixBase:ce]) {
			return nil, ExtentRef{}, false, false, nil
		}
		tail = key[p:]
	}
	heads := page[headsBase:prefixBase]
	probeHead := head4(tail)
	ub := upperBoundHead4(heads, probeHead)
	j := ub - 1
	if ub > 0 && getHead4At(heads, j) == probeHead {
		var ok bool
		j, ok = segSeekTailTie(c, page, cs, p, lim, heads, ub, probeHead, tail, tc)
		if !ok {
			return nil, ExtentRef{}, false, false, errSegEntry
		}
	}
	if j < 0 {
		return nil, ExtentRef{}, false, false, nil
	}
	base := lim + restartSize*j
	off := int(le.Uint16(page[base:]))
	cnt := int(page[base+2])
	content := page[:lim:lim] // as ivlDecodeGroup: the bounds cover the compiler's
	// The restart's fields are read again here, so they are bounded
	// again: the bytes may have changed since the search compared them.
	if cnt == 0 || !within(off, 5, cs, len(content)) {
		return nil, ExtentRef{}, false, false, errSegEntry
	}
	rh := content[off : off+5]
	flags := rh[0]
	kl := int(le.Uint16(rh[1:3]))
	voff := int(le.Uint16(rh[3:5]))
	if voff < cs || voff > len(content) || !within(off+5, kl, cs, len(content)) {
		return nil, ExtentRef{}, false, false, errSegEntry
	}
	rk := content[off+5 : off+5+kl]
	next := off + 5 + kl
	if flags != entryRestart {
		if !validRestartFlags(flags) || (flags&entryKeyExt != 0 && cnt != 1) {
			return nil, ExtentRef{}, false, false, errSegEntry
		}
		bound, ok := segValBound(page, next, cnt-1, j, nR, cs, len(content))
		if !ok {
			return nil, ExtentRef{}, false, false, errSegEntry
		}
		if _, _, _, ok := segSearchVal(page, flags, voff, bound, cs, len(content)); !ok {
			return nil, ExtentRef{}, false, false, errSegEntry
		}
	}
	// One pass yields both the restart's order and the scan's starting
	// lcp; overflow restarts route through the tail comparison instead.
	var cmp, l0 int
	if flags&entryKeyExt != 0 {
		it := c.inlineT()
		if p > it-head4Size || p+kl != it || !within(voff, keyExtSize, cs, len(content)) {
			return nil, ExtentRef{}, false, false, errSegEntry
		}
		ke := getKeyExt(content[voff:])
		if ke.Len <= uint32(it) {
			return nil, ExtentRef{}, false, false, errSegEntry
		}
		cmp = cmpOvf(rk, ke, tail, tc)
	} else {
		cmp, l0 = compareLCP(rk, tail)
	}
	if cmp == 0 {
		bound, ok := segValBound(page, next, cnt-1, j, nR, cs, len(content))
		if !ok {
			return nil, ExtentRef{}, false, false, errSegEntry
		}
		val, ve, hasVE, ok := segSearchVal(page, flags, voff, bound, cs, len(content))
		if !ok {
			return nil, ExtentRef{}, false, false, errSegEntry
		}
		return val, ve, hasVE, true, nil
	}
	if cmp > 0 || flags&entryKeyExt != 0 {
		// An overflow restart is a singleton: nothing follows it.
		return nil, ExtentRef{}, false, false, nil
	}
	curKeyLen := kl
	prevVO := voff
	rem := content[next:]
	for i := 1; i < cnt; i++ {
		if len(rem) < 7 {
			return nil, ExtentRef{}, false, false, errSegEntry
		}
		hdr := rem[:7]
		dflags := hdr[0]
		sh := int(le.Uint16(hdr[1:3]))
		u := int(le.Uint16(hdr[3:5]))
		vo := int(le.Uint16(hdr[5:7]))
		end := 7 + u
		if sh > curKeyLen || end > len(rem) || vo < prevVO || vo > len(content) {
			return nil, ExtentRef{}, false, false, errSegEntry
		}
		prevVO = vo
		uns := rem[7:end]
		rem = rem[end:]
		if dflags != 0 {
			if dflags != entryValExt {
				return nil, ExtentRef{}, false, false, errSegEntry
			}
			nx := len(content) - len(rem)
			bound, ok := segValBound(page, nx, cnt-1-i, j, nR, cs, len(content))
			if !ok || bound > len(content) || bound-vo != valExtSize {
				return nil, ExtentRef{}, false, false, errSegEntry
			}
		}
		switch {
		case sh > l0: // entry < tail
			curKeyLen = sh + u
			continue
		case sh < l0: // entry > tail
			return nil, ExtentRef{}, false, false, nil
		}
		cc, li := compareLCP(uns, tail[l0:])
		if cc == 0 {
			nx := len(content) - len(rem)
			bound, ok := segValBound(page, nx, cnt-1-i, j, nR, cs, len(content))
			if !ok {
				return nil, ExtentRef{}, false, false, errSegEntry
			}
			val, ve, hasVE, ok := segSearchVal(page, dflags, vo, bound, cs, len(content))
			if !ok {
				return nil, ExtentRef{}, false, false, errSegEntry
			}
			return val, ve, hasVE, true, nil
		}
		if cc > 0 {
			return nil, ExtentRef{}, false, false, nil
		}
		curKeyLen = sh + u
		l0 += li
	}
	return nil, ExtentRef{}, false, false, nil
}

// DecodeAll walks every entry in order; the pointed-to Entry is reused —
// valid only until the next call. Overflow keys surface resident bytes
// plus their reference.
func (l LeafSegregated) DecodeAll(c *Config, page []byte, kb *[]byte, sink func(k, v []byte, ke *KeyExtentRef, ve *ExtentRef)) error {
	nR, p, lim, _, prefixBase, ok := segLeafTable(c, page)
	if !ok {
		return errSegTable
	}
	cs := c.contentStart()
	buf := *kb
	if cap(buf) < p+128 {
		buf = make([]byte, 0, max(128, p+128))
	} else {
		buf = buf[:0]
	}
	if p > 0 {
		buf = append(buf, page[prefixBase:prefixBase+p]...)
	}
	var err error
	for j := 0; j < nR; j++ {
		if buf, err = segDecodeGroup(c, page, cs, j, nR, p, lim, buf, sink); err != nil {
			break
		}
	}
	*kb = buf
	return err
}

// segDecodeGroup is DecodeAll's per-group body, shared with the
// cursor's group-granular DecodeGroup. nR, p, and lim are the trailer
// geometry segLeafTable established, and buf[:p] already holds the
// page's SharedPrefix; every entry field read from the page is bounded
// before it is indexed by, and each entry's value offset is read once
// and carried forward from the predecessor's lookahead bound.
func segDecodeGroup(c *Config, page []byte, cs, j, nR, p, lim int, buf []byte, sink func(k, v []byte, ke *KeyExtentRef, ve *ExtentRef)) ([]byte, error) {
	base := lim + restartSize*j
	off := int(le.Uint16(page[base:]))
	cnt := int(page[base+2])
	if cnt == 0 {
		return buf, errSegEntry
	}
	content := page[:lim:lim] // as ivlDecodeGroup: the bounds cover the compiler's
	// The group's content ceiling: the next group's restart VOff, or
	// the value-region end for the last group.
	groupEnd := len(content)
	if j+1 < nR {
		no := int(le.Uint16(page[base+restartSize:]))
		if !within(no, 5, cs, len(content)) {
			return buf, errSegEntry
		}
		groupEnd = int(le.Uint16(content[no+3:]))
		if groupEnd > len(content) {
			return buf, errSegEntry
		}
	}
	if !within(off, 5, cs, len(content)) {
		return buf, errSegEntry
	}
	rh := content[off : off+5]
	flags := rh[0]
	kl := int(le.Uint16(rh[1:3]))
	voff := int(le.Uint16(rh[3:5]))
	if flags != entryRestart {
		if !validRestartFlags(flags) || (flags&entryKeyExt != 0 && cnt != 1) {
			return buf, errSegEntry
		}
	}
	if off+5+kl > len(content) {
		return buf, errSegEntry
	}
	rem := content[off+5:]
	if kl <= 32 && len(rem) >= 32 && p+32 <= cap(buf) {
		dst := buf[p : p+32]
		le.PutUint64(dst[0:8], le.Uint64(rem[0:8]))
		le.PutUint64(dst[8:16], le.Uint64(rem[8:16]))
		le.PutUint64(dst[16:24], le.Uint64(rem[16:24]))
		le.PutUint64(dst[24:32], le.Uint64(rem[24:32]))
		buf = buf[:p+kl]
	} else {
		buf = append(buf[:p], rem[:kl]...)
	}
	rem = rem[kl:]
	// Lookahead bound: the successor delta's VOff (also carried into
	// iteration 1 as vo so rem[5:7] and len(rem) < 7 are checked once
	// per delta), else the ceiling.
	bound := groupEnd
	if cnt > 1 {
		if len(rem) < 7 {
			return buf, errSegEntry
		}
		bound = int(le.Uint16(rem[5:7]))
	}
	// The inline-value form is the scan's whole cost: its bound is
	// checked in place; the reference forms route through the helper.
	// Passing either check establishes cs <= voff <= bound <= len(content),
	// so iteration 1 enters with vo == bound >= cs proven inductively.
	if flags&(entryKeyExt|entryValExt) == 0 {
		if voff < cs || bound < voff || bound > len(content) {
			return buf, errSegEntry
		}
		sink(buf, content[voff:bound], nil, nil)
	} else {
		val, ke, ve, ok := segEntryContent(page, flags, voff, bound, cs, len(content))
		if !ok {
			return buf, errSegEntry
		}
		if ke != nil {
			it := c.inlineT()
			if p > it-head4Size || p+kl != it || ke.Len <= uint32(it) {
				return buf, errSegEntry
			}
		}
		sink(buf, val, ke, ve)
	}
	sufLen := kl
	for i := 1; i < cnt; i++ {
		hdr := rem[:7]
		dflags := hdr[0]
		sh := int(le.Uint16(hdr[1:3]))
		u := int(le.Uint16(hdr[3:5]))
		vo := bound
		end := 7 + u
		if !validDeltaFlags(dflags) || sh > sufLen || end > len(rem) {
			return buf, errSegEntry
		}
		sufLen = sh + u
		ps := p + sh
		if u <= 32 && len(rem) >= 39 && ps+32 <= cap(buf) {
			dst := buf[ps : ps+32]
			le.PutUint64(dst[0:8], le.Uint64(rem[7:15]))
			le.PutUint64(dst[8:16], le.Uint64(rem[15:23]))
			le.PutUint64(dst[16:24], le.Uint64(rem[23:31]))
			le.PutUint64(dst[24:32], le.Uint64(rem[31:39]))
			buf = buf[:ps+u]
		} else {
			buf = append(buf[:ps], rem[7:end]...)
		}
		rem = rem[end:]
		if i < cnt-1 {
			if len(rem) < 7 {
				return buf, errSegEntry
			}
			bound = int(le.Uint16(rem[5:7]))
			if bound < vo || bound > len(content) {
				return buf, errSegEntry
			}
		} else {
			bound = groupEnd
			if bound < vo {
				return buf, errSegEntry
			}
		}
		if dflags&entryValExt == 0 {
			sink(buf, content[vo:bound], nil, nil)
		} else {
			if bound-vo != valExtSize {
				return buf, errSegEntry
			}
			veRef := getValExt(content[vo:])
			sink(buf, nil, nil, &veRef)
		}
	}
	return buf, nil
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
// by entry order, never by value address. Full-group bands dispatch 4
// independent restart groups in lockstep so out-of-order execution hides
// L1 load-to-use latency across large 64 KiB leaves.
func patchVOffs(p []byte, lim, belowIdx, deltaBelow, deltaRest int) {
	if belowIdx <= 0 {
		deltaBelow = deltaRest
	}
	if deltaBelow == 0 && deltaRest == 0 {
		return
	}
	nR := pageRestarts(p)
	if nR == 0 {
		return
	}
	if deltaBelow == deltaRest {
		patchGroupRangeVOffs(p, lim, 0, nR, uint16(deltaBelow))
		return
	}
	gi := 0
	j := 0
	for j < nR {
		cnt := int(p[lim+restartSize*j+2])
		if gi+cnt > belowIdx {
			break
		}
		gi += cnt
		j++
	}
	if j > 0 && deltaBelow != 0 {
		patchGroupRangeVOffs(p, lim, 0, j, uint16(deltaBelow))
	}
	if j < nR && gi < belowIdx {
		base := lim + restartSize*j
		off := int(le.Uint16(p[base:]))
		cnt := int(p[base+2])
		ub := uint16(deltaBelow)
		ur := uint16(deltaRest)
		r := p[off : off+5]
		kl := int(le.Uint16(r[1:3]))
		le.PutUint16(r[3:5], le.Uint16(r[3:5])+ub)
		gi++
		off += 5 + kl
		for i := 1; i < cnt; i++ {
			if gi >= belowIdx && deltaRest == 0 {
				return
			}
			e := p[off : off+7]
			u := int(le.Uint16(e[3:5]))
			ud := ur
			if gi < belowIdx {
				ud = ub
			}
			le.PutUint16(e[5:7], le.Uint16(e[5:7])+ud)
			gi++
			off += 7 + u
		}
		j++
	}
	if j < nR && deltaRest != 0 {
		patchGroupRangeVOffs(p, lim, j, nR, uint16(deltaRest))
	}
}

func patchGroupRangeVOffs(p []byte, lim, startGroup, endGroup int, ud uint16) {
	j := startGroup
	for ; j+4 <= endGroup; j += 4 {
		meta := p[lim+restartSize*j : lim+restartSize*(j+4)]
		off0, cnt0 := int(le.Uint16(meta[0:2])), int(meta[2])
		off1, cnt1 := int(le.Uint16(meta[4:6])), int(meta[6])
		off2, cnt2 := int(le.Uint16(meta[8:10])), int(meta[10])
		off3, cnt3 := int(le.Uint16(meta[12:14])), int(meta[14])
		common := min(min(cnt0, cnt1), min(cnt2, cnt3))
		if common < 1 {
			patch1GroupVOffs(p, off0, cnt0, ud)
			patch1GroupVOffs(p, off1, cnt1, ud)
			patch1GroupVOffs(p, off2, cnt2, ud)
			patch1GroupVOffs(p, off3, cnt3, ud)
			continue
		}
		r0 := p[off0 : off0+5]
		r1 := p[off1 : off1+5]
		r2 := p[off2 : off2+5]
		r3 := p[off3 : off3+5]
		kl0 := int(le.Uint16(r0[1:3]))
		kl1 := int(le.Uint16(r1[1:3]))
		kl2 := int(le.Uint16(r2[1:3]))
		kl3 := int(le.Uint16(r3[1:3]))
		le.PutUint16(r0[3:5], le.Uint16(r0[3:5])+ud)
		le.PutUint16(r1[3:5], le.Uint16(r1[3:5])+ud)
		le.PutUint16(r2[3:5], le.Uint16(r2[3:5])+ud)
		le.PutUint16(r3[3:5], le.Uint16(r3[3:5])+ud)
		off0 += 5 + kl0
		off1 += 5 + kl1
		off2 += 5 + kl2
		off3 += 5 + kl3
		for i := 1; i < common; i++ {
			e0 := p[off0 : off0+7]
			e1 := p[off1 : off1+7]
			e2 := p[off2 : off2+7]
			e3 := p[off3 : off3+7]
			u0 := int(le.Uint16(e0[3:5]))
			u1 := int(le.Uint16(e1[3:5]))
			u2 := int(le.Uint16(e2[3:5]))
			u3 := int(le.Uint16(e3[3:5]))
			le.PutUint16(e0[5:7], le.Uint16(e0[5:7])+ud)
			le.PutUint16(e1[5:7], le.Uint16(e1[5:7])+ud)
			le.PutUint16(e2[5:7], le.Uint16(e2[5:7])+ud)
			le.PutUint16(e3[5:7], le.Uint16(e3[5:7])+ud)
			off0 += 7 + u0
			off1 += 7 + u1
			off2 += 7 + u2
			off3 += 7 + u3
		}
		if cnt0 > common {
			patchDeltasVOffs(p, off0, cnt0-common, ud)
		}
		if cnt1 > common {
			patchDeltasVOffs(p, off1, cnt1-common, ud)
		}
		if cnt2 > common {
			patchDeltasVOffs(p, off2, cnt2-common, ud)
		}
		if cnt3 > common {
			patchDeltasVOffs(p, off3, cnt3-common, ud)
		}
	}
	for ; j < endGroup; j++ {
		base := lim + restartSize*j
		patch1GroupVOffs(p, int(le.Uint16(p[base:])), int(p[base+2]), ud)
	}
}

func patch1GroupVOffs(p []byte, off, cnt int, ud uint16) {
	if cnt <= 0 {
		return
	}
	r := p[off : off+5]
	kl := int(le.Uint16(r[1:3]))
	le.PutUint16(r[3:5], le.Uint16(r[3:5])+ud)
	patchDeltasVOffs(p, off+5+kl, cnt-1, ud)
}

func patchDeltasVOffs(p []byte, off, rem int, ud uint16) {
	for i := 0; i < rem; i++ {
		e := p[off : off+7]
		u := int(le.Uint16(e[3:5]))
		le.PutUint16(e[5:7], le.Uint16(e[5:7])+ud)
		off += 7 + u
	}
}

// groupIndexBase returns the page-wide index of group j's restart entry.
func groupIndexBase(p []byte, lim, j int) int {
	base := 0
	for g := 0; g < j; g++ {
		base += segRestartCnt(p, lim, g)
	}
	return base
}

// segCursor walks one group of a segregated page's key region,
// maintaining the post-prefix key suffix in sc.key. Only inline-key
// groups are walked; overflow singletons are handled at the restart.
type segCursor struct {
	p          []byte
	lim        int
	sc         *Scratch
	off, end   int
	idx        int
	s, u, voff int
	valExt     bool
}

func (cu *segCursor) startGroup(j int) {
	cu.off = segRestartOff(cu.p, cu.lim, j)
	rh := cu.p[cu.off : cu.off+5]
	kl := int(le.Uint16(rh[1:3]))
	cu.voff = int(le.Uint16(rh[3:5]))
	cu.s, cu.u = 0, kl
	cu.valExt = rh[0]&entryValExt != 0
	cu.end = cu.off + 5 + kl
	cu.idx = 0
	rem := cu.p[cu.off+5:]
	if kl <= 32 && len(rem) >= 32 && cap(cu.sc.key) >= 32 {
		dst := cu.sc.key[:32]
		le.PutUint64(dst[0:8], le.Uint64(rem[0:8]))
		le.PutUint64(dst[8:16], le.Uint64(rem[8:16]))
		le.PutUint64(dst[16:24], le.Uint64(rem[16:24]))
		le.PutUint64(dst[24:32], le.Uint64(rem[24:32]))
		cu.sc.key = cu.sc.key[:kl]
	} else {
		cu.sc.key = append(cu.sc.key[:0], rem[:kl]...)
	}
}

func (cu *segCursor) next() {
	cu.off = cu.end
	hdr := cu.p[cu.off : cu.off+7]
	cu.s = int(le.Uint16(hdr[1:3]))
	cu.u = int(le.Uint16(hdr[3:5]))
	cu.voff = int(le.Uint16(hdr[5:7]))
	cu.valExt = hdr[0]&entryValExt != 0
	cu.end = cu.off + 7 + cu.u
	cu.idx++
	cu.appendUns(cu.s, cu.u, cu.p[cu.off+7:])
}

func (cu *segCursor) appendUns(s, u int, rem []byte) {
	if u <= 32 && len(rem) >= 32 && s+32 <= cap(cu.sc.key) {
		dst := cu.sc.key[s : s+32]
		le.PutUint64(dst[0:8], le.Uint64(rem[0:8]))
		le.PutUint64(dst[8:16], le.Uint64(rem[8:16]))
		le.PutUint64(dst[16:24], le.Uint64(rem[16:24]))
		le.PutUint64(dst[24:32], le.Uint64(rem[24:32]))
		cu.sc.key = cu.sc.key[:s+u]
	} else {
		cu.sc.key = append(cu.sc.key[:s], rem[:u]...)
	}
}

func (cu *segCursor) uns() []byte { return cu.p[cu.off+7 : cu.off+7+cu.u] }

// segVlenAt computes the value-region content length of the entry at
// cursor position cu within group j of cnt entries.
func segVlenAt(p []byte, cu *segCursor, j, nR, cnt, lim int) int {
	if cu.idx < cnt-1 {
		return int(le.Uint16(p[cu.end+5:])) - cu.voff // next is a delta
	}
	if j+1 < nR {
		no := segRestartOff(p, lim, j+1)
		return int(le.Uint16(p[no+3:])) - cu.voff // next group's restart
	}
	return lim - cu.voff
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
func (l LeafSegregated) Delete(c *Config, page []byte, sc *Scratch, key []byte, tc TailCompare) ([]ExtentRef, bool, error) {
	sc.ensure(c)
	nR, p, lim, headsBase, prefixBase, ok := segLeafTable(c, page)
	if !ok {
		return nil, false, errSegTable
	}
	if nR == 0 {
		return nil, false, nil
	}
	tail := key
	if p > 0 {
		if len(key) < p || !bytes.Equal(key[:p], page[prefixBase:prefixBase+p]) {
			return nil, false, nil
		}
		tail = key[p:]
	}
	cs := c.contentStart()
	j, ok := segSeekTail(c, page, cs, nR, p, lim, headsBase, tail, tc)
	if !ok {
		return nil, false, errSegEntry
	}
	if j < 0 {
		return nil, false, nil
	}
	ce := c.contentEnd()
	dataEnd := pageDataEnd(page)
	cnt := segRestartCnt(page, lim, j)
	vb := vbase(page)
	off := segRestartOff(page, lim, j)

	if page[off]&entryKeyExt != 0 {
		// Overflow singleton: matches iff the restart comparison ties to
		// zero; the group dies with it.
		if cnt != 1 {
			return nil, false, errSegEntry // a marked restart must be a singleton
		}
		if cc, ok := segCmpRestartTail(c, page, off, p, cs, lim, tail, tc); !ok {
			return nil, false, errSegEntry
		} else if cc != 0 {
			return nil, false, nil
		}
		kl := int(le.Uint16(page[off+1:]))
		voffDel := segEntryVOff(page, off, true)
		giDel := groupIndexBase(page, lim, j)
		vlen := lim - voffDel
		if j+1 < nR {
			vlen = segEntryVOff(page, segRestartOff(page, lim, j+1), true) - voffDel
		}
		var freed []ExtentRef
		_, ke, ve, ok := segEntryContent(page, page[off], voffDel, voffDel+vlen, cs, lim)
		if !ok {
			return nil, false, errSegEntry
		}
		if ke != nil {
			freed = append(freed, freedFromKeyExt(c, *ke))
		}
		if ve != nil {
			freed = append(freed, *ve)
		}
		extCnt := ExtentCount(page)
		if extCnt < len(freed) {
			return nil, false, errSegShape
		}
		sz := 5 + kl
		segShiftData(page, lim, nR, off+sz, dataEnd, -sz, j+1)
		segRemoveGroupSlot(page, lim, headsBase, nR, j)
		putHeader(page, pageCount(page)-1, nR-1, dataEnd-sz, extCnt-len(freed))
		nR--
		if nR == 0 {
			le.PutUint16(page[ce-segPrefixLenSize:], 0)
			putVBase(page, 0)
			return freed, true, nil
		}
		newLim := lim + segRestartEntrySize
		copy(page[vb+vlen:voffDel+vlen], page[vb:voffDel])
		copy(page[vb+vlen+segRestartEntrySize:newLim], page[vb+vlen:lim])
		patchVOffs(page, newLim, giDel, vlen+segRestartEntrySize, segRestartEntrySize)
		putVBase(page, vb+vlen+segRestartEntrySize)
		return freed, true, nil
	}

	cu := segCursor{p: page, lim: lim, sc: sc}
	cu.startGroup(j)
	for !bytes.Equal(sc.key, tail) {
		if cu.idx == cnt-1 || bytes.Compare(sc.key, tail) > 0 {
			return nil, false, nil
		}
		cu.next()
	}
	voffDel := cu.voff
	giDel := groupIndexBase(page, lim, j) + cu.idx
	vlen := segVlenAt(page, &cu, j, nR, cnt, lim)
	var freed []ExtentRef
	if cu.valExt {
		r := getValExt(page[voffDel:])
		freed = append(freed, r)
	}
	extCnt := ExtentCount(page)
	if extCnt < len(freed) {
		return nil, false, errSegShape
	}
	slotRemoved := false

	// Key region.
	switch {
	case cu.idx == 0 && cnt == 1:
		sz := cu.end - cu.off
		segShiftData(page, lim, nR, cu.end, dataEnd, -sz, j+1)
		segRemoveGroupSlot(page, lim, headsBase, nR, j)
		putHeader(page, pageCount(page)-1, nR-1, dataEnd-sz, extCnt-len(freed))
		slotRemoved = true
		nR--
		if nR == 0 {
			// Emptied page: VBase is meaningless at Count == 0, and the
			// value-region end exceeds u16 at 64 KiB pages without
			// checksums — store 0 by convention and clear PrefixLen.
			le.PutUint16(page[ce-segPrefixLenSize:], 0)
			putVBase(page, 0)
			return freed, true, nil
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
		segShiftData(page, lim, nR, cu.end, dataEnd, delta, j+1)
		copy(page[start:], nb)
		segBumpRestartCnt(page, lim, j, -1)
		segPutHead(page, headsBase, j, sc.key)
		putHeader(page, pageCount(page)-1, nR, dataEnd+delta, extCnt-len(freed))
		sc.nb = nb[:0]

	case cu.idx == cnt-1:
		sz := cu.end - cu.off
		segShiftData(page, lim, nR, cu.end, dataEnd, -sz, j+1)
		segBumpRestartCnt(page, lim, j, -1)
		putHeader(page, pageCount(page)-1, nR, dataEnd-sz, extCnt-len(freed))

	default:
		start := cu.off
		sDel := cu.s
		sc.del = append(sc.del[:0], sc.key...)
		cu.next()
		sN := min(sDel, cu.s)
		sc.uns = append(sc.uns[:0], sc.del[sN:cu.s]...)
		sc.uns = append(sc.uns, cu.uns()...)
		nb := append(sc.nb[:0], sc.tmp[:segWriteDeltaRaw(sc.tmp, sN, sc.uns, cu.voff, cu.valExt)]...)
		sc.nb = nb[:0]
		delta := len(nb) - (cu.end - start)
		if dataEnd+delta > vb {
			return nil, false, nil
		}
		segShiftData(page, lim, nR, cu.end, dataEnd, delta, j+1)
		copy(page[start:], nb)
		segBumpRestartCnt(page, lim, j, -1)
		putHeader(page, pageCount(page)-1, nR, dataEnd+delta, extCnt-len(freed))
	}

	// Value region: close the hole, then absorb the freed table slot.
	// Post-splice, survivors at walk index < giDel are the entries whose
	// content sat below the hole.
	copy(page[vb+vlen:voffDel+vlen], page[vb:voffDel])
	addAll := 0
	newLim := lim
	if slotRemoved {
		newLim = lim + segRestartEntrySize
		copy(page[vb+vlen+segRestartEntrySize:newLim], page[vb+vlen:lim])
		addAll = segRestartEntrySize
	}
	patchVOffs(page, newLim, giDel, vlen+addAll, addAll)
	putVBase(page, vb+vlen+addAll)
	return freed, true, nil
}

// segEncContent assembles e's value-region content into sc.val. Inline
// keys only: overflow inserts are routed to the rebuild path before any
// encoder runs.
func segEncContent(sc *Scratch, e Entry) []byte {
	sc.val = sc.val[:0]
	if e.ValExt != nil {
		var raw [valExtSize]byte
		putValExt(raw[:], *e.ValExt)
		sc.val = append(sc.val, raw[:]...)
	} else {
		sc.val = append(sc.val, e.Val...)
	}
	return sc.val
}

// Insert splices e into its sorted position; false (page unchanged) when
// it does not fit. e.Key must be absent and full-length. Suffix bounds
// widen on success and never narrow.
func (l LeafSegregated) Insert(c *Config, page []byte, sc *Scratch, e Entry, tc TailCompare) (bool, error) {
	sc.ensure(c)
	nR, p, lim, headsBase, prefixBase, ok := segLeafTable(c, page)
	if !ok {
		return false, errSegTable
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
	if 5+residentLen(c, e)+segContentLen(e)+segRestartEntrySize+segPrefixLenSize > c.contentEnd()-c.contentStart() {
		// Larger than an empty page can hold; encoding it into scratch
		// would overrun before any fit check ran.
		return false, nil
	}
	if p > 0 && (len(e.Key) < p || !bytes.Equal(e.Key[:p], page[prefixBase:prefixBase+p])) {
		// New key breaks the page-wide shared prefix: rebuild with the
		// shorter prefix, staged so a failure leaves page untouched.
		return rebuildWithInsert(c, l, page, sc, e, tc)
	}
	tail := e.Key[p:]
	cs := c.contentStart()
	dataEnd := pageDataEnd(page)
	vb := vbase(page)
	j, ok := segSeekTail(c, page, cs, nR, p, lim, headsBase, tail, tc)
	if !ok {
		return false, errSegEntry
	}
	tbase := lim + restartSize*max(j, 0)
	targetOff := int(le.Uint16(page[tbase:]))
	if !within(targetOff, 5, cs, lim) {
		return false, errSegEntry
	}
	if int(page[tbase+2]) >= groupCap(c) ||
		e.KeyExt != nil || page[targetOff]&entryKeyExt != 0 {
		// The receiving group is at cap (one more bump risks the u8
		// count's wire bound), or overflow keys are involved (singletons
		// never share delta bytes): re-group the whole page instead.
		return rebuildWithInsert(c, l, page, sc, e, tc)
	}
	content := segEncContent(sc, e)
	vlen := len(content)
	sfxRV, hasSfx := boundRegionU64(c.SuffixWidth, e.Key)

	if j < 0 {
		// New head of group 0: e becomes the restart, the old restart
		// demotes; its value address is the insertion point, so no older
		// content sits below the hole and nothing needs patching.
		start := targetOff
		cu := segCursor{p: page, lim: lim, sc: sc}
		cu.startGroup(0)
		voffAt := cu.voff
		head0 := head4(tail)
		sc.del = append(sc.del[:0], sc.key...)
		nb := append(sc.nb[:0], sc.tmp[:segWriteRestartRaw(sc.tmp, tail, voffAt-vlen, e.ValExt != nil)]...)
		s1 := lcp(tail, sc.del)
		nb = append(nb, sc.tmp[:segWriteDeltaRaw(sc.tmp, s1, sc.del[s1:], voffAt, cu.valExt)]...)
		delta := len(nb) - (cu.end - start)
		sc.nb = nb[:0]
		if dataEnd+delta+vlen > vb {
			return false, nil
		}
		// The new entry is index 0: no older entry sits below the hole, so
		// nothing patches.
		segShiftData(page, lim, nR, cu.end, dataEnd, delta, 1)
		copy(page[start:], nb)
		segBumpRestartCnt(page, lim, 0, 1)
		le.PutUint32(page[headsBase:], head0)
		putHeader(page, pageCount(page)+1, nR, dataEnd+delta, ExtentCount(page)+b2i(e.ValExt != nil))
		segOpenValueHole(page, content, voffAt, vb)
		if hasSfx {
			widenSuffixBoundsU64(page, sfxRV)
		}
		return true, nil
	}

	cnt := segRestartCnt(page, lim, j)
	cu := segCursor{p: page, lim: lim, sc: sc}
	cu.startGroup(j)
	ord, l0 := compareLCP(sc.key, tail)
	if ord > 0 {
		return false, errSegShape
	}
	for cu.idx < cnt-1 {
		nextOff := cu.end
		hdr := page[nextOff : nextOff+7]
		ns := int(le.Uint16(hdr[1:3]))
		nu := int(le.Uint16(hdr[3:5]))
		rem := page[nextOff+7:]
		if ns <= l0 {
			cc, li := compareLCP(rem[:nu], tail[ns:])
			if cc > 0 {
				break
			}
			l0 = ns + li
		}
		cu.off = nextOff
		cu.s, cu.u = ns, nu
		cu.voff = int(le.Uint16(hdr[5:7]))
		cu.valExt = hdr[0]&entryValExt != 0
		cu.end = nextOff + 7 + nu
		cu.idx++
		cu.appendUns(ns, nu, rem)
	}
	// Value insertion point: the next entry's value address, page-wide.
	insIdx := cu.idx // predecessor's index within the group
	voffAt := lim
	if cu.idx < cnt-1 {
		voffAt = int(le.Uint16(page[cu.end+5:]))
	} else if j+1 < nR {
		no := segRestartOff(page, lim, j+1)
		voffAt = int(le.Uint16(page[no+3:]))
	}
	s := l0
	// New entry carries its final VOff; older content below the hole is
	// patched before the key splice, so the walk sees only old entries.
	nb := append(sc.nb[:0], sc.tmp[:segWriteDeltaRaw(sc.tmp, s, tail[s:], voffAt-vlen, e.ValExt != nil)]...)
	spliceEnd := cu.end
	delta := len(nb)
	if cu.idx < cnt-1 {
		cu.next()
		sN := lcp(tail, sc.key)
		// The successor's own content does not move (it sits at voffAt).
		nb = append(nb, sc.tmp[:segWriteDeltaRaw(sc.tmp, sN, sc.key[sN:], cu.voff, cu.valExt)]...)
		delta = len(nb) - (cu.end - spliceEnd)
		spliceEnd = cu.end
	}
	sc.nb = nb[:0]
	if dataEnd+delta+vlen > vb {
		return false, nil
	}
	// Pre-insert entries below the insertion index sit below the hole.
	giNew := groupIndexBase(page, lim, j) + insIdx + 1
	patchVOffs(page, lim, giNew, -vlen, 0)
	start := spliceEnd - (len(nb) - delta)
	segShiftData(page, lim, nR, spliceEnd, dataEnd, delta, j+1)
	copy(page[start:], nb)
	segBumpRestartCnt(page, lim, j, 1)
	putHeader(page, pageCount(page)+1, nR, dataEnd+delta, ExtentCount(page)+b2i(e.ValExt != nil))
	segOpenValueHole(page, content, voffAt, vb)
	if hasSfx {
		widenSuffixBoundsU64(page, sfxRV)
	}
	return true, nil
}
