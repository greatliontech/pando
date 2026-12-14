package node

import (
	"bytes"
	"fmt"
)

// BranchSegregated is the segregated branch layout — the leaf segregation
// lesson transferred: the separators' shared prefix stored once at the
// content end, an offsets-only directory (u16 x n+1, lengths from
// adjacent offsets, one sentinel naming the heap's extent), the suffix
// heap packed forward in key order, and the 8-byte-per-child pointer
// array backward below the prefix. A descend touches directory + heap;
// exactly one pointer-array read at the end. Segregation buys fanout
// where prefixes survive — the large-tree default.
//
// Directory offsets are heap-relative: growing the directory by a slot
// moves the heap base without invalidating a single stored offset.
type BranchSegregated struct{}

func (BranchSegregated) Type() byte { return PageBranchSegBase }

func segbDirBase(c *Config, n int) int  { return branchStart(c) + head4Size*n }
func segbHeapBase(c *Config, n int) int { return branchStart(c) + head4Size*n + 2*(n+1) }

func segbPageDirBase(c *Config, page []byte) int {
	if pageType(page) == PageBranchSegBuffer {
		return branchStart(c)
	}
	return segbDirBase(c, pageCount(page))
}

// errSegb* are the segregated family's verdicts: a directory, heap,
// prefix or pointer array past its region, a span outside the heap
// or too short for its reference, an index past the directory.
const (
	errSegbLayout StructError = "type 0x4 page: directory, heap, pointers or prefix overrun the content"
	errSegbSpan   StructError = "type 0x4 page: separator span outside the heap"
	errSegbIndex  StructError = "type 0x4 page: separator index past the directory"
)

// segbDir bounds a segregated-family page before anything is read
// through its directory: the separator count n, the prefix length p
// (the prefix occupies [ce-p, ce)), the heap base hb, the heap's
// extent heapEnd (the unmarked sentinel slot, heap-relative), the
// pointer array's base ptrBase (the array occupies [ptrBase, ce-p))
// and the content end. The directory must end at or below the pointer
// array, the heap must fit between them, and DataEnd must equal the
// heap's end; ok=false otherwise, the layout verdict named by the
// caller. Each slot i <= n is then in-page by construction; a span's
// own order is segbReadSpan's to check.
func segbDir(c *Config, page []byte) (n, p, dirBase, hb, heapEnd, ptrBase, ce int, ok bool) {
	return segbDirAt(c, page, head4Size)
}

func segbDirAt(c *Config, page []byte, headStride int) (n, p, dirBase, hb, heapEnd, ptrBase, ce int, ok bool) {
	if len(page) < c.PageSize {
		return 0, 0, 0, 0, 0, 0, 0, false
	}
	n = pageCount(page)
	p = pagePrefix(page)
	if n < 2 && p != 0 {
		return 0, 0, 0, 0, 0, 0, 0, false
	}
	ce = c.contentEnd()
	dirBase = branchStart(c) + headStride*n
	hb = dirBase + 2*(n+1)
	ptrBase = ce - p - 8*n
	// One compare bounds the prefix, optional heads, directory, and pointer
	// array too: a prefix past the content or an array below the directory both
	// pull the array's base under the heap's.
	if hb > ptrBase {
		return 0, 0, 0, 0, 0, 0, 0, false
	}
	var sentinelMarked bool
	heapEnd, sentinelMarked = segbSlotAt(page, dirBase, n)
	return n, p, dirBase, hb, heapEnd, ptrBase, ce, !sentinelMarked && hb+heapEnd <= ptrBase && pageDataEnd(page) == hb+heapEnd
}

// Fit is Build's dry run: how many of ps fit one page, no page written.
func (l BranchSegregated) Fit(c *Config, ps []Sep) int {
	fit, _, _ := segbFit(c, ps, head4Size, 0)
	return fit
}

// Build fills page from sorted separators and returns how many fit:
// the largest front fill whose separators fit under their own shared
// prefix. The page prefix and the fitting set interdepend — a longer
// fill shares a shorter prefix, so every span grows or holds as the
// fill grows — which makes a fill's cost monotone in its length, and
// one pass over the separators finds the largest that fits (a set
// below two stores no prefix). Suffix bounds, when declared, reset to
// the empty interval — the tree tier sets them from child bounds.
func (l BranchSegregated) Build(c *Config, page []byte, ps []Sep, p0 UnitID) int {
	return segbBuildInto(c, page, ps, p0, l.Type(), head4Size, 0)
}

// segbHeapMax bounds the suffix heap's extent: directory records are
// u16 heap offsets whose bit 15 is the overflow marker
// (REQ-format-branch-overflow-marker), so every offset — the sentinel
// naming the heap's end included — lives in 15 bits. At or below
// 32 KiB nodes the page bounds the heap first; above, this does, and a
// node holds as many separators as the bound admits.
const segbHeapMax = ovfMark - 1

// segbFitsAt reports whether one more separator (span sl) fits a page
// already holding fit separators and heap bytes under page prefix p:
// the directory (n+1 offsets), heap, pointer array and prefix within
// the content, and the heap within its offsets' domain. The first two
// separators always have the physical capacity promised by DeriveInlineT:
// bulk loading may need to spare the second for the next page.
func segbFitsAt(bs, ce, p, fit, heap, sl, headStride, reserve int) bool {
	if fit >= 2 {
		ce -= reserve
	}
	return bs+headStride*(fit+1)+2*(fit+2)+heap+sl+8*(fit+1)+p <= ce && heap+sl <= segbHeapMax
}

// segbPtrBase is the pointer array's low edge on a segregated page
// holding n separators under page prefix p: the array sits directly
// below the prefix at the content end, one 8-byte right-child pointer
// per separator (the leftmost child rides the header). The build, the
// in-place splices and the buffered page's trailer derive the edge
// here; the per-child indexing addresses the array from its high end.
func segbPtrBase(ce, p, n int) int {
	return ce - p - 8*n
}

// segbFit computes the largest front fill of ps that fits a segregated-family
// branch page, its resulting shared prefix length p, and whether any fitted
// separator carries an overflow key extent, clamping overflow lcp comparisons
// to <= inlineT - headStride without writing any page bytes.
func segbFit(c *Config, ps []Sep, headStride, reserve int) (fit, p int, hasOvf bool) {
	if len(ps) == 0 {
		return 0, 0, false
	}
	ce := c.contentEnd()
	bs := branchStart(c)
	slotStride := headStride + 10
	lim0 := ce - bs - 2
	lim := lim0
	inlineT, ovfCap := 0, 0
	base := 0
	firstKey := ps[0].Key
	if ps[0].KeyExt != nil {
		inlineT = c.inlineT()
		ovfCap = max(0, inlineT-headStride)
		if len(firstKey) > inlineT {
			firstKey = firstKey[:inlineT]
		}
	}
	for i := range ps {
		k := i + 1
		if k == 3 {
			lim = lim0 - reserve
		}
		sk := ps[i].Key
		rawLen := len(sk)
		itemOvf := ps[i].KeyExt != nil
		if itemOvf {
			if inlineT == 0 {
				inlineT = c.inlineT()
				ovfCap = max(0, inlineT-headStride)
			}
			if rawLen > inlineT {
				sk = sk[:inlineT]
				rawLen = inlineT
			}
			ovfCap = min(ovfCap, max(0, rawLen-headStride))
			rawLen += keyExtSize
		}
		seenOvf := hasOvf || itemOvf
		np := 0
		if k == 2 {
			a := firstKey
			if seenOvf && len(a) > ovfCap {
				a = a[:ovfCap]
			}
			np = lcp(a, sk)
		} else if k > 2 && p > 0 {
			pLim := p
			if seenOvf && pLim > ovfCap {
				pLim = ovfCap
			}
			if pLim > 0 {
				np = lcp(firstKey[:pLim], sk)
			}
		}
		nb := base + rawLen
		heap := nb - k*np
		if heap > segbHeapMax || slotStride*k+heap+np > lim {
			break
		}
		fit, p, base, hasOvf = k, np, nb, seenOvf
	}
	return fit, p, hasOvf
}

// segbBuildInto is the segregated build body, shared with the buffered
// variant (headStride == head4Size on 0x04, 0 on 0x05).
func segbBuildInto(c *Config, page []byte, ps []Sep, p0 UnitID, typ byte, headStride, reserve int) int {
	clear(page[:headerSize])
	if c.SuffixWidth > 0 {
		resetSuffixBounds(page)
	}
	ce := c.contentEnd()
	bs := branchStart(c)
	fit, p, hasOvf := segbFit(c, ps, headStride, reserve)
	if p > 0 {
		copy(page[ce-p:ce], ps[0].Key[:p])
	}
	dirBase := bs + headStride*fit
	dirEnd := dirBase + 2*(fit+1)
	ho := 0
	ptrBase := segbPtrBase(ce, p, fit)
	if !hasOvf {
		if headStride > 0 {
			for i := 0; i < fit; i++ {
				suf := ps[i].Key[p:]
				if len(suf) >= 4 {
					le.PutUint32(page[bs+head4Size*i:], be.Uint32(suf))
				} else {
					putHead4(page[bs+head4Size*i:], suf)
				}
				le.PutUint16(page[dirBase+2*i:], uint16(ho))
				le.PutUint64(page[ptrBase+8*i:], uint64(ps[i].Ptr))
				copyShort(page[dirEnd+ho:], suf)
				ho += len(suf)
			}
		} else {
			for i := 0; i < fit; i++ {
				suf := ps[i].Key[p:]
				le.PutUint16(page[dirBase+2*i:], uint16(ho))
				le.PutUint64(page[ptrBase+8*i:], uint64(ps[i].Ptr))
				copyShort(page[dirEnd+ho:], suf)
				ho += len(suf)
			}
		}
	} else {
		inlineT := c.inlineT()
		for i, s := range ps[:fit] {
			raw := uint16(ho)
			if s.KeyExt != nil {
				raw |= ovfMark
				res := min(len(s.Key), inlineT) - p
				suf := s.Key[p : p+res]
				if headStride > 0 {
					putHead4(page[bs+head4Size*i:], suf)
				}
				copy(page[dirEnd+ho:], suf)
				putKeyExt(page[dirEnd+ho+res:], *s.KeyExt)
				ho += res + keyExtSize
			} else {
				suf := s.Key[p:]
				if headStride > 0 {
					putHead4(page[bs+head4Size*i:], suf)
				}
				copyShort(page[dirEnd+ho:], suf)
				ho += len(suf)
			}
			le.PutUint16(page[dirBase+2*i:], raw)
			le.PutUint64(page[ptrBase+8*i:], uint64(s.Ptr))
		}
	}
	le.PutUint16(page[dirBase+2*fit:], uint16(ho)) // sentinel offset
	clear(page[dirEnd+ho : ptrBase])
	clear(page[ce:c.PageSize])
	putBranchHeader(c, page, typ, fit, dirEnd+ho, p, p0)
	return fit
}

// segbSlotAt reads directory slot i from dirBase: the heap-relative offset and
// the overflow marker. The sentinel slot (i == n) is never marked.
func segbSlotAt(page []byte, dirBase, i int) (off int, ovf bool) {
	raw := int(le.Uint16(page[dirBase+2*i:]))
	return raw &^ ovfMark, raw&ovfMark != 0
}

// segbSlot reads directory slot i using page's layout and current separator count.
func segbSlot(c *Config, page []byte, i int) (off int, ovf bool) {
	return segbSlotAt(page, segbPageDirBase(c, page), i)
}

// segbHasMarked reports whether any resident separator is an overflow
// form — the segregated splice refuses those pages (the tree rebuilds).
// Caller has already bounded [dirBase, dirBase+2*(n+1)] via segbDirAt.
func segbHasMarked(page []byte, dirBase, n int) bool {
	i := 0
	for ; i+4 <= n; i += 4 {
		if le.Uint64(page[dirBase+2*i:])&0x8000800080008000 != 0 {
			return true
		}
	}
	for ; i < n; i++ {
		if int(le.Uint16(page[dirBase+2*i:]))&ovfMark != 0 {
			return true
		}
	}
	return false
}

// segbReadSpan reads slot i's prefix-stripped suffix span (including the
// trailing key-extent reference when ovf is true) in a single adjacent u16-pair
// load, returning ok=false when the span is unordered or overruns heapEnd.
func segbReadSpan(page []byte, dirBase, i, hb, heapEnd int) (span []byte, ovf, ok bool) {
	pair := le.Uint32(page[dirBase+2*i:])
	off := int(pair) & 0x7fff
	end := int(pair>>16) & 0x7fff
	if off > end || end > heapEnd {
		return nil, false, false
	}
	return page[hb+off : hb+end], pair&ovfMark != 0, true
}

// segbOpenOvfSpan splits a marked span bounded by segbReadSpan into its
// resident suffix and trailing key-extent reference, validating that the
// resident cut lands exactly at inlineT (with at least headStride post-prefix
// bytes) and that the extent length exceeds inlineT.
func segbOpenOvfSpan(c *Config, span []byte, p, headStride int) ([]byte, KeyExtentRef, bool) {
	if len(span) < keyExtSize {
		return nil, KeyExtentRef{}, false
	}
	it := c.inlineT()
	sufLen := len(span) - keyExtSize
	if p > it-headStride || p+sufLen != it {
		return nil, KeyExtentRef{}, false
	}
	ke := getKeyExt(span[sufLen:])
	if ke.Len <= uint32(it) {
		return nil, KeyExtentRef{}, false
	}
	return span[:sufLen], ke, true
}

// segbCmpOvfSpan orders a marked span bounded by segbReadSpan against the
// prefix-stripped probe t, validating the resident cut T and resolving ties
// past T through tc.
func segbCmpOvfSpan(c *Config, span []byte, p, headStride int, t []byte, tc TailCompare) (int, bool) {
	suf, ke, ok := segbOpenOvfSpan(c, span, p, headStride)
	if !ok {
		return 0, false
	}
	return cmpOvf(suf, ke, t, tc), true
}

// findIdx returns the insertion index for the prefix-stripped key t —
// the first separator ordering >= t — and whether that separator
// matched exactly. Binary search compares contiguous 4-byte post-prefix
// separator heads first and touches the offset directory and suffix heap
// only on 32-bit ties.
func (l BranchSegregated) findIdx(c *Config, page []byte, n, p, dirBase, hb, heapEnd int, t []byte, tc TailCompare) (int, bool, error) {
	bs := dirBase - head4Size*n
	heads := page[bs:dirBase]
	pt := head4(t)
	lo := lowerBoundHead4(heads, pt)
	if lo == n || getHead4At(heads, lo) != pt {
		return lo, false, nil
	}
	return segbFindIdxTie(c, page, n, p, dirBase, hb, heapEnd, heads, lo, pt, t, tc)
}

func segbFindIdxTie(c *Config, page []byte, n, p, dirBase, hb, heapEnd int, heads []byte, lo int, pt uint32, t []byte, tc TailCompare) (int, bool, error) {
	if lo+1 == n || getHead4At(heads, lo+1) != pt {
		span, ovf, ok := segbReadSpan(page, dirBase, lo, hb, heapEnd)
		if !ok {
			return 0, false, errSegbSpan
		}
		var cc int
		if !ovf {
			cc = bytes.Compare(span, t)
		} else {
			cc, ok = segbCmpOvfSpan(c, span, p, head4Size, t, tc)
			if !ok {
				return 0, false, errSegbSpan
			}
		}
		if cc == 0 {
			return lo, true, nil
		}
		if cc < 0 {
			return lo + 1, false, nil
		}
		return lo, false, nil
	}
	hi := n - 1
	for lo <= hi {
		m := int(uint(lo+hi) >> 1)
		if getHead4At(heads, m) > pt {
			hi = m - 1
			continue
		}
		span, ovf, ok := segbReadSpan(page, dirBase, m, hb, heapEnd)
		if !ok {
			return 0, false, errSegbSpan
		}
		var cc int
		if !ovf {
			cc = bytes.Compare(span, t)
		} else {
			cc, ok = segbCmpOvfSpan(c, span, p, head4Size, t, tc)
			if !ok {
				return 0, false, errSegbSpan
			}
		}
		if cc == 0 {
			return m, true, nil
		}
		if cc < 0 {
			lo = m + 1
		} else {
			hi = m - 1
		}
	}
	return lo, false, nil
}

func segbFindIdxNoHeads(c *Config, page []byte, n, p, dirBase, hb, heapEnd int, t []byte, tc TailCompare) (int, bool, error) {
	lo, hi := 0, n-1
	for lo <= hi {
		m := int(uint(lo+hi) >> 1)
		span, ovf, ok := segbReadSpan(page, dirBase, m, hb, heapEnd)
		if !ok {
			return 0, false, errSegbSpan
		}
		var cc int
		if !ovf {
			cc = bytes.Compare(span, t)
		} else {
			cc, ok = segbCmpOvfSpan(c, span, p, 0, t, tc)
			if !ok {
				return 0, false, errSegbSpan
			}
		}
		if cc == 0 {
			return m, true, nil
		}
		if cc < 0 {
			lo = m + 1
		} else {
			hi = m - 1
		}
	}
	return lo, false, nil
}

// Descend returns the child covering key.
func (l BranchSegregated) Descend(c *Config, page []byte, key []byte, tc TailCompare) (UnitID, error) {
	_, child, err := segbDescendIdx(c, page, key, tc, head4Size)
	return child, err
}

// DescendIdx is Descend returning also the separator index whose pointer
// was taken; -1 names the below-first-separator child.
func (l BranchSegregated) DescendIdx(c *Config, page []byte, key []byte, tc TailCompare) (int, UnitID, error) {
	return segbDescendIdx(c, page, key, tc, head4Size)
}

func segbDescendIdx(c *Config, page []byte, key []byte, tc TailCompare, headStride int) (int, UnitID, error) {
	n, p, dirBase, hb, heapEnd, _, ce, ok := segbDirAt(c, page, headStride)
	if !ok {
		return 0, 0, errSegbLayout
	}
	if n == 0 {
		return -1, ptr0(c, page), nil
	}
	t := key
	if p > 0 {
		prefix := page[ce-p : ce]
		switch gatePrefix(key, prefix) {
		case -1:
			return -1, ptr0(c, page), nil
		case 1:
			return n - 1, UnitID(le.Uint64(page[ce-p-8:])), nil
		}
		t = key[p:]
	}
	var (
		i     int
		exact bool
		err   error
	)
	if headStride > 0 {
		heads := page[dirBase-head4Size*n : dirBase]
		pt := head4(t)
		i = lowerBoundHead4(heads, pt)
		if i < n && getHead4At(heads, i) == pt {
			i, exact, err = segbFindIdxTie(c, page, n, p, dirBase, hb, heapEnd, heads, i, pt, t, tc)
		}
	} else {
		i, exact, err = segbFindIdxNoHeads(c, page, n, p, dirBase, hb, heapEnd, t, tc)
	}
	if err != nil {
		return 0, 0, err
	}
	if !exact {
		i--
	}
	if i < 0 {
		return -1, ptr0(c, page), nil
	}
	return i, UnitID(le.Uint64(page[ce-p-8*(n-i):])), nil
}

// Ptr0 is the below-first-separator child pointer.
func (l BranchSegregated) Ptr0(c *Config, page []byte) UnitID { return ptr0(c, page) }

// SetChild overwrites separator idx's child pointer in place; idx -1
// names the below-first-separator pointer. Legal only on a writable
// (open-batch) page — an in-place write to a committed page would
// violate the copy-on-write invariant. A foreign page or an
// out-of-range idx is a caller bug and panics: a silent misdirected
// 8-byte write would corrupt the page.
func (l BranchSegregated) SetChild(c *Config, page []byte, idx int, child UnitID) {
	segbSetChild(c, page, l.Type(), idx, child)
}

// segbSetChild is the shared core behind both segregated-family
// SetChilds; want is the caller layout's type byte — the guard is
// per-layout so a buffered page through the plain layout (or the
// reverse) still panics as a wiring bug.
func segbSetChild(c *Config, page []byte, want byte, idx int, child UnitID) {
	if len(page) < c.PageSize || !owns(page, want) || idx >= pageCount(page) {
		if len(page) < headerSize {
			panic(fmt.Sprintf("node: SetChild on %d-byte page (want %#x), idx %d", len(page), want, idx))
		}
		panic(fmt.Sprintf("node: SetChild on type %#x page (want %#x), idx %d of %d (len %d)", pageType(page), want, idx, pageCount(page), len(page)))
	}
	if idx < 0 {
		putPtr0(c, page, child)
		return
	}
	ce := c.contentEnd()
	n := pageCount(page)
	p := pagePrefix(page)
	le.PutUint64(page[ce-p-8*(n-idx):], uint64(child))
}

// DecodeAll walks every separator in order. Keys are assembled into kb
// (page prefix plus heap suffix), valid only until the next call, as is
// the per-call reference storage; overflow separators surface their
// resident bytes — absolute key bytes from 0 to T.
//
// Deliberately duplicates SepAt's decode body — same rationale as the
// plain layout's DecodeAll: the shared-core form measured 3-4x on this
// walk and put an unconditional alloc into SepAt.
// TestSepAtMatchesDecodeAll pins the two bodies against drift.
func (l BranchSegregated) DecodeAll(c *Config, page []byte, kb *[]byte, sink func(s Sep)) error {
	return segbDecodeAll(c, page, kb, sink, head4Size)
}

func segbDecodeAll(c *Config, page []byte, kb *[]byte, sink func(s Sep), headStride int) error {
	n, p, dirBase, hb, heapEnd, ptrBase, ce, ok := segbDirAt(c, page, headStride)
	if !ok {
		return errSegbLayout
	}
	content := page[:ce:ce]
	if p == 0 {
		for i := 0; i < n; i++ {
			span, ovf, ok := segbReadSpan(content, dirBase, i, hb, heapEnd)
			if !ok {
				return errSegbSpan
			}
			s := Sep{Ptr: UnitID(le.Uint64(content[ptrBase+8*i:]))}
			if ovf {
				var ke KeyExtentRef
				span, ke, ok = segbOpenOvfSpan(c, span, 0, headStride)
				if !ok {
					return errSegbSpan
				}
				s.KeyExt = &ke
			}
			s.Key = span
			sink(s)
		}
		return nil
	}
	buf := *kb
	if cap(buf) < p+128 {
		buf = make([]byte, 0, max(128, p+128))
	} else {
		buf = buf[:0]
	}
	buf = append(buf, content[ce-p:ce]...)
	for i := 0; i < n; i++ {
		span, ovf, ok := segbReadSpan(content, dirBase, i, hb, heapEnd)
		if !ok {
			return errSegbSpan
		}
		s := Sep{Ptr: UnitID(le.Uint64(content[ptrBase+8*i:]))}
		if ovf {
			var ke KeyExtentRef
			span, ke, ok = segbOpenOvfSpan(c, span, p, headStride)
			if !ok {
				return errSegbSpan
			}
			s.KeyExt = &ke
		}
		if sl := len(span); sl <= 32 && cap(span) >= 32 && p+32 <= cap(buf) {
			src := span[:32]
			dst := buf[p : p+32]
			le.PutUint64(dst[0:8], le.Uint64(src[0:8]))
			le.PutUint64(dst[8:16], le.Uint64(src[8:16]))
			le.PutUint64(dst[16:24], le.Uint64(src[16:24]))
			le.PutUint64(dst[24:32], le.Uint64(src[24:32]))
			buf = buf[:p+sl]
		} else {
			buf = append(buf[:p], span...)
		}
		s.Key = buf
		sink(s)
	}
	*kb = buf
	return nil
}

// InsertSep splices s in; false when it does not fit or s.Key falls
// outside the page prefix's key space (the local splice cannot change an
// established prefix — the tree rebuilds instead). s.Key must be absent.
// The page must have been initialized by Build.
func (l BranchSegregated) InsertSep(c *Config, page []byte, s Sep, tc TailCompare) (bool, error) {
	return segbInsertSepBody(c, page, l.Type(), s, tc, head4Size, 0)
}

// segbInsertSepBody is the splice body shared by the segregated family;
// want is the caller layout's type byte — the foreign-page guard is
// per layout (the buffered variant adds its own preconditions before
// delegating). False on a page never Built or of another layout.
func segbInsertSepBody(c *Config, page []byte, want byte, s Sep, tc TailCompare, headStride, reserve int) (bool, error) {
	if !owns(page, want) {
		return false, nil
	}
	n, p, dirBase, hb, heapEnd, ptrBase, ce, ok := segbDirAt(c, page, headStride)
	if !ok {
		return false, errSegbLayout
	}
	if s.KeyExt != nil || segbHasMarked(page, dirBase, n) {
		// Marked cells route through Build: the tree rebuilds the page.
		return false, nil
	}
	bs := branchStart(c)
	if p > 0 && gatePrefix(s.Key, page[ce-p:ce]) != 0 {
		return false, nil
	}
	t := s.Key[p:]
	sl := len(t)
	if !segbFitsAt(bs, ce, p, n, heapEnd, sl, headStride, reserve) {
		return false, nil
	}
	var (
		i     int
		exact bool
		err   error
	)
	if headStride > 0 {
		i, exact, err = (BranchSegregated{}).findIdx(c, page, n, p, dirBase, hb, heapEnd, t, tc)
	} else {
		i, exact, err = segbFindIdxNoHeads(c, page, n, p, dirBase, hb, heapEnd, t, tc)
	}
	if err != nil {
		return false, err
	}
	if exact {
		return false, nil
	}
	segbSpliceSep(page, bs, n, dirBase, hb, heapEnd, ptrBase, headStride, i, t, s.Ptr)
	return true, nil
}

func segbSpliceSep(page []byte, bs, n, dirBase, hb, heapEnd, ptrBase, headStride, i int, t []byte, ptr UnitID) {
	if len(t) > 256 {
		segbSpliceSepLarge(page, bs, n, dirBase, hb, heapEnd, ptrBase, headStride, i, t, ptr)
		return
	}
	var tStack [256]byte
	copy(tStack[:len(t)], t)
	segbSpliceSepStaged(page, bs, n, dirBase, hb, heapEnd, ptrBase, headStride, i, tStack[:len(t)], head4(t), ptr)
}

//go:noinline
func segbSpliceSepLarge(page []byte, bs, n, dirBase, hb, heapEnd, ptrBase, headStride, i int, t []byte, ptr UnitID) {
	var tStack [segbHeapMax]byte
	copy(tStack[:len(t)], t)
	segbSpliceSepStaged(page, bs, n, dirBase, hb, heapEnd, ptrBase, headStride, i, tStack[:len(t)], head4(t), ptr)
}

func segbSpliceSepStaged(page []byte, bs, n, dirBase, hb, heapEnd, ptrBase, headStride, i int, stagedT []byte, head uint32, ptr UnitID) {
	sl := len(stagedT)
	relOff := int(le.Uint16(page[dirBase+2*i:]))
	growth := headStride + 2
	// Heap shifts right by growth (optional 4B head + 2B offset slot).
	copy(page[hb+growth+relOff+sl:hb+growth+heapEnd+sl], page[hb+relOff:hb+heapEnd])
	copy(page[hb+growth:hb+growth+relOff], page[hb:hb+relOff])
	copy(page[hb+growth+relOff:], stagedT)
	newDirBase := dirBase + headStride
	copy(page[newDirBase+2*(i+1):newDirBase+2*(n+2)], page[dirBase+2*i:dirBase+2*(n+1)])
	if headStride > 0 {
		copy(page[newDirBase:newDirBase+2*i], page[dirBase:dirBase+2*i])
	}
	le.PutUint16(page[newDirBase+2*i:], uint16(relOff))
	uSl := uint16(sl)
	for off := newDirBase + 2*(i+1); off <= newDirBase+2*(n+1); off += 2 {
		le.PutUint16(page[off:], le.Uint16(page[off:])+uSl)
	}
	if headStride > 0 {
		copy(page[bs+head4Size*(i+1):bs+head4Size*(n+1)], page[bs+head4Size*i:bs+head4Size*n])
		le.PutUint32(page[bs+head4Size*i:], head)
	}
	// Pointer array: entries [0,i) slide down 8.
	copy(page[ptrBase-8:ptrBase-8+8*i], page[ptrBase:ptrBase+8*i])
	le.PutUint64(page[ptrBase-8+8*i:], uint64(ptr))
	le.PutUint16(page[2:], uint16(n+1))
	le.PutUint16(page[6:], uint16(hb+growth+heapEnd+sl))
}

// SepCount is the separator count (children = SepCount + 1).
func (BranchSegregated) SepCount(c *Config, page []byte) int { return pageCount(page) }

// ChildAt returns child pointer ci in [0, SepCount] without materializing
// separator keys.
func (l BranchSegregated) ChildAt(c *Config, page []byte, ci int) (UnitID, error) {
	return segbChildAt(c, page, ci, head4Size)
}

func segbChildAt(c *Config, page []byte, ci, headStride int) (UnitID, error) {
	if len(page) < c.PageSize {
		return 0, errSegbLayout
	}
	n, p, ce := pageCount(page), pagePrefix(page), c.contentEnd()
	if n < 2 && p != 0 {
		return 0, errSegbLayout
	}
	dirBase := branchStart(c) + headStride*n
	hb, ptrBase := dirBase+2*(n+1), ce-p-8*n
	if hb > ptrBase {
		return 0, errSegbLayout
	}
	heapEnd, sentinelMarked := segbSlotAt(page, dirBase, n)
	if sentinelMarked || hb+heapEnd > ptrBase || pageDataEnd(page) != hb+heapEnd {
		return 0, errSegbLayout
	}
	if ci < 0 || ci > n {
		return 0, errSegbIndex
	}
	if ci == 0 {
		return ptr0(c, page), nil
	}
	i := ci - 1
	span, ovf, ok := segbReadSpan(page, dirBase, i, hb, heapEnd)
	if !ok {
		return 0, errSegbSpan
	}
	if ovf {
		if _, _, ok = segbOpenOvfSpan(c, span, p, headStride); !ok {
			return 0, errSegbSpan
		}
	}
	return UnitID(le.Uint64(page[ce-p-8*(n-i):])), nil
}

// SepAt returns separator i without decoding its neighbours: the key
// materializes into kb when the page carries a shared prefix (the
// stored cell is the suffix), otherwise borrows the page; overflow
// separators surface resident bytes plus the reference — DecodeAll's
// contract for the same index.
func (l BranchSegregated) SepAt(c *Config, page []byte, i int, kb *[]byte) (Sep, error) {
	return segbSepAt(c, page, i, kb, head4Size)
}

func segbSepAt(c *Config, page []byte, i int, kb *[]byte, headStride int) (Sep, error) {
	// segbDirAt's and segbReadSpan's bodies in line: the cursor reads one
	// separator per sibling through here (the call layers measured).
	if len(page) < c.PageSize {
		return Sep{}, errSegbLayout
	}
	n, p, ce := pageCount(page), pagePrefix(page), c.contentEnd()
	if n < 2 && p != 0 {
		return Sep{}, errSegbLayout
	}
	dirBase := branchStart(c) + headStride*n
	hb, ptrBase := dirBase+2*(n+1), ce-p-8*n
	if hb > ptrBase {
		return Sep{}, errSegbLayout
	}
	heapEnd, sentinelMarked := segbSlotAt(page, dirBase, n)
	if sentinelMarked || hb+heapEnd > ptrBase || pageDataEnd(page) != hb+heapEnd {
		return Sep{}, errSegbLayout
	}
	if i < 0 || i >= n {
		return Sep{}, errSegbIndex
	}
	span, ovf, ok := segbReadSpan(page, dirBase, i, hb, heapEnd)
	if !ok {
		return Sep{}, errSegbSpan
	}
	s := Sep{Ptr: UnitID(le.Uint64(page[ce-p-8*(n-i):]))}
	if ovf {
		var ke KeyExtentRef
		span, ke, ok = segbOpenOvfSpan(c, span, p, headStride)
		if !ok {
			return Sep{}, errSegbSpan
		}
		s.KeyExt = &ke
	}
	if p > 0 {
		*kb = append((*kb)[:0], page[ce-p:ce]...)
		*kb = append(*kb, span...)
		s.Key = *kb
	} else {
		s.Key = span
	}
	return s, nil
}

func materializeSegbSep(pfx, span []byte, dst *[]byte) []byte {
	total := len(pfx) + len(span)
	if total == 0 {
		if *dst != nil {
			return (*dst)[:0]
		}
		var b [0]byte
		return b[:0:0]
	}
	var out []byte
	if cap(*dst) < total {
		out = make([]byte, total)
	} else {
		out = (*dst)[:total]
	}
	copy(out, pfx)
	copy(out[len(pfx):], span)
	*dst = out[:0]
	return out
}

// SegbChildBounds resolves child ci's bounding resident separator keys
// (separator ci-1 when needLo, separator ci when needHi) on a 0x04 or 0x05
// segregated-family branch page in a single directory pass without reading
// child pointers, materializing each requested resident key as a non-nil slice
// into loDst / hiDst. When both needLo and needHi are set, loDst and hiDst must
// have disjoint backing arrays, and neither may alias page.
func SegbChildBounds(
	c *Config,
	page []byte,
	ci int,
	needLo, needHi bool,
	loDst, hiDst *[]byte,
) (lo []byte, loKE KeyExtentRef, hasLoKE bool, hi []byte, hiKE KeyExtentRef, hasHiKE bool, err error) {
	if len(page) < c.PageSize {
		return nil, KeyExtentRef{}, false, nil, KeyExtentRef{}, false, errSegbLayout
	}
	headStride := 0
	switch page[0] {
	case PageBranchSegBase:
		headStride = head4Size
	case PageBranchSegBuffer:
	default:
		return nil, KeyExtentRef{}, false, nil, KeyExtentRef{}, false, errSegbLayout
	}
	n, p, dirBase, hb, heapEnd, _, ce, ok := segbDirAt(c, page, headStride)
	if !ok {
		return nil, KeyExtentRef{}, false, nil, KeyExtentRef{}, false, errSegbLayout
	}
	if ci < 0 || ci > n {
		return nil, KeyExtentRef{}, false, nil, KeyExtentRef{}, false, errSegbIndex
	}
	var pfx []byte
	if p > 0 {
		pfx = page[ce-p : ce]
	}
	if needLo {
		i := ci - 1
		if i < 0 || i >= n {
			return nil, KeyExtentRef{}, false, nil, KeyExtentRef{}, false, errSegbIndex
		}
		span, ovf, spanOK := segbReadSpan(page, dirBase, i, hb, heapEnd)
		if !spanOK {
			return nil, KeyExtentRef{}, false, nil, KeyExtentRef{}, false, errSegbSpan
		}
		if ovf {
			span, loKE, spanOK = segbOpenOvfSpan(c, span, p, headStride)
			if !spanOK {
				return nil, KeyExtentRef{}, false, nil, KeyExtentRef{}, false, errSegbSpan
			}
			hasLoKE = true
		}
		lo = materializeSegbSep(pfx, span, loDst)
	}
	if needHi {
		if ci < 0 || ci >= n {
			return nil, KeyExtentRef{}, false, nil, KeyExtentRef{}, false, errSegbIndex
		}
		span, ovf, spanOK := segbReadSpan(page, dirBase, ci, hb, heapEnd)
		if !spanOK {
			return nil, KeyExtentRef{}, false, nil, KeyExtentRef{}, false, errSegbSpan
		}
		if ovf {
			span, hiKE, spanOK = segbOpenOvfSpan(c, span, p, headStride)
			if !spanOK {
				return nil, KeyExtentRef{}, false, nil, KeyExtentRef{}, false, errSegbSpan
			}
			hasHiKE = true
		}
		hi = materializeSegbSep(pfx, span, hiDst)
	}
	return lo, loKE, hasLoKE, hi, hiKE, hasHiKE, nil
}

// OvfSepMustBeLess evaluates whether an overflow separator with resident
// prefix ovfPrefix (full key ovfPrefix || tail, len(tail) >= 1) is strictly
// less than bound without reading its extent tail. It returns (disarm, ok),
// where ok=false means ovfFull >= bound is guaranteed (structural corruption)
// and disarm=true means bound begins with ovfPrefix and extends past it.
func OvfSepMustBeLess(ovfPrefix, bound []byte) (disarm, ok bool) {
	if bytes.Compare(ovfPrefix, bound) >= 0 {
		return false, false
	}
	if bytes.HasPrefix(bound, ovfPrefix) {
		return true, true
	}
	return false, true
}

// OvfSepMustBeGreater evaluates whether an overflow separator with resident
// prefix ovfPrefix (full key ovfPrefix || tail, len(tail) >= 1) is strictly
// greater than bound without reading its extent tail. It returns (disarm, ok),
// where ok=false means ovfFull < bound is guaranteed (structural corruption)
// and disarm=true means bound begins with ovfPrefix and extends past it.
func OvfSepMustBeGreater(ovfPrefix, bound []byte) (disarm, ok bool) {
	k := min(len(ovfPrefix), len(bound))
	if cmp := bytes.Compare(ovfPrefix[:k], bound[:k]); cmp != 0 {
		return false, cmp > 0
	}
	if len(bound) > len(ovfPrefix) {
		return true, true
	}
	return false, true
}

const errFenceOrder StructError = "branch child routing fence out of order"

func comparePrefixSuf(prefix, suf, b []byte) int {
	if len(prefix) > 0 {
		if len(b) < len(prefix) {
			if c := bytes.Compare(prefix[:len(b)], b); c != 0 {
				return c
			}
			return 1
		}
		if c := bytes.Compare(prefix, b[:len(prefix)]); c != 0 {
			return c
		}
		b = b[len(prefix):]
	}
	return bytes.Compare(suf, b)
}

func ovfPrefixSufMustBeLess(prefix, suf, bound []byte) (disarm, ok bool) {
	if len(prefix) > 0 {
		k := min(len(prefix), len(bound))
		if cmp := bytes.Compare(prefix[:k], bound[:k]); cmp != 0 {
			return false, cmp < 0
		}
		if len(bound) < len(prefix) {
			return false, false
		}
		bound = bound[len(prefix):]
	}
	return OvfSepMustBeLess(suf, bound)
}

func ovfPrefixSufMustBeGreater(prefix, suf, bound []byte) (disarm, ok bool) {
	if len(prefix) > 0 {
		k := min(len(prefix), len(bound))
		if cmp := bytes.Compare(prefix[:k], bound[:k]); cmp != 0 {
			return false, cmp > 0
		}
		if len(bound) < len(prefix) {
			return false, true
		}
		bound = bound[len(prefix):]
	}
	return OvfSepMustBeGreater(suf, bound)
}

func segbScanHead4Pivots(heads []byte, n, childIdx int, loP, hiP uint32) (loAtPrev int, sawLoTie, ok bool) {
	for loH, hiH := 0, n; loH < hiH; {
		m := (loH + hiH) >> 1
		hm := getHead4At(heads, m)
		if m < childIdx {
			if hm > loP {
				return 0, false, false
			}
			if m == childIdx-1 {
				loAtPrev = loH
			} else if hm == loP {
				sawLoTie = true
			}
			loH = m + 1
		} else {
			if hm < hiP {
				return 0, false, false
			}
			hiH = m
		}
	}
	return loAtPrev, sawLoTie, true
}

func segbLowerBoundLoP(heads []byte, childIdx int, loP, hiP uint32, loAtPrev int, sawLoTie bool) int {
	if !sawLoTie && loP <= hiP {
		lo := loAtPrev
		for hi := childIdx - 1; lo < hi; {
			m := (lo + hi) >> 1
			if getHead4At(heads, m) < loP {
				lo = m + 1
			} else {
				hi = m
			}
		}
		return lo
	}
	return lowerBoundHead4(heads, loP)
}

func segbVerifyHead4ChildPivots(
	c *Config,
	page []byte,
	n, p, dirBase, hb, heapEnd, childIdx int,
	loT, hiT []byte,
) (bool, error) {
	bs := branchStart(c)
	heads := page[bs : bs+head4Size*n]

	var loP uint32
	hiP := ^uint32(0)
	if childIdx > 0 {
		loP = head4(loT)
		if getHead4At(heads, childIdx-1) != loP {
			return false, errSegbShape
		}
	}
	if childIdx < n {
		hiP = head4(hiT)
		if getHead4At(heads, childIdx) != hiP {
			return false, errSegbShape
		}
	}

	loAtPrev, sawLoTie, ok := segbScanHead4Pivots(heads, n, childIdx, loP, hiP)
	if !ok {
		return false, errSegbShape
	}

	checkPivotLtLo := func(m int) (bool, error) {
		suf, ovf, spanOK := segbReadSpan(page, dirBase, m, hb, heapEnd)
		if !spanOK {
			return false, errSegbSpan
		}
		if ovf {
			suf, _, spanOK = segbOpenOvfSpan(c, suf, p, head4Size)
			if !spanOK {
				return false, errSegbSpan
			}
			if getHead4At(heads, m) != head4(suf) {
				return false, errSegbShape
			}
			disarm, ok := OvfSepMustBeLess(suf, loT)
			if !ok {
				return false, errSegbShape
			}
			return disarm, nil
		}
		if (p == 0 && len(suf) == 0) || getHead4At(heads, m) != head4(suf) || bytes.Compare(suf, loT) >= 0 {
			return false, errSegbShape
		}
		return false, nil
	}

	checkPivotGtHi := func(m int) (bool, error) {
		suf, ovf, spanOK := segbReadSpan(page, dirBase, m, hb, heapEnd)
		if !spanOK {
			return false, errSegbSpan
		}
		if ovf {
			suf, _, spanOK = segbOpenOvfSpan(c, suf, p, head4Size)
			if !spanOK {
				return false, errSegbSpan
			}
			if getHead4At(heads, m) != head4(suf) {
				return false, errSegbShape
			}
			disarm, ok := OvfSepMustBeGreater(suf, hiT)
			if !ok {
				return false, errSegbShape
			}
			return disarm, nil
		}
		if (p == 0 && len(suf) == 0) || getHead4At(heads, m) != head4(suf) || bytes.Compare(hiT, suf) >= 0 {
			return false, errSegbShape
		}
		return false, nil
	}

	if childIdx > 0 {
		lo0 := segbLowerBoundLoP(heads, childIdx, loP, hiP, loAtPrev, sawLoTie)
		if lo0 > childIdx-1 || getHead4At(heads, lo0) != loP {
			return false, errSegbShape
		}
		if lo0+1 == n || getHead4At(heads, lo0+1) != loP {
			if lo0 != childIdx-1 {
				return false, errSegbShape
			}
		} else {
			for bLo, bHi := lo0, n-1; bLo <= bHi; {
				m := int(uint(bLo+bHi) >> 1)
				hm := getHead4At(heads, m)
				if m < childIdx {
					if hm > loP {
						return false, errSegbShape
					}
					if m < childIdx-1 {
						disarm, err := checkPivotLtLo(m)
						if err != nil || disarm {
							return disarm, err
						}
					}
					bLo = m + 1
				} else {
					if hm <= loP {
						if childIdx >= n {
							return false, errSegbShape
						}
						if m > childIdx {
							disarm, err := checkPivotGtHi(m)
							if err != nil || disarm {
								return disarm, err
							}
						}
					}
					bHi = m - 1
				}
			}
		}
	}

	if childIdx < n && (childIdx == 0 || loP < hiP) {
		if childIdx+1 < n && getHead4At(heads, childIdx+1) == hiP {
			for bLo, bHi := childIdx, n-1; bLo <= bHi; {
				m := int(uint(bLo+bHi) >> 1)
				if getHead4At(heads, m) <= hiP && m > childIdx {
					disarm, err := checkPivotGtHi(m)
					if err != nil || disarm {
						return disarm, err
					}
				}
				bHi = m - 1
			}
		}
	}
	return false, nil
}

// StepSegregatedChildFence validates one BranchSegregated (0x04) level routed
// to childIdx in [0, SepCount(page)] against incoming ancestor bounds [lo, hi)
// in a single header/directory pass without intermediate scratch assembly.
// lo and hi are caller-owned scratch/bound slices reused via [:0] on non-disarm
// success; they must have disjoint backing arrays and must not alias page.
func StepSegregatedChildFence(
	c *Config,
	page []byte,
	childIdx int,
	lo []byte, hasLo bool,
	hi []byte, hasHi bool,
) ([]byte, bool, []byte, bool, bool, error) {
	return segbStepChildFence(c, page, false, childIdx, lo, hasLo, hi, hasHi)
}

// StepBufferedChildFence validates one quiescent BranchBuffered (0x05) level
// (carrying zero buffered messages, zero linked sidecars, and unarmed fence)
// routed to childIdx in [0, SepCount(page)] against incoming ancestor bounds
// [lo, hi) in a single header/directory pass without intermediate scratch
// assembly. lo and hi are caller-owned scratch/bound slices reused via [:0] on
// non-disarm success; they must have disjoint backing arrays and must not alias page.
func StepBufferedChildFence(
	c *Config,
	page []byte,
	childIdx int,
	lo []byte, hasLo bool,
	hi []byte, hasHi bool,
) ([]byte, bool, []byte, bool, bool, error) {
	return segbStepChildFence(c, page, true, childIdx, lo, hasLo, hi, hasHi)
}

func segbStepChildFence(
	c *Config,
	page []byte,
	buffered bool,
	childIdx int,
	lo []byte, hasLo bool,
	hi []byte, hasHi bool,
) ([]byte, bool, []byte, bool, bool, error) {
	headStride := head4Size
	if buffered {
		headStride = 0
		if len(page) < c.PageSize || !owns(page, PageBranchSegBuffer) || page[1]&^flagBufferFence != 0 || pageRegionBase(page) != 0 || ExtentCount(page) != 0 {
			return lo, false, hi, false, false, errBufShape
		}
	} else {
		if len(page) < c.PageSize || !owns(page, PageBranchSegBase) || page[1] != 0 || pageRegionBase(page) != 0 || ExtentCount(page) != 0 {
			return lo, false, hi, false, false, errSegbShape
		}
	}
	n, p, dirBase, hb, heapEnd, ptrBase, ce, ok := segbDirAt(c, page, headStride)
	if !ok {
		return lo, false, hi, false, false, errSegbLayout
	}
	if int(le.Uint16(page[dirBase:]))&^ovfMark != 0 {
		return lo, false, hi, false, false, errSegbShape
	}
	if buffered {
		loWin, hiWin := hb+heapEnd, ptrBase
		isFenced := page[1]&flagBufferFence != 0
		if isFenced {
			hiWin -= fenceBlock
		}
		if hiWin-4 >= loWin {
			if isFenced {
				fb := ptrBase - fenceBlock
				if int(page[fb]) > fenceLen || int(page[fb+1]) > fenceLen {
					return lo, false, hi, false, false, errBufFence
				}
			}
			if le.Uint32(page[hiWin-4:]) != 0 {
				return lo, false, hi, false, false, errBufShape
			}
		}
	}
	if childIdx < 0 || childIdx > n {
		return lo, false, hi, false, false, errFenceOrder
	}
	if n == 0 {
		return lo, hasLo, hi, hasHi, false, nil
	}
	prefix := page[ce-p : ce]
	var loT, hiT []byte

	if childIdx > 0 {
		suf, ovf, spanOK := segbReadSpan(page, dirBase, childIdx-1, hb, heapEnd)
		if !spanOK {
			return lo, false, hi, false, false, errSegbSpan
		}
		if ovf {
			suf, _, spanOK = segbOpenOvfSpan(c, suf, p, headStride)
			if !spanOK {
				return lo, false, hi, false, false, errSegbSpan
			}
			if hasLo {
				if _, ok := ovfPrefixSufMustBeGreater(prefix, suf, lo); !ok {
					return lo, false, hi, false, false, errFenceOrder
				}
			}
			if hasHi {
				if _, ok := ovfPrefixSufMustBeLess(prefix, suf, hi); !ok {
					return lo, false, hi, false, false, errFenceOrder
				}
			}
			return lo, false, hi, false, true, nil
		}
		if p+len(suf) == 0 ||
			(hasLo && comparePrefixSuf(prefix, suf, lo) < 0) ||
			(hasHi && comparePrefixSuf(prefix, suf, hi) >= 0) {
			return lo, false, hi, false, false, errFenceOrder
		}
		loT = suf
	}

	if childIdx < n {
		suf, ovf, spanOK := segbReadSpan(page, dirBase, childIdx, hb, heapEnd)
		if !spanOK {
			return lo, false, hi, false, false, errSegbSpan
		}
		if ovf {
			suf, _, spanOK = segbOpenOvfSpan(c, suf, p, headStride)
			if !spanOK {
				return lo, false, hi, false, false, errSegbSpan
			}
			if childIdx > 0 {
				if _, ok := OvfSepMustBeGreater(suf, loT); !ok {
					return lo, false, hi, false, false, errFenceOrder
				}
			} else if hasLo {
				if _, ok := ovfPrefixSufMustBeGreater(prefix, suf, lo); !ok {
					return lo, false, hi, false, false, errFenceOrder
				}
			}
			if hasHi {
				if _, ok := ovfPrefixSufMustBeLess(prefix, suf, hi); !ok {
					return lo, false, hi, false, false, errFenceOrder
				}
			}
			return lo, false, hi, false, true, nil
		}
		if p+len(suf) == 0 ||
			(childIdx > 0 && bytes.Compare(suf, loT) <= 0) ||
			(childIdx == 0 && hasLo && comparePrefixSuf(prefix, suf, lo) <= 0) ||
			(hasHi && comparePrefixSuf(prefix, suf, hi) >= 0) {
			return lo, false, hi, false, false, errFenceOrder
		}
		hiT = suf
	}

	if !buffered {
		disarm, err := segbVerifyHead4ChildPivots(c, page, n, p, dirBase, hb, heapEnd, childIdx, loT, hiT)
		if err != nil || disarm {
			return lo, false, hi, false, disarm, err
		}
	} else {
		for bLo, bHi := 0, n-1; bLo <= bHi; {
			m := int(uint(bLo+bHi) >> 1)
			if m < childIdx {
				if m < childIdx-1 {
					suf, ovf, spanOK := segbReadSpan(page, dirBase, m, hb, heapEnd)
					if !spanOK {
						return lo, false, hi, false, false, errSegbSpan
					}
					if ovf {
						suf, _, spanOK = segbOpenOvfSpan(c, suf, p, 0)
						if !spanOK {
							return lo, false, hi, false, false, errSegbSpan
						}
						disarm, ok := OvfSepMustBeLess(suf, loT)
						if !ok {
							return lo, false, hi, false, false, errFenceOrder
						}
						if disarm {
							return lo, false, hi, false, true, nil
						}
					} else if p+len(suf) == 0 || bytes.Compare(suf, loT) >= 0 {
						return lo, false, hi, false, false, errFenceOrder
					}
				}
				bLo = m + 1
			} else {
				if m > childIdx {
					suf, ovf, spanOK := segbReadSpan(page, dirBase, m, hb, heapEnd)
					if !spanOK {
						return lo, false, hi, false, false, errSegbSpan
					}
					if ovf {
						suf, _, spanOK = segbOpenOvfSpan(c, suf, p, 0)
						if !spanOK {
							return lo, false, hi, false, false, errSegbSpan
						}
						disarm, ok := OvfSepMustBeGreater(suf, hiT)
						if !ok {
							return lo, false, hi, false, false, errFenceOrder
						}
						if disarm {
							return lo, false, hi, false, true, nil
						}
					} else if p+len(suf) == 0 || bytes.Compare(hiT, suf) >= 0 {
						return lo, false, hi, false, false, errFenceOrder
					}
				}
				bHi = m - 1
			}
		}
	}

	if childIdx > 0 {
		lo = append(append(lo[:0], prefix...), loT...)
		hasLo = true
	}
	if childIdx < n {
		hi = append(append(hi[:0], prefix...), hiT...)
		hasHi = true
	}
	return lo, hasLo, hi, hasHi, false, nil
}
