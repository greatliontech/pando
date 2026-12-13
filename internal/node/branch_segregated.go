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
// own order is segbSpan's to check.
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

// segbSpanAt reads slot i's span [off, end) (heap-relative) and marker,
// bounded against the heap segbDir established: ok=false when the
// span is not ordered, overruns the heap, or is marked with a malformed
// resident cut or extent length.
func segbSpanAt(c *Config, page []byte, dirBase, i, p, headStride, hb, heapEnd int) (off, end int, ovf, ok bool) {
	off, ovf = segbSlotAt(page, dirBase, i)
	end, _ = segbSlotAt(page, dirBase, i+1)
	if off > end || end > heapEnd {
		return 0, 0, false, false
	}
	if ovf {
		if end-off < keyExtSize {
			return 0, 0, false, false
		}
		it := c.inlineT()
		sufEnd := end - keyExtSize
		if p > it-headStride || p+(sufEnd-off) != it || getKeyExt(page[hb+sufEnd:]).Len <= uint32(it) {
			return 0, 0, false, false
		}
	}
	return off, end, ovf, true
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

// segbSpanLen is s's heap-span byte length under page prefix p: the
// resident suffix, plus the trailing key-extent reference for overflow
// separators (resident covers the separator from the prefix's end to T).
func segbSpanLen(inlineT int, s Sep, p int) int {
	if s.KeyExt != nil {
		return min(len(s.Key), inlineT) - p + keyExtSize
	}
	return len(s.Key) - p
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

// segbBuildInto is the segregated build body, shared with the buffered
// variant (headStride == head4Size on 0x04, 0 on 0x05).
func segbBuildInto(c *Config, page []byte, ps []Sep, p0 UnitID, typ byte, headStride, reserve int) int {
	clear(page[:headerSize])
	if c.SuffixWidth > 0 {
		resetSuffixBounds(page)
	}
	ce := c.contentEnd()
	bs := branchStart(c)
	inlineT := c.inlineT()
	// The fill grows one separator at a time: each step takes the
	// fill's own prefix (the ends' common prefix of a sorted fill —
	// never longer than the last fill's, so it is measured within it —
	// clamped to the resident length once an overflow separator is
	// in), charges every earlier span the bytes that prefix shed, adds
	// the new span, and stops at the first fill that does not fit —
	// the largest that does, by the monotonicity above. base is the
	// fill's span bytes under an empty prefix; the heap is base less
	// the prefix per span. A fill below two separators stores none.
	fit, p, base, ovf, ovfCap := 0, 0, 0, false, max(0, inlineT-headStride)
	for k := 1; k <= len(ps); k++ {
		s := ps[k-1]
		if s.KeyExt != nil {
			ovf = true
			ovfCap = min(ovfCap, max(0, min(len(s.Key), inlineT)-headStride))
		}
		np := 0
		if k == 2 {
			np = lcp(ps[0].Key, s.Key)
			if ovf {
				np = min(np, ovfCap)
			}
		} else if k > 2 && p > 0 {
			np = lcp(ps[0].Key[:p], s.Key)
			if ovf {
				np = min(np, ovfCap)
			}
		}
		nb := base + segbSpanLen(inlineT, s, 0)
		sl := segbSpanLen(inlineT, s, np)
		heap := nb - k*np
		if !segbFitsAt(bs, ce, np, k-1, heap-sl, sl, headStride, reserve) {
			break
		}
		fit, p, base = k, np, nb
	}
	if p > 0 {
		copy(page[ce-p:ce], ps[0].Key[:p])
	}
	dirBase := bs + headStride*fit
	dirEnd := dirBase + 2*(fit+1)
	ho := 0
	ptrBase := segbPtrBase(ce, p, fit)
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
			copy(page[dirEnd+ho:], suf)
			ho += len(suf)
		}
		le.PutUint16(page[dirBase+2*i:], raw)
		le.PutUint64(page[ptrBase+8*i:], uint64(s.Ptr))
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

// segbCmpAt orders slot i's separator (prefix-stripped) against the
// prefix-stripped probe t. For a marked slot the tie past the resident
// suffix resolves through tc — the probe tail there is exactly the full
// key's bytes past the resident cut. ok=false when the span does not
// lie inside the heap or carries a malformed overflow cut.
func segbCmpAt(c *Config, page []byte, dirBase, i, p, headStride, hb, heapEnd int, t []byte, tc TailCompare) (int, bool) {
	raw := int(le.Uint16(page[dirBase+2*i:]))
	off, ovf := raw&^ovfMark, raw&ovfMark != 0
	end := int(le.Uint16(page[dirBase+2*i+2:])) &^ ovfMark
	if off > end || end > heapEnd {
		return 0, false
	}
	if !ovf {
		return bytes.Compare(page[hb+off:hb+end], t), true
	}
	if end-off < keyExtSize {
		return 0, false
	}
	it := c.inlineT()
	sufEnd := end - keyExtSize
	if p > it-headStride || p+(sufEnd-off) != it {
		return 0, false
	}
	ke := getKeyExt(page[hb+sufEnd:])
	if ke.Len <= uint32(it) {
		return 0, false
	}
	return cmpOvf(page[hb+off:hb+sufEnd], ke, t, tc), true
}

// findIdx returns the insertion index for the prefix-stripped key t —
// the first separator ordering >= t — and whether that separator
// matched exactly. Binary search compares contiguous 4-byte post-prefix
// separator heads first and touches the offset directory and suffix heap
// only on 32-bit ties.
func (l BranchSegregated) findIdx(c *Config, page []byte, n, p, dirBase, hb, heapEnd int, t []byte, tc TailCompare) (int, bool, error) {
	bs := branchStart(c)
	heads := page[bs : bs+head4Size*n]
	pt := head4(t)
	lo := lowerBoundHead4(heads, pt)
	if lo == n || getHead4At(heads, lo) != pt {
		return lo, false, nil
	}
	if lo+1 == n || getHead4At(heads, lo+1) != pt {
		cc, ok := segbCmpAt(c, page, dirBase, lo, p, head4Size, hb, heapEnd, t, tc)
		if !ok {
			return 0, false, errSegbSpan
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
		cc, ok := segbCmpAt(c, page, dirBase, m, p, head4Size, hb, heapEnd, t, tc)
		if !ok {
			return 0, false, errSegbSpan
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
		cc, ok := segbCmpAt(c, page, dirBase, m, p, 0, hb, heapEnd, t, tc)
		if !ok {
			return 0, false, errSegbSpan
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
	_, child, err := l.DescendIdx(c, page, key, tc)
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
		i, exact, err = (BranchSegregated{}).findIdx(c, page, n, p, dirBase, hb, heapEnd, t, tc)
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
	if p == 0 {
		for i := 0; i < n; i++ {
			off, end, ovf, ok := segbSpanAt(c, page, dirBase, i, 0, headStride, hb, heapEnd)
			if !ok {
				return errSegbSpan
			}
			span := page[hb+off : hb+end]
			s := Sep{Ptr: UnitID(le.Uint64(page[ptrBase+8*i:]))}
			if ovf {
				ke := getKeyExt(span[len(span)-keyExtSize:])
				s.KeyExt = &ke
				span = span[:len(span)-keyExtSize]
			}
			s.Key = span
			sink(s)
		}
		return nil
	}
	buf := append((*kb)[:0], page[ce-p:ce]...)
	for i := 0; i < n; i++ {
		off, end, ovf, ok := segbSpanAt(c, page, dirBase, i, p, headStride, hb, heapEnd)
		if !ok {
			return errSegbSpan
		}
		span := page[hb+off : hb+end]
		s := Sep{Ptr: UnitID(le.Uint64(page[ptrBase+8*i:]))}
		if ovf {
			ke := getKeyExt(span[len(span)-keyExtSize:])
			s.KeyExt = &ke
			span = span[:len(span)-keyExtSize]
		}
		buf = append(buf[:p], span...)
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
	relOff := int(le.Uint16(page[dirBase+2*i:]))
	growth := headStride + 2
	// Heap shifts right by growth (optional 4B head + 2B offset slot).
	copy(page[hb+growth+relOff+sl:hb+growth+heapEnd+sl], page[hb+relOff:hb+heapEnd])
	copy(page[hb+growth:hb+growth+relOff], page[hb:hb+relOff])
	copy(page[hb+growth+relOff:], t)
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
		putHead4(page[bs+head4Size*i:], t)
	}
	// Pointer array: entries [0,i) slide down 8.
	copy(page[ptrBase-8:ptrBase-8+8*i], page[ptrBase:ptrBase+8*i])
	le.PutUint64(page[ptrBase-8+8*i:], uint64(s.Ptr))
	le.PutUint16(page[2:], uint16(n+1))
	le.PutUint16(page[6:], uint16(hb+growth+heapEnd+sl))
	return true, nil
}

// SepCount is the separator count (children = SepCount + 1).
func (BranchSegregated) SepCount(c *Config, page []byte) int { return pageCount(page) }

// SepAt returns separator i without decoding its neighbours: the key
// materializes into kb when the page carries a shared prefix (the
// stored cell is the suffix), otherwise borrows the page; overflow
// separators surface resident bytes plus the reference — DecodeAll's
// contract for the same index.
func (l BranchSegregated) SepAt(c *Config, page []byte, i int, kb *[]byte) (Sep, error) {
	return segbSepAt(c, page, i, kb, head4Size)
}

func segbSepAt(c *Config, page []byte, i int, kb *[]byte, headStride int) (Sep, error) {
	// segbDirAt's and segbSpanAt's bodies in line: the cursor reads one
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
	raw := int(le.Uint16(page[dirBase+2*i:]))
	off, ovf := raw&^ovfMark, raw&ovfMark != 0
	end := int(le.Uint16(page[dirBase+2*i+2:])) &^ ovfMark
	if off > end || end > heapEnd {
		return Sep{}, errSegbSpan
	}
	span := page[hb+off : hb+end]
	s := Sep{Ptr: UnitID(le.Uint64(page[ce-p-8*(n-i):]))}
	if ovf {
		if len(span) < keyExtSize {
			return Sep{}, errSegbSpan
		}
		it := c.inlineT()
		span = span[:len(span)-keyExtSize]
		if p > it-headStride || p+len(span) != it {
			return Sep{}, errSegbSpan
		}
		ke := getKeyExt(page[hb+end-keyExtSize:])
		if ke.Len <= uint32(it) {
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
