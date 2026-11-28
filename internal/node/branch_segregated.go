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

func segbHeapBase(c *Config, n int) int { return branchStart(c) + 2*(n+1) }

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
// extent heapEnd (the sentinel slot, heap-relative), the pointer
// array's base ptrBase (the array occupies [ptrBase, ce-p)) and the
// content end. The directory must end at or below the pointer array
// and the heap must fit between them; ok=false otherwise, the layout
// verdict named by the caller. Each slot i <= n is then in-page by
// construction; a span's own order is segbSpan's to check.
func segbDir(c *Config, page []byte) (n, p, hb, heapEnd, ptrBase, ce int, ok bool) {
	if len(page) < c.PageSize {
		return 0, 0, 0, 0, 0, 0, false
	}
	n = pageCount(page)
	p = pagePrefix(page)
	ce = c.contentEnd()
	hb = segbHeapBase(c, n)
	ptrBase = ce - p - 8*n
	// One compare bounds the prefix and the pointer array too: a
	// prefix past the content or an array below the directory both
	// pull the array's base under the heap's.
	if hb > ptrBase {
		return 0, 0, 0, 0, 0, 0, false
	}
	heapEnd, _ = segbSlot(c, page, n)
	return n, p, hb, heapEnd, ptrBase, ce, hb+heapEnd <= ptrBase
}

// segbSpan reads slot i's span [off, end) (heap-relative) and marker,
// bounded against the heap segbDir established: ok=false when the
// span is not ordered, overruns the heap, or is marked but too short
// to hold its reference.
func segbSpan(c *Config, page []byte, i, heapEnd int) (off, end int, ovf, ok bool) {
	off, ovf = segbSlot(c, page, i)
	end, _ = segbSlot(c, page, i+1)
	if off > end || end > heapEnd || (ovf && end-off < keyExtSize) {
		return 0, 0, false, false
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
	return segbBuildInto(c, page, ps, p0, l.Type())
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

// segbFits reports whether one more separator (span sl) fits a page
// already holding fit separators and heap bytes under page prefix p:
// the directory (n+1 offsets), heap, pointer array and prefix within
// the content, and the heap within its offsets' domain. The build's
// fixpoint passes, its final fit, and the in-place splice share it.
func segbFits(bs, ce, p, fit, heap, sl int) bool {
	return bs+2*(fit+2)+heap+sl+8*(fit+1)+p <= ce && heap+sl <= segbHeapMax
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
// variant (same bit layout, different type byte).
func segbBuildInto(c *Config, page []byte, ps []Sep, p0 UnitID, typ byte) int {
	clear(page[:c.PageSize])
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
	fit, p, base, ovf := 0, 0, 0, false
	for k := 1; k <= len(ps); k++ {
		s := ps[k-1]
		ovf = ovf || s.KeyExt != nil
		np := 0
		switch {
		case k == 2:
			np = lcp(ps[0].Key, s.Key)
		case k > 2:
			np = lcp(ps[0].Key[:p], s.Key)
		}
		if ovf {
			np = min(np, inlineT)
		}
		nb := base + segbSpanLen(inlineT, s, 0)
		sl := segbSpanLen(inlineT, s, np)
		heap := nb - k*np
		if !segbFits(bs, ce, np, k-1, heap-sl, sl) {
			break
		}
		fit, p, base = k, np, nb
	}
	if p > 0 {
		copy(page[ce-p:], ps[0].Key[:p])
	}
	dirEnd := bs + 2*(fit+1)
	ho := 0
	ptrBase := segbPtrBase(ce, p, fit)
	for i, s := range ps[:fit] {
		raw := uint16(ho)
		if s.KeyExt != nil {
			raw |= ovfMark
			res := min(len(s.Key), inlineT) - p
			copy(page[dirEnd+ho:], s.Key[p:p+res])
			putKeyExt(page[dirEnd+ho+res:], *s.KeyExt)
			ho += res + keyExtSize
		} else {
			copy(page[dirEnd+ho:], s.Key[p:])
			ho += len(s.Key) - p
		}
		le.PutUint16(page[bs+2*i:], raw)
		le.PutUint64(page[ptrBase+8*i:], uint64(s.Ptr))
	}
	le.PutUint16(page[bs+2*fit:], uint16(ho)) // sentinel offset
	putBranchHeader(c, page, typ, fit, dirEnd+ho, p, p0)
	return fit
}

// segbSlot reads directory slot i: the heap-relative offset and the
// overflow marker. The sentinel slot (i == n) is never marked.
func segbSlot(c *Config, page []byte, i int) (off int, ovf bool) {
	raw := int(le.Uint16(page[branchStart(c)+2*i:]))
	return raw &^ ovfMark, raw&ovfMark != 0
}

// segbHasMarked reports whether any resident separator is an overflow
// form — the segregated splice refuses those pages (the tree rebuilds).
func segbHasMarked(c *Config, page []byte) bool {
	if len(page) < headerSize {
		return false
	}
	n := pageCount(page)
	bs := branchStart(c)
	if bs+2*n > len(page) {
		for i := 0; i < n && bs+2*(i+1) <= len(page); i++ {
			if int(le.Uint16(page[bs+2*i:]))&ovfMark != 0 {
				return true
			}
		}
		return false
	}
	i := 0
	for ; i+4 <= n; i += 4 {
		if le.Uint64(page[bs+2*i:])&0x8000800080008000 != 0 {
			return true
		}
	}
	for ; i < n; i++ {
		if int(le.Uint16(page[bs+2*i:]))&ovfMark != 0 {
			return true
		}
	}
	return false
}

// segbCmp orders slot i's separator (prefix-stripped) against the
// prefix-stripped probe t. For a marked slot the tie past the resident
// suffix resolves through tc — the probe tail there is exactly the full
// key's bytes past the resident cut. ok=false when the span does not
// lie inside the heap.
func segbCmp(c *Config, page []byte, i, hb, heapEnd int, t []byte, tc TailCompare) (int, bool) {
	// segbSpan's body in line: the descent's binary search runs here.
	bs := branchStart(c)
	raw := int(le.Uint16(page[bs+2*i:]))
	off, ovf := raw&^ovfMark, raw&ovfMark != 0
	end := int(le.Uint16(page[bs+2*i+2:])) &^ ovfMark
	if off > end || end > heapEnd {
		return 0, false
	}
	if !ovf {
		return bytes.Compare(page[hb+off:hb+end], t), true
	}
	if end-off < keyExtSize {
		return 0, false
	}
	res := page[hb+off : hb+end-keyExtSize]
	return cmpOvf(res, getKeyExt(page[hb+end-keyExtSize:]), t, tc), true
}

// findIdx returns the insertion index for the prefix-stripped key t —
// the first separator ordering >= t — and whether that separator
// matched exactly.
func (l BranchSegregated) findIdx(c *Config, page []byte, n, hb, heapEnd int, t []byte, tc TailCompare) (int, bool, error) {
	bad := false
	i, exact := binarySearch(n, func(m int) int {
		cc, ok := segbCmp(c, page, m, hb, heapEnd, t, tc)
		if !ok {
			bad = true
		}
		return cc
	})
	if bad {
		return 0, false, errSegbSpan
	}
	return i, exact, nil
}

// Descend returns the child covering key.
func (l BranchSegregated) Descend(c *Config, page []byte, key []byte, tc TailCompare) (UnitID, error) {
	_, child, err := l.DescendIdx(c, page, key, tc)
	return child, err
}

// DescendIdx is Descend returning also the separator index whose pointer
// was taken; -1 names the below-first-separator child.
func (l BranchSegregated) DescendIdx(c *Config, page []byte, key []byte, tc TailCompare) (int, UnitID, error) {
	n, p, hb, heapEnd, _, ce, ok := segbDir(c, page)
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
	i, exact, err := l.findIdx(c, page, n, hb, heapEnd, t, tc)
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
	n, p, hb, heapEnd, _, ce, ok := segbDir(c, page)
	if !ok {
		return errSegbLayout
	}
	prefix := page[ce-p : ce]
	bs := branchStart(c)
	for i := 0; i < n; i++ {
		// segbSpan's body in line: the rebuild and scan workhorse.
		raw := int(le.Uint16(page[bs+2*i:]))
		off, ovf := raw&^ovfMark, raw&ovfMark != 0
		end := int(le.Uint16(page[bs+2*i+2:])) &^ ovfMark
		if off > end || end > heapEnd || (ovf && end-off < keyExtSize) {
			return errSegbSpan
		}
		span := page[hb+off : hb+end]
		s := Sep{Ptr: UnitID(le.Uint64(page[ce-p-8*(n-i):]))}
		if ovf {
			ke := getKeyExt(span[len(span)-keyExtSize:])
			s.KeyExt = &ke
			span = span[:len(span)-keyExtSize]
		}
		if p > 0 {
			*kb = append((*kb)[:0], prefix...)
			*kb = append(*kb, span...)
			s.Key = *kb
		} else {
			s.Key = span
		}
		sink(s)
	}
	return nil
}

// InsertSep splices s in; false when it does not fit or s.Key falls
// outside the page prefix's key space (the local splice cannot change an
// established prefix — the tree rebuilds instead). s.Key must be absent.
// The page must have been initialized by Build.
func (l BranchSegregated) InsertSep(c *Config, page []byte, s Sep, tc TailCompare) (bool, error) {
	return segbInsertSepBody(c, page, l.Type(), s, tc)
}

// segbInsertSepBody is the splice body shared by the segregated family;
// want is the caller layout's type byte — the foreign-page guard is
// per layout (the buffered variant adds its own preconditions before
// delegating). False on a page never Built or of another layout.
func segbInsertSepBody(c *Config, page []byte, want byte, s Sep, tc TailCompare) (bool, error) {
	if !owns(page, want) {
		return false, nil
	}
	if s.KeyExt != nil || segbHasMarked(c, page) {
		// Marked cells route through Build: the tree rebuilds the page.
		return false, nil
	}
	n, p, hb, heapEnd, ptrBase, ce, ok := segbDir(c, page)
	if !ok {
		return false, errSegbLayout
	}
	bs := branchStart(c)
	if p > 0 && gatePrefix(s.Key, page[ce-p:ce]) != 0 {
		return false, nil
	}
	t := s.Key[p:]
	sl := len(t)
	if !segbFits(bs, ce, p, n, heapEnd, sl) {
		return false, nil
	}
	i, exact, err := (BranchSegregated{}).findIdx(c, page, n, hb, heapEnd, t, tc)
	if err != nil {
		return false, err
	}
	if exact {
		return false, nil
	}
	relOff := int(le.Uint16(page[bs+2*i:]))
	// Heap: shift [0,relOff) right 2 (dir grows), [relOff,end) right 2+sl.
	copy(page[hb+2+relOff+sl:hb+2+heapEnd+sl], page[hb+relOff:hb+heapEnd])
	copy(page[hb+2:hb+2+relOff], page[hb:hb+relOff])
	copy(page[hb+2+relOff:], t)
	// Directory: open slot i, bump relative offsets past it by sl.
	dir := page[bs : bs+2*(n+2)]
	copy(dir[2*(i+1):2*(n+2)], dir[2*i:2*(n+1)])
	le.PutUint16(dir[2*i:], uint16(relOff))
	uSl := uint16(sl)
	for off := 2 * (i + 1); off <= 2*(n+1); off += 2 {
		le.PutUint16(dir[off:], le.Uint16(dir[off:])+uSl)
	}
	// Pointer array: entries [0,i) slide down 8.
	copy(page[ptrBase-8:ptrBase-8+8*i], page[ptrBase:ptrBase+8*i])
	le.PutUint64(page[ptrBase-8+8*i:], uint64(s.Ptr))
	le.PutUint16(page[2:], uint16(n+1))
	le.PutUint16(page[6:], uint16(segbHeapBase(c, n+1)+heapEnd+sl))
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
	// segbDir's and segbSpan's bodies in line: the cursor reads one
	// separator per sibling through here (the call layers measured).
	if len(page) < c.PageSize {
		return Sep{}, errSegbLayout
	}
	n, p, ce := pageCount(page), pagePrefix(page), c.contentEnd()
	bs := branchStart(c)
	hb, ptrBase := bs+2*(n+1), ce-p-8*n
	if hb > ptrBase {
		return Sep{}, errSegbLayout
	}
	heapEnd := int(le.Uint16(page[bs+2*n:])) &^ ovfMark
	if hb+heapEnd > ptrBase {
		return Sep{}, errSegbLayout
	}
	if i < 0 || i >= n {
		return Sep{}, errSegbIndex
	}
	raw := int(le.Uint16(page[bs+2*i:]))
	off, ovf := raw&^ovfMark, raw&ovfMark != 0
	end := int(le.Uint16(page[bs+2*i+2:])) &^ ovfMark
	if off > end || end > heapEnd || (ovf && end-off < keyExtSize) {
		return Sep{}, errSegbSpan
	}
	span := page[hb+off : hb+end]
	s := Sep{Ptr: UnitID(le.Uint64(page[ce-p-8*(n-i):]))}
	if ovf {
		ke := getKeyExt(span[len(span)-keyExtSize:])
		s.KeyExt = &ke
		span = span[:len(span)-keyExtSize]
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
