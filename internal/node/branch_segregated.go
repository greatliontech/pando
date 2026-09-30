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

// Build fills page from sorted separators and returns how many fit. The
// page prefix and the fitting set interdepend; two fixpoint passes settle
// them (a subset of two or more separators shares a prefix at least as
// long as the full set's, and a set below two stores none, so the final
// prefix is always valid for the final set). Suffix bounds, when
// declared, reset to the empty interval — the tree tier sets them from
// child bounds.
func (l BranchSegregated) Build(c *Config, page []byte, ps []Sep, p0 UnitID) int {
	return segbBuildInto(c, page, ps, p0, l.Type())
}

// segbBuildInto is the segregated build body, shared with the buffered
// variant (same bit layout, different type byte).
// segbSpanLen is s's heap-span byte length under page prefix p: the
// resident suffix, plus the trailing key-extent reference for overflow
// separators (resident covers the separator from the prefix's end to T).
func segbSpanLen(c *Config, s Sep, p int) int {
	if s.KeyExt != nil {
		return min(len(s.Key), c.inlineT()) - p + keyExtSize
	}
	return len(s.Key) - p
}

// segbPrefix is the page prefix for the first n separators: their full
// keys' shared prefix, clamped to the inline threshold when any of them
// is an overflow form — resident portions cover only prefix-end to T,
// so a prefix past T would make residents negative (the spec's
// "prefix's end to T" presupposes p <= T).
func segbPrefix(c *Config, ps []Sep, n int) int {
	p := sharedPrefix(ps, n)
	for _, s := range ps[:n] {
		if s.KeyExt != nil {
			return min(p, c.inlineT())
		}
	}
	return p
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

func segbBuildInto(c *Config, page []byte, ps []Sep, p0 UnitID, typ byte) int {
	clear(page[:c.PageSize])
	if c.SuffixWidth > 0 {
		resetSuffixBounds(page)
	}
	ce := c.contentEnd()
	bs := branchStart(c)
	n := len(ps)
	for pass := 0; pass < 2; pass++ {
		p := segbPrefix(c, ps, n)
		fit := 0
		heap := 0
		for _, s := range ps {
			sl := segbSpanLen(c, s, p)
			if !segbFits(bs, ce, p, fit, heap, sl) {
				break
			}
			heap += sl
			fit++
		}
		n = fit
	}
	p := segbPrefix(c, ps, n)
	if p > 0 {
		copy(page[ce-p:], ps[0].Key[:p])
	}
	// Final fit with the settled prefix.
	fit, heap := 0, 0
	for _, s := range ps[:n] {
		sl := segbSpanLen(c, s, p)
		if !segbFits(bs, ce, p, fit, heap, sl) {
			break
		}
		heap += sl
		fit++
	}
	dirEnd := bs + 2*(fit+1)
	ho := 0
	ptrBase := segbPtrBase(ce, p, fit)
	for i, s := range ps[:fit] {
		raw := uint16(ho)
		if s.KeyExt != nil {
			raw |= ovfMark
			res := min(len(s.Key), c.inlineT()) - p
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
	n := pageCount(page)
	for i := 0; i < n; i++ {
		if _, ovf := segbSlot(c, page, i); ovf {
			return true
		}
	}
	return false
}

// segbCmp orders slot i's separator (prefix-stripped) against the
// prefix-stripped probe t. For a marked slot the tie past the resident
// suffix resolves through tc — the probe tail there is exactly the full
// key's bytes past the resident cut.
func segbCmp(c *Config, page []byte, i int, t []byte, tc TailCompare) int {
	n := pageCount(page)
	hb := segbHeapBase(c, n)
	off, ovf := segbSlot(c, page, i)
	end, _ := segbSlot(c, page, i+1)
	if !ovf {
		return bytes.Compare(page[hb+off:hb+end], t)
	}
	res := page[hb+off : hb+end-keyExtSize]
	return cmpOvf(res, getKeyExt(page[hb+end-keyExtSize:]), t, tc)
}

// findIdx returns the insertion index for the prefix-stripped key t —
// the first separator ordering >= t — and whether that separator
// matched exactly.
func (l BranchSegregated) findIdx(c *Config, page []byte, t []byte, tc TailCompare) (int, bool) {
	return binarySearch(pageCount(page), func(m int) int {
		return segbCmp(c, page, m, t, tc)
	})
}

// Descend returns the child covering key.
func (l BranchSegregated) Descend(c *Config, page []byte, key []byte, tc TailCompare) UnitID {
	_, child := l.DescendIdx(c, page, key, tc)
	return child
}

// DescendIdx is Descend returning also the separator index whose pointer
// was taken; -1 names the below-first-separator child.
func (l BranchSegregated) DescendIdx(c *Config, page []byte, key []byte, tc TailCompare) (int, UnitID) {
	ce := c.contentEnd()
	n := pageCount(page)
	if n == 0 {
		return -1, ptr0(c, page)
	}
	p := pagePrefix(page)
	t := key
	if p > 0 {
		prefix := page[ce-p : ce]
		switch gatePrefix(key, prefix) {
		case -1:
			return -1, ptr0(c, page)
		case 1:
			return n - 1, UnitID(le.Uint64(page[ce-p-8:]))
		}
		t = key[p:]
	}
	i, exact := l.findIdx(c, page, t, tc)
	if !exact {
		i--
	}
	if i < 0 {
		return -1, ptr0(c, page)
	}
	return i, UnitID(le.Uint64(page[ce-p-8*(n-i):]))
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
	if pageType(page) != want || idx >= pageCount(page) {
		panic(fmt.Sprintf("node: SetChild on type %#x page (want %#x), idx %d of %d", pageType(page), want, idx, pageCount(page)))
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
func (l BranchSegregated) DecodeAll(c *Config, page []byte, kb *[]byte, sink func(s Sep)) {
	ce := c.contentEnd()
	n := pageCount(page)
	p := pagePrefix(page)
	hb := segbHeapBase(c, n)
	prefix := page[ce-p : ce]
	var ke KeyExtentRef
	for i := 0; i < n; i++ {
		off, ovf := segbSlot(c, page, i)
		end, _ := segbSlot(c, page, i+1)
		span := page[hb+off : hb+end]
		s := Sep{Ptr: UnitID(le.Uint64(page[ce-p-8*(n-i):]))}
		if ovf {
			ke = getKeyExt(span[len(span)-keyExtSize:])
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
}

// InsertSep splices s in; false when it does not fit or s.Key falls
// outside the page prefix's key space (the local splice cannot change an
// established prefix — the tree rebuilds instead). s.Key must be absent.
// The page must have been initialized by Build.
func (l BranchSegregated) InsertSep(c *Config, page []byte, s Sep, tc TailCompare) bool {
	if pageType(page) != l.Type() {
		return false // never Built, or another layout's page
	}
	return segbInsertSepBody(c, page, s, tc)
}

// segbInsertSepBody is the splice body, shared with the buffered variant
// (which adds its own preconditions before delegating).
func segbInsertSepBody(c *Config, page []byte, s Sep, tc TailCompare) bool {
	if s.KeyExt != nil || segbHasMarked(c, page) {
		// Marked cells route through Build: the tree rebuilds the page.
		return false
	}
	ce := c.contentEnd()
	bs := branchStart(c)
	n := pageCount(page)
	p := pagePrefix(page)
	if p > 0 && gatePrefix(s.Key, page[ce-p:ce]) != 0 {
		return false
	}
	t := s.Key[p:]
	heapEnd := int(le.Uint16(page[bs+2*n:])) // relative
	hb := segbHeapBase(c, n)
	ptrBase := segbPtrBase(ce, p, n)
	sl := len(t)
	if !segbFits(bs, ce, p, n, heapEnd, sl) {
		return false
	}
	i, exact := (BranchSegregated{}).findIdx(c, page, t, tc)
	if exact {
		return false
	}
	relOff := int(le.Uint16(page[bs+2*i:]))
	// Heap: shift [0,relOff) right 2 (dir grows), [relOff,end) right 2+sl.
	copy(page[hb+2+relOff+sl:hb+2+heapEnd+sl], page[hb+relOff:hb+heapEnd])
	copy(page[hb+2:hb+2+relOff], page[hb:hb+relOff])
	copy(page[hb+2+relOff:], t)
	// Directory: open slot i, bump relative offsets past it by sl.
	copy(page[bs+2*(i+1):bs+2*(n+2)], page[bs+2*i:bs+2*(n+1)])
	le.PutUint16(page[bs+2*i:], uint16(relOff))
	for j := i + 1; j <= n+1; j++ {
		o := int(le.Uint16(page[bs+2*j:]))
		le.PutUint16(page[bs+2*j:], uint16(o+sl))
	}
	// Pointer array: entries [0,i) slide down 8.
	copy(page[ptrBase-8:ptrBase-8+8*i], page[ptrBase:ptrBase+8*i])
	le.PutUint64(page[ptrBase-8+8*i:], uint64(s.Ptr))
	le.PutUint16(page[2:], uint16(n+1))
	le.PutUint16(page[6:], uint16(segbHeapBase(c, n+1)+heapEnd+sl))
	return true
}

// DeleteSep removes the separator equal to key; false when absent or when
// key falls outside the page prefix's key space.
func (l BranchSegregated) DeleteSep(c *Config, page []byte, key []byte, tc TailCompare) ([]ExtentRef, bool) {
	if pageType(page) != l.Type() {
		return nil, false
	}
	return nil, segbDeleteSepBody(c, page, key, tc)
}

// segbDeleteSepBody is the delete body, shared with the buffered variant.
func segbDeleteSepBody(c *Config, page []byte, key []byte, tc TailCompare) bool {
	if segbHasMarked(c, page) {
		// Marked cells route through Build: the tree rebuilds the page.
		return false
	}
	ce := c.contentEnd()
	bs := branchStart(c)
	n := pageCount(page)
	p := pagePrefix(page)
	if p > 0 && gatePrefix(key, page[ce-p:ce]) != 0 {
		return false
	}
	t := key[p:]
	i, exact := (BranchSegregated{}).findIdx(c, page, t, tc)
	if !exact {
		return false
	}
	hb := segbHeapBase(c, n)
	heapEnd := int(le.Uint16(page[bs+2*n:]))
	relOff := int(le.Uint16(page[bs+2*i:]))
	relEnd := int(le.Uint16(page[bs+2*(i+1):]))
	sl := relEnd - relOff
	ptrBase := segbPtrBase(ce, p, n)
	// Heap: close the hole (all writes at or above hb).
	copy(page[hb+relOff:hb+heapEnd-sl], page[hb+relEnd:hb+heapEnd])
	// Directory next, while the old sentinel slot is still intact: drop
	// slot i, decrease offsets past it by sl.
	copy(page[bs+2*i:bs+2*n], page[bs+2*(i+1):bs+2*(n+1)])
	for j := i; j <= n-1; j++ {
		o := int(le.Uint16(page[bs+2*j:]))
		le.PutUint16(page[bs+2*j:], uint16(o-sl))
	}
	// Only now slide the heap left 2 over the dead sentinel slot.
	copy(page[hb-2:hb-2+heapEnd-sl], page[hb:hb+heapEnd-sl])
	// Pointer array: entries [0,i) slide up 8.
	copy(page[ptrBase+8:ptrBase+8+8*i], page[ptrBase:ptrBase+8*i])
	le.PutUint16(page[2:], uint16(n-1))
	le.PutUint16(page[6:], uint16(segbHeapBase(c, n-1)+heapEnd-sl))
	if n-1 == 0 {
		// The prefix is a function of the resident separator set; with the
		// set empty it must not survive as truth-bearing state (a stale
		// prefix would gate Descend into a zero-length pointer array).
		putPagePrefix(page, 0)
	}
	return true
}

// SepCount is the separator count (children = SepCount + 1).
func (BranchSegregated) SepCount(c *Config, page []byte) int { return pageCount(page) }

// SepAt returns separator i without decoding its neighbours: the key
// materializes into kb when the page carries a shared prefix (the
// stored cell is the suffix), otherwise borrows the page; overflow
// separators surface resident bytes plus the reference — DecodeAll's
// contract for the same index.
func (l BranchSegregated) SepAt(c *Config, page []byte, i int, kb *[]byte) Sep {
	ce := c.contentEnd()
	n := pageCount(page)
	p := pagePrefix(page)
	hb := segbHeapBase(c, n)
	off, ovf := segbSlot(c, page, i)
	end, _ := segbSlot(c, page, i+1)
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
	return s
}
