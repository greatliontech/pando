package branchlayout

// Branch splice — separator insert (child split) and delete (child merge) —
// for the round-2 survivors: grove-b, seg-b, groups-b. A branch insert fires
// once per LEAF SPLIT — roughly once per entries-per-leaf (~40) leaf writes,
// not once per fanout — so splice cost amortizes over ~40 leaf writes when
// comparing against leaf-path costs. Single-goroutine spike: scratch is
// package-global.

import "bytes"

// BranchSplicer extends a candidate with in-place mutation. Insert requires
// key absent and inside the page prefix's key space; Delete requires an
// exact separator match. Both return false, page unchanged, when the edit
// does not fit (or the key violates the page prefix).
type BranchSplicer interface {
	Branch
	Insert(page []byte, s Sep) bool
	Delete(page []byte, key []byte) bool
}

var (
	brTmp = make([]byte, PageSize)
	brNB  []byte
)

// ---- grove-b: (Off,KL) directory + backward cells, cellTop in header@6.

type groveBS struct{ groveB }

func (groveBS) Name() string { return "grove-b" }

func (g groveBS) Build(page []byte, ps []Sep, p0 uint64) int {
	n := g.groveB.Build(page, ps, p0)
	// cellTop = min cell offset; cells were written strictly downward.
	top := ContentEnd
	for i := 0; i < n; i++ {
		if off := int(le.Uint16(page[headerSize+4*i:])); off < top {
			top = off
		}
	}
	le.PutUint16(page[6:], uint16(top))
	return n
}

func (groveBS) findIdx(page []byte, key []byte) (idx int, exact bool) {
	n := pageCount(page)
	lo, hi := 0, n-1
	idx = n
	for lo <= hi {
		m := int(uint(lo+hi) >> 1)
		off := int(le.Uint16(page[headerSize+4*m:]))
		kl := int(le.Uint16(page[headerSize+4*m+2:]))
		c := bytes.Compare(page[off:off+kl], key)
		if c == 0 {
			return m, true
		}
		if c < 0 {
			lo = m + 1
		} else {
			idx = m
			hi = m - 1
		}
	}
	return lo, false
}

func (g groveBS) Insert(page []byte, s Sep) bool {
	n := pageCount(page)
	cellTop := int(le.Uint16(page[6:]))
	sz := len(s.Key) + 8
	if headerSize+4*(n+1) > cellTop-sz {
		return false
	}
	i, exact := g.findIdx(page, s.Key)
	if exact {
		return false
	}
	cellTop -= sz
	copy(page[cellTop:], s.Key)
	le.PutUint64(page[cellTop+len(s.Key):], s.Ptr)
	copy(page[headerSize+4*(i+1):headerSize+4*(n+1)], page[headerSize+4*i:headerSize+4*n])
	le.PutUint16(page[headerSize+4*i:], uint16(cellTop))
	le.PutUint16(page[headerSize+4*i+2:], uint16(len(s.Key)))
	le.PutUint16(page[0:], uint16(n+1))
	le.PutUint16(page[2:], uint16(headerSize+4*(n+1)))
	le.PutUint16(page[6:], uint16(cellTop))
	return true
}

func (g groveBS) Delete(page []byte, key []byte) bool {
	n := pageCount(page)
	i, exact := g.findIdx(page, key)
	if !exact {
		return false
	}
	off := int(le.Uint16(page[headerSize+4*i:]))
	kl := int(le.Uint16(page[headerSize+4*i+2:]))
	sz := kl + 8
	cellTop := int(le.Uint16(page[6:]))
	// Compact the cell region: cells below the hole slide up.
	copy(page[cellTop+sz:off+sz], page[cellTop:off])
	copy(page[headerSize+4*i:headerSize+4*(n-1)], page[headerSize+4*(i+1):headerSize+4*n])
	for j := 0; j < n-1; j++ {
		o := int(le.Uint16(page[headerSize+4*j:]))
		if o < off {
			le.PutUint16(page[headerSize+4*j:], uint16(o+sz))
		}
	}
	le.PutUint16(page[0:], uint16(n-1))
	le.PutUint16(page[2:], uint16(headerSize+4*(n-1)))
	le.PutUint16(page[6:], uint16(cellTop+sz))
	return true
}

// ---- seg-b: relative-offset directory + packed heap + ptr array.

type segBS struct{ segB }

func (segBS) Name() string { return "seg-b" }

func (segBS) heapBase(n int) int { return headerSize + 2*(n+1) }

func (g segBS) findIdx(page []byte, t []byte) (idx int, exact bool) {
	n := pageCount(page)
	hb := g.heapBase(n)
	lo, hi := 0, n-1
	idx = n
	for lo <= hi {
		m := int(uint(lo+hi) >> 1)
		off := hb + int(le.Uint16(page[headerSize+2*m:]))
		end := hb + int(le.Uint16(page[headerSize+2*m+2:]))
		c := bytes.Compare(page[off:end], t)
		if c == 0 {
			return m, true
		}
		if c < 0 {
			lo = m + 1
		} else {
			idx = m
			hi = m - 1
		}
	}
	return lo, false
}

func (g segBS) Insert(page []byte, s Sep) bool {
	n := pageCount(page)
	p := pagePrefix(page)
	if p > 0 && gatePrefix(s.Key, page[ContentEnd-p:ContentEnd]) != 0 {
		return false // outside the page prefix's key space
	}
	t := s.Key[p:]
	heapEnd := int(le.Uint16(page[headerSize+2*n:])) // relative
	hb := g.heapBase(n)
	ptrBase := ContentEnd - p - 8*n
	sl := len(t)
	// dir +2, heap +sl, ptrs +8
	if hb+2+heapEnd+sl > ptrBase-8 {
		return false
	}
	i, exact := g.findIdx(page, t)
	if exact {
		return false
	}
	relOff := int(le.Uint16(page[headerSize+2*i:]))
	// Heap: shift [0,relOff) right 2 (dir grows), [relOff,end) right 2+sl.
	copy(page[hb+2+relOff+sl:hb+2+heapEnd+sl], page[hb+relOff:hb+heapEnd])
	copy(page[hb+2:hb+2+relOff], page[hb:hb+relOff])
	copy(page[hb+2+relOff:], t)
	// Directory: open slot i, bump relative offsets past it by sl.
	copy(page[headerSize+2*(i+1):headerSize+2*(n+2)], page[headerSize+2*i:headerSize+2*(n+1)])
	le.PutUint16(page[headerSize+2*i:], uint16(relOff))
	for j := i + 1; j <= n+1; j++ {
		o := int(le.Uint16(page[headerSize+2*j:]))
		le.PutUint16(page[headerSize+2*j:], uint16(o+sl))
	}
	// Pointer array: entries [0,i) slide down 8.
	copy(page[ptrBase-8:ptrBase-8+8*i], page[ptrBase:ptrBase+8*i])
	le.PutUint64(page[ptrBase-8+8*i:], s.Ptr)
	le.PutUint16(page[0:], uint16(n+1))
	le.PutUint16(page[2:], uint16(g.heapBase(n+1)+heapEnd+sl))
	return true
}

func (g segBS) Delete(page []byte, key []byte) bool {
	n := pageCount(page)
	p := pagePrefix(page)
	if p > 0 && gatePrefix(key, page[ContentEnd-p:ContentEnd]) != 0 {
		return false
	}
	t := key[p:]
	i, exact := g.findIdx(page, t)
	if !exact {
		return false
	}
	hb := g.heapBase(n)
	heapEnd := int(le.Uint16(page[headerSize+2*n:]))
	relOff := int(le.Uint16(page[headerSize+2*i:]))
	relEnd := int(le.Uint16(page[headerSize+2*(i+1):]))
	sl := relEnd - relOff
	ptrBase := ContentEnd - p - 8*n
	// Heap: close the hole (all writes at or above hb).
	copy(page[hb+relOff:hb+heapEnd-sl], page[hb+relEnd:hb+heapEnd])
	// Directory next, while the old sentinel slot at hb-2 is still intact:
	// drop slot i, decrease offsets past it by sl.
	copy(page[headerSize+2*i:headerSize+2*n], page[headerSize+2*(i+1):headerSize+2*(n+1)])
	for j := i; j <= n-1; j++ {
		o := int(le.Uint16(page[headerSize+2*j:]))
		le.PutUint16(page[headerSize+2*j:], uint16(o-sl))
	}
	// Only now slide the heap left 2 over the dead sentinel slot.
	copy(page[hb-2:hb-2+heapEnd-sl], page[hb:hb+heapEnd-sl])
	// Pointer array: entries [0,i) slide up 8.
	copy(page[ptrBase+8:ptrBase+8+8*i], page[ptrBase:ptrBase+8*i])
	le.PutUint16(page[0:], uint16(n-1))
	le.PutUint16(page[2:], uint16(g.heapBase(n-1)+heapEnd-sl))
	return true
}

// ---- groups-b: restart groups + ptr array + (Off,Base,Cnt) table. Every
// splice rewrites the backward tail (ptr array + table) — a few hundred
// bytes — because both anchor to the moving ptrBase.

type groupsBS struct{ groupsB }

func (groupsBS) Name() string { return "groups-b" }

// decodeAll extracts every separator (full key) from the page into a reused
// arena — zero allocations at steady state. Spike-grade splice for the
// grouped layout is decode + edit + rebuild: an honest UPPER BOUND, labeled
// as such. A production implementation could splice the key region locally,
// but Base renumbering and the ptr-array/table tail relocation touch every
// group on any edit, so the bound is not absurdly loose; the review pass
// audits this claim.
func (g groupsBS) decodeAll(page []byte, out []Sep) []Sep {
	n := pageCount(page)
	p := pagePrefix(page)
	nR := int(le.Uint16(page[6:]))
	ptrBase := ContentEnd - p - 8*n
	prefix := page[ContentEnd-p : ContentEnd]
	groupsArena = groupsArena[:0]
	starts := groupsStarts[:0]
	var prev []byte
	for j := 0; j < nR; j++ {
		tb := ptrBase - gTableEntry*(j+1)
		off := int(le.Uint16(page[tb:]))
		base := int(le.Uint16(page[tb+2:]))
		cnt := int(page[tb+4])
		sl := int(le.Uint16(page[off:]))
		prev = append(prev[:0], page[off+2:off+2+sl]...)
		starts = append(starts, len(groupsArena))
		groupsArena = append(append(groupsArena, prefix...), prev...)
		out = append(out, Sep{Ptr: le.Uint64(page[ptrBase+8*base:])})
		pos := off + 2 + sl
		for i := 1; i < cnt; i++ {
			sh := int(le.Uint16(page[pos:]))
			u := int(le.Uint16(page[pos+2:]))
			prev = append(prev[:sh], page[pos+4:pos+4+u]...)
			starts = append(starts, len(groupsArena))
			groupsArena = append(append(groupsArena, prefix...), prev...)
			out = append(out, Sep{Ptr: le.Uint64(page[ptrBase+8*(base+i):])})
			pos += 4 + u
		}
	}
	starts = append(starts, len(groupsArena))
	for i := range out {
		out[i].Key = groupsArena[starts[i]:starts[i+1]]
	}
	groupsStarts = starts
	groupsPrev = prev
	return out
}

var (
	groupsScratch []Sep
	groupsArena   []byte
	groupsStarts  []int
	groupsPrev    []byte
)

// Insert and Delete rebuild the page, and Build recomputes the shared
// prefix, so keys outside the current prefix's space are legal here —
// unlike the local splicers, which cannot change an established prefix.
func (g groupsBS) Insert(page []byte, s Sep) bool {
	seps := g.decodeAll(page, groupsScratch[:0])
	groupsScratch = seps
	i, exact := findSep(seps, s.Key)
	if exact {
		return false
	}
	n := len(seps)
	seps = append(seps, Sep{})
	copy(seps[i+1:], seps[i:n])
	seps[i] = s
	old := pageCount(page)
	if got := g.groupsB.Build(brTmp, seps, ptr0(page)); got != old+1 {
		return false // did not fit; page untouched, brTmp is scratch
	}
	copy(page, brTmp)
	return true
}

func (g groupsBS) Delete(page []byte, key []byte) bool {
	seps := g.decodeAll(page, groupsScratch[:0])
	groupsScratch = seps
	i, exact := findSep(seps, key)
	if !exact {
		return false
	}
	seps = append(seps[:i], seps[i+1:]...)
	// A delete can GROW the encoding (group phases shift; deltas become
	// restarts), so the rebuild must be verified: silently dropping the
	// tail separators would orphan subtrees.
	if got := g.groupsB.Build(brTmp, seps, ptr0(page)); got != len(seps) {
		return false // page untouched; caller must split/merge instead
	}
	copy(page, brTmp)
	return true
}

func findSep(seps []Sep, key []byte) (int, bool) {
	lo, hi := 0, len(seps)-1
	idx := len(seps)
	for lo <= hi {
		m := int(uint(lo+hi) >> 1)
		c := bytes.Compare(seps[m].Key, key)
		if c == 0 {
			return m, true
		}
		if c < 0 {
			lo = m + 1
		} else {
			idx = m
			hi = m - 1
		}
	}
	return idx, false
}

// Splicers enumerates the round-2 survivors.
func Splicers() []BranchSplicer {
	return []BranchSplicer{groveBS{}, segBS{}, groupsBS{}}
}
