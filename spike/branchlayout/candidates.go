package branchlayout

import "bytes"

// groveB — control: (Off u16, KeyLen u16) directory growing forward from the
// header, cells (key ‖ ptr u64) growing backward from ContentEnd, full
// plaintext separators, no page-wide prefix.
type groveB struct{}

func (groveB) Name() string { return "grove-b" }

func (groveB) Build(page []byte, ps []Sep, p0 uint64) int {
	clear(page)
	cellTop := ContentEnd
	n := 0
	for _, s := range ps {
		cell := len(s.Key) + 8
		if headerSize+4*(n+1) > cellTop-cell {
			break
		}
		cellTop -= cell
		copy(page[cellTop:], s.Key)
		le.PutUint64(page[cellTop+len(s.Key):], s.Ptr)
		le.PutUint16(page[headerSize+4*n:], uint16(cellTop))
		le.PutUint16(page[headerSize+4*n+2:], uint16(len(s.Key)))
		n++
	}
	putHeader(page, n, headerSize+4*n, 0, p0)
	return n
}

func (groveB) Descend(page []byte, key []byte) uint64 {
	n := pageCount(page)
	lo, hi, idx := 0, n-1, -1
	for lo <= hi {
		m := int(uint(lo+hi) >> 1)
		off := int(le.Uint16(page[headerSize+4*m:]))
		kl := int(le.Uint16(page[headerSize+4*m+2:]))
		if bytes.Compare(page[off:off+kl], key) <= 0 {
			idx = m
			lo = m + 1
		} else {
			hi = m - 1
		}
	}
	if idx < 0 {
		return ptr0(page)
	}
	off := int(le.Uint16(page[headerSize+4*idx:]))
	kl := int(le.Uint16(page[headerSize+4*idx+2:]))
	return le.Uint64(page[off+kl:])
}

// gmdbB — control: page-wide prefix P stored once at ContentEnd-P, directory
// (Off u16, SuffixLen u16), cells (suffix ‖ ptr u64) backward below the
// prefix.
type gmdbB struct{}

func (gmdbB) Name() string { return "gmdb-b" }

// buildPrefix computes the shared prefix of a candidate fit, twice, since
// the prefix length and the number of fitting separators interdepend.
func sharedPrefix(ps []Sep, n int) int {
	if n < 2 {
		return 0
	}
	return lcp(ps[0].Key, ps[n-1].Key)
}

func (gmdbB) Build(page []byte, ps []Sep, p0 uint64) int {
	clear(page)
	n := len(ps)
	for pass := 0; pass < 2; pass++ {
		p := sharedPrefix(ps, n)
		fit := 0
		used := headerSize
		cell := 0
		for _, s := range ps {
			c := len(s.Key) - p + 8
			if used+4*(fit+1)+cell+c+p > ContentEnd-headerSize+headerSize {
				break
			}
			cell += c
			fit++
		}
		n = fit
		_ = used
	}
	p := sharedPrefix(ps, n)
	cellTop := ContentEnd - p
	copy(page[cellTop:], ps[0].Key[:p])
	fit := 0
	for _, s := range ps[:n] {
		sl := len(s.Key) - p
		cell := sl + 8
		if headerSize+4*(fit+1) > cellTop-cell {
			break
		}
		cellTop -= cell
		copy(page[cellTop:], s.Key[p:])
		le.PutUint64(page[cellTop+sl:], s.Ptr)
		le.PutUint16(page[headerSize+4*fit:], uint16(cellTop))
		le.PutUint16(page[headerSize+4*fit+2:], uint16(sl))
		fit++
	}
	putHeader(page, fit, headerSize+4*fit, p, p0)
	return fit
}

func (gmdbB) Descend(page []byte, key []byte) uint64 {
	n := pageCount(page)
	p := pagePrefix(page)
	t := key
	if p > 0 {
		prefix := page[ContentEnd-p : ContentEnd]
		switch gatePrefix(key, prefix) {
		case -1:
			return ptr0(page)
		case 1:
			off := int(le.Uint16(page[headerSize+4*(n-1):]))
			sl := int(le.Uint16(page[headerSize+4*(n-1)+2:]))
			return le.Uint64(page[off+sl:])
		}
		t = key[p:]
	}
	lo, hi, idx := 0, n-1, -1
	for lo <= hi {
		m := int(uint(lo+hi) >> 1)
		off := int(le.Uint16(page[headerSize+4*m:]))
		sl := int(le.Uint16(page[headerSize+4*m+2:]))
		if bytes.Compare(page[off:off+sl], t) <= 0 {
			idx = m
			lo = m + 1
		} else {
			hi = m - 1
		}
	}
	if idx < 0 {
		return ptr0(page)
	}
	off := int(le.Uint16(page[headerSize+4*idx:]))
	sl := int(le.Uint16(page[headerSize+4*idx+2:]))
	return le.Uint64(page[off+sl:])
}

// segB — the leaf segregation lesson transferred: page-wide prefix,
// offsets-only directory (u16 × n+1, lengths from adjacent offsets), packed
// suffix heap forward, pointer array (8B × n) backward below the prefix.
// A descend touches directory + heap; exactly one pointer-array read at the
// end.
type segB struct{}

func (segB) Name() string { return "seg-b" }

func (segB) Build(page []byte, ps []Sep, p0 uint64) int {
	clear(page)
	n := len(ps)
	for pass := 0; pass < 2; pass++ {
		p := sharedPrefix(ps, n)
		fit := 0
		heap := 0
		for _, s := range ps {
			sl := len(s.Key) - p
			// dir (n+1 offsets) + heap + ptrs + prefix
			if headerSize+2*(fit+2)+heap+sl+8*(fit+1)+p > ContentEnd {
				break
			}
			heap += sl
			fit++
		}
		n = fit
	}
	p := sharedPrefix(ps, n)
	copy(page[ContentEnd-p:], ps[0].Key[:p])
	// Final fit with the settled prefix.
	fit, heap := 0, 0
	for _, s := range ps[:n] {
		sl := len(s.Key) - p
		if headerSize+2*(fit+2)+heap+sl+8*(fit+1)+p > ContentEnd {
			break
		}
		heap += sl
		fit++
	}
	// Directory offsets are heap-relative: growing the directory by a slot
	// moves the heap base without invalidating a single stored offset.
	dirEnd := headerSize + 2*(fit+1)
	ho := 0
	ptrBase := ContentEnd - p - 8*fit
	for i, s := range ps[:fit] {
		le.PutUint16(page[headerSize+2*i:], uint16(ho))
		copy(page[dirEnd+ho:], s.Key[p:])
		ho += len(s.Key) - p
		le.PutUint64(page[ptrBase+8*i:], s.Ptr)
	}
	le.PutUint16(page[headerSize+2*fit:], uint16(ho)) // sentinel offset
	putHeader(page, fit, dirEnd+ho, p, p0)
	return fit
}

func (segB) Descend(page []byte, key []byte) uint64 {
	n := pageCount(page)
	p := pagePrefix(page)
	t := key
	if p > 0 {
		prefix := page[ContentEnd-p : ContentEnd]
		switch gatePrefix(key, prefix) {
		case -1:
			return ptr0(page)
		case 1:
			return le.Uint64(page[ContentEnd-p-8:])
		}
		t = key[p:]
	}
	hb := headerSize + 2*(n+1) // heap base
	lo, hi, idx := 0, n-1, -1
	for lo <= hi {
		m := int(uint(lo+hi) >> 1)
		off := hb + int(le.Uint16(page[headerSize+2*m:]))
		end := hb + int(le.Uint16(page[headerSize+2*m+2:]))
		if bytes.Compare(page[off:end], t) <= 0 {
			idx = m
			lo = m + 1
		} else {
			hi = m - 1
		}
	}
	if idx < 0 {
		return ptr0(page)
	}
	return le.Uint64(page[ContentEnd-p-8*(n-idx):])
}

// groupsB — maximum density candidate: page-wide prefix, then leaf-style
// restart groups over the suffixes (restart: [SL u16][suffix]; delta:
// [S u16][U u16][uns], predecessor-based), restart table entries
// (Off u16, Base u16, Cnt u8, pad u8) backward above the segregated pointer
// array. Phase 1 binary-searches restarts, phase 2 skip-scans the group.
type groupsB struct{ k int }

func (groupsB) Name() string { return "groups-b" }

func (g groupsB) target() int {
	if g.k == 0 {
		return 6
	}
	return g.k
}

const gTableEntry = 6

func (g groupsB) fitCount(ps []Sep, p, K int) (n, nR int) {
	fit, de, gc := 0, headerSize, 0
	var prev []byte
	for _, s := range ps {
		if len(s.Key) < p {
			break // cannot share the candidate prefix: ends the fit run
		}
		sfx := s.Key[p:]
		restart := gc == 0 || gc == K
		var sz int
		if restart {
			sz = 2 + len(sfx)
		} else {
			sz = 4 + len(sfx) - lcp(prev, sfx)
		}
		tbl := gTableEntry * nR
		if restart {
			tbl += gTableEntry
		}
		if de+sz+tbl+8*(fit+1)+p > ContentEnd {
			break
		}
		de += sz
		if restart {
			nR++
			gc = 0
		}
		gc++
		fit++
		prev = sfx
	}
	return fit, nR
}

func (g groupsB) Build(page []byte, ps []Sep, p0 uint64) int {
	clear(page)
	K := g.target()
	// The page prefix and the fitting set interdepend and can oscillate
	// (a longer prefix admits more separators whose true shared prefix is
	// shorter — budgeted sizes then undercount and the write overflows).
	// The global prefix is always valid: a subset's lcp is >= it. One
	// improvement attempt with the subset's longer prefix is accepted only
	// if the set IT admits still shares that prefix.
	p := sharedPrefix(ps, len(ps))
	n, _ := g.fitCount(ps, p, K)
	if p2 := sharedPrefix(ps, n); p2 > p {
		if n2, _ := g.fitCount(ps, p2, K); sharedPrefix(ps, n2) >= p2 {
			p, n = p2, n2
		}
	}
	copy(page[ContentEnd-p:], ps[0].Key[:p])
	ptrBase := ContentEnd - p - 8*n
	de, nR, gc := headerSize, 0, 0
	var prev []byte
	for i, s := range ps[:n] {
		sfx := s.Key[p:]
		restart := gc == 0 || gc == K
		if restart {
			base := ptrBase - gTableEntry*(nR+1)
			le.PutUint16(page[base:], uint16(de))
			le.PutUint16(page[base+2:], uint16(i))
			page[base+4] = 1
			nR++
			gc = 0
			le.PutUint16(page[de:], uint16(len(sfx)))
			copy(page[de+2:], sfx)
			de += 2 + len(sfx)
		} else {
			page[ptrBase-gTableEntry*nR+4]++
			sh := lcp(prev, sfx)
			le.PutUint16(page[de:], uint16(sh))
			le.PutUint16(page[de+2:], uint16(len(sfx)-sh))
			copy(page[de+4:], sfx[sh:])
			de += 4 + len(sfx) - sh
		}
		gc++
		prev = sfx
		le.PutUint64(page[ptrBase+8*i:], s.Ptr)
	}
	putHeader(page, n, de, p, p0)
	le.PutUint16(page[6:], uint16(nR)) // reserved slot holds group count
	return n
}

func (g groupsB) Descend(page []byte, key []byte) uint64 {
	n := pageCount(page)
	p := pagePrefix(page)
	nR := int(le.Uint16(page[6:]))
	ptrBase := ContentEnd - p - 8*n
	t := key
	if p > 0 {
		prefix := page[ContentEnd-p : ContentEnd]
		switch gatePrefix(key, prefix) {
		case -1:
			return ptr0(page)
		case 1:
			return le.Uint64(page[ContentEnd-p-8:])
		}
		t = key[p:]
	}
	rk := func(j int) []byte {
		base := ptrBase - gTableEntry*(j+1)
		off := int(le.Uint16(page[base:]))
		sl := int(le.Uint16(page[off:]))
		return page[off+2 : off+2+sl]
	}
	lo, hi, j := 0, nR-1, -1
	for lo <= hi {
		m := int(uint(lo+hi) >> 1)
		if bytes.Compare(rk(m), t) <= 0 {
			j = m
			lo = m + 1
		} else {
			hi = m - 1
		}
	}
	if j < 0 {
		return ptr0(page)
	}
	tb := ptrBase - gTableEntry*(j+1)
	off := int(le.Uint16(page[tb:]))
	base := int(le.Uint16(page[tb+2:]))
	cnt := int(page[tb+4])
	// Phase 2: skip scan for the last entry <= t. The restart itself is <= t.
	sl := int(le.Uint16(page[off:]))
	l0 := lcp(page[off+2:off+2+sl], t)
	idx := 0 // within group; current best
	pos := off + 2 + sl
	for i := 1; i < cnt; i++ {
		sh := int(le.Uint16(page[pos:]))
		u := int(le.Uint16(page[pos+2:]))
		uns := page[pos+4 : pos+4+u]
		pos += 4 + u
		if sh > l0 { // entry < t
			idx = i
			continue
		}
		if sh < l0 { // entry > t: done
			break
		}
		c, li := compareLCP(uns, t[l0:])
		if c > 0 {
			break
		}
		idx = i
		if c == 0 {
			break
		}
		l0 += li
	}
	return le.Uint64(page[ptrBase+8*(base+idx):])
}

func compareLCP(a, b []byte) (cmp, l int) {
	n := min(len(a), len(b))
	for l < n {
		if a[l] != b[l] {
			if a[l] < b[l] {
				return -1, l
			}
			return 1, l
		}
		l++
	}
	switch {
	case len(a) < len(b):
		return -1, l
	case len(a) > len(b):
		return 1, l
	}
	return 0, l
}

// Candidates enumerates the branch encodings under measurement.
func Candidates() []Branch {
	return []Branch{groveB{}, gmdbB{}, segB{}, groupsB{}}
}
