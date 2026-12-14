package node

import (
	"bytes"
	"fmt"
)

// BranchPlain is the plain branch layout: a forward directory of
// (Offset u16, KeyLen u16) records in key order growing from the content
// start, and backward-packed cells of full separator bytes followed by an
// 8-byte child pointer. Full keys are the latency floor; the layout suits
// small hot trees where separator minimization already removed most
// compression opportunity. It is its own layout, not a segregated page
// without a prefix: the offset-and-length directory descends faster
// than the segregated slot-and-heap indirection on every benchmarked
// corpus, the one storing no prefix included, and the registry is
// fixed to it.
//
// An overflow separator marks bit 15 of its KeyLen record; its cell holds
// the resident first T bytes, the 12-byte key-extent reference, then the
// child pointer.
type BranchPlain struct{}

// errPlain* are the plain branch's verdicts: a directory past the
// content, a cell outside the content, an index past the directory.
const (
	errPlainDir   StructError = "type 0x3 page: directory overruns the content"
	errPlainCell  StructError = "type 0x3 page: cell outside the content"
	errPlainIndex StructError = "type 0x3 page: separator index past the directory"
)

// plainDir bounds the page's directory before anything is read
// through it: the separator count, the directory's end (below which
// no cell may begin) and the content end. ok=false on a short page
// or a directory past the content — errPlainDir, named by the caller
// so this stays inlinable.
func plainDir(c *Config, page []byte) (n, dirEnd, ce int, ok bool) {
	if len(page) < c.PageSize {
		return 0, 0, 0, false
	}
	n = pageCount(page)
	dirEnd = branchStart(c) + plainDirEntry*n
	ce = c.contentEnd()
	return n, dirEnd, ce, dirEnd <= ce
}

// plainCell is plainRecord plus the bound: the whole cell — resident
// bytes, the reference when marked, the pointer — must lie inside
// [dirEnd, ce), with marked cells holding exact resident cut T and
// KeyExt.Len > T.
func plainCell(c *Config, page []byte, i, dirEnd, ce int) (off, kl int, ovf, ok bool) {
	off, kl, ovf = plainRecord(c, page, i)
	if !ovf {
		return off, kl, false, within(off, kl+8, dirEnd, ce)
	}
	it := c.inlineT()
	if kl != it || !within(off, kl+keyExtSize+8, dirEnd, ce) {
		return 0, 0, false, false
	}
	if getKeyExt(page[off+kl:]).Len <= uint32(it) {
		return 0, 0, false, false
	}
	return off, kl, true, true
}

func (BranchPlain) Type() byte { return PageBranchPlain }

const plainDirEntry = 4

// plainSepResident is the separator's on-page key length.
func plainSepResident(c *Config, s Sep) int {
	if s.KeyExt != nil {
		return min(len(s.Key), c.inlineT())
	}
	return len(s.Key)
}

// plainCellSize is the full cell size for s.
func plainCellSize(c *Config, s Sep) int {
	sz := plainSepResident(c, s) + 8
	if s.KeyExt != nil {
		sz += keyExtSize
	}
	return sz
}

// plainRecord reads directory record i: cell offset, resident key length,
// and the overflow marker.
func plainRecord(c *Config, page []byte, i int) (off, kl int, ovf bool) {
	bs := branchStart(c)
	rec := le.Uint32(page[bs+plainDirEntry*i:])
	off = int(uint16(rec))
	raw := int(rec >> 16)
	return off, raw &^ ovfMark, raw&ovfMark != 0
}

// plainPtrAt returns record i's child pointer; ok=false when the cell
// does not lie inside [dirEnd, ce).
func plainPtrAt(c *Config, page []byte, i, dirEnd, ce int) (UnitID, bool) {
	off, kl, ovf, ok := plainCell(c, page, i, dirEnd, ce)
	if !ok {
		return 0, false
	}
	pos := off + kl
	if ovf {
		pos += keyExtSize
	}
	return UnitID(le.Uint64(page[pos:])), true
}

// plainPutCell writes s's cell ending at top, returning the new top and
// the record fields.
func plainPutCell(c *Config, page []byte, top int, s Sep) (newTop, kl int, raw uint16) {
	kl = plainSepResident(c, s)
	sz := plainCellSize(c, s)
	top -= sz
	copy(page[top:], s.Key[:kl])
	pos := top + kl
	rawKL := uint16(kl)
	if s.KeyExt != nil {
		putKeyExt(page[pos:], *s.KeyExt)
		pos += keyExtSize
		rawKL |= ovfMark
	}
	le.PutUint64(page[pos:], uint64(s.Ptr))
	return top, kl, rawKL
}

// Fit is Build's dry run: how many of ps fit one page, no page written.
func (l BranchPlain) Fit(c *Config, ps []Sep) int {
	ce := c.contentEnd()
	bs := branchStart(c)
	top := ce
	n := 0
	for _, s := range ps {
		cell := plainCellSize(c, s)
		if bs+plainDirEntry*(n+1) > top-cell {
			break
		}
		top -= cell
		n++
	}
	return n
}

// Build fills page from sorted separators and returns how many fit.
// Suffix bounds, when declared, reset to the empty interval — the tree
// tier sets them from child bounds.
func (l BranchPlain) Build(c *Config, page []byte, ps []Sep, p0 UnitID) int {
	clear(page[:headerSize])
	if c.SuffixWidth > 0 {
		resetSuffixBounds(page)
	}
	ce := c.contentEnd()
	bs := branchStart(c)
	top := ce
	n := 0
	for _, s := range ps {
		cell := plainCellSize(c, s)
		if bs+plainDirEntry*(n+1) > top-cell {
			break
		}
		var raw uint16
		top, _, raw = plainPutCell(c, page, top, s)
		le.PutUint16(page[bs+plainDirEntry*n:], uint16(top))
		le.PutUint16(page[bs+plainDirEntry*n+2:], raw)
		n++
	}
	dirEnd := bs + plainDirEntry*n
	clear(page[dirEnd:top])
	clear(page[ce:c.PageSize])
	putBranchHeader(c, page, l.Type(), n, dirEnd, 0, p0)
	if n == 0 {
		// Empty-page convention: CellTop 0 means "no cells, top is the
		// content end" — the true top (contentEnd) exceeds u16 at 64 KiB
		// pages without checksums.
		putCellTop(page, 0)
	} else {
		putCellTop(page, top)
	}
	return n
}

// findIdx returns the insertion index for key — the first separator
// ordering >= key — and whether that separator matched exactly, over
// the directory plainDir bounded; a cell outside the content is the
// verdict.
func (l BranchPlain) findIdx(c *Config, page []byte, n, dirEnd, ce int, key []byte, tc TailCompare) (int, bool, error) {
	bs := branchStart(c)
	lo, hi := 0, n-1
	for lo <= hi {
		m := int(uint(lo+hi) >> 1)
		rec := le.Uint32(page[bs+plainDirEntry*m:])
		off := int(uint16(rec))
		raw := int(rec >> 16)
		kl := raw &^ ovfMark
		var cc int
		if raw&ovfMark != 0 {
			it := c.inlineT()
			if kl != it || off < dirEnd || off+kl+keyExtSize+8 > ce {
				return 0, false, errPlainCell
			}
			ke := getKeyExt(page[off+kl:])
			if ke.Len <= uint32(it) {
				return 0, false, errPlainCell
			}
			cc = cmpOvf(page[off:off+kl], ke, key, tc)
		} else {
			if off < dirEnd || off+kl+8 > ce {
				return 0, false, errPlainCell
			}
			cc = bytes.Compare(page[off:off+kl], key)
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
func (l BranchPlain) Descend(c *Config, page []byte, key []byte, tc TailCompare) (UnitID, error) {
	_, child, err := l.DescendIdx(c, page, key, tc)
	return child, err
}

// DescendIdx is Descend returning also the separator index whose pointer
// was taken; -1 names the below-first-separator child.
func (l BranchPlain) DescendIdx(c *Config, page []byte, key []byte, tc TailCompare) (int, UnitID, error) {
	n, dirEnd, ce, ok := plainDir(c, page)
	if !ok {
		return 0, 0, errPlainDir
	}
	i, exact, err := l.findIdx(c, page, n, dirEnd, ce, key, tc)
	if err != nil {
		return 0, 0, err
	}
	if !exact {
		i-- // last separator <= key
	}
	if i < 0 {
		return -1, ptr0(c, page), nil
	}
	ptr, ok := plainPtrAt(c, page, i, dirEnd, ce)
	if !ok {
		return 0, 0, errPlainCell
	}
	return i, ptr, nil
}

// Ptr0 is the below-first-separator child pointer.
func (l BranchPlain) Ptr0(c *Config, page []byte) UnitID { return ptr0(c, page) }

// SetChild overwrites separator idx's child pointer in place; idx -1
// names the below-first-separator pointer. Legal only on a writable
// (open-batch) page — an in-place write to a committed page would
// violate the copy-on-write invariant. A foreign page or an
// out-of-range idx is a caller bug and panics: a silent misdirected
// 8-byte write would corrupt the page.
func (l BranchPlain) SetChild(c *Config, page []byte, idx int, child UnitID) {
	if len(page) < c.PageSize || !owns(page, l.Type()) || idx >= pageCount(page) {
		if len(page) < headerSize {
			panic(fmt.Sprintf("node: SetChild on %d-byte page, idx %d", len(page), idx))
		}
		panic(fmt.Sprintf("node: SetChild on type %#x page, idx %d of %d (len %d)", pageType(page), idx, pageCount(page), len(page)))
	}
	if idx < 0 {
		putPtr0(c, page, child)
		return
	}
	off, kl, ovf := plainRecord(c, page, idx)
	pos := off + kl
	if ovf {
		pos += keyExtSize
	}
	le.PutUint64(page[pos:], uint64(child))
}

// DecodeAll walks every separator in order. Key views borrow the page
// (the plain layout stores full separator bytes); the reference points
// at per-call storage — both valid only until the next call. kb is
// unused here; the segregated layout assembles keys into it.
//
// Deliberately duplicates SepAt's decode body: a shared per-separator
// core is over the inline budget, and the extracted-call form measured
// DecodeAll at 3-4x (one non-inlined call per separator on the
// splice-rebuild and cursor ensureKids paths) with SepAt gaining an
// unconditional heap alloc. TestSepAtMatchesDecodeAll pins the two
// bodies against drift.
func (l BranchPlain) DecodeAll(c *Config, page []byte, kb *[]byte, sink func(s Sep)) error {
	n, dirEnd, ce, ok := plainDir(c, page)
	if !ok {
		return errPlainDir
	}
	for i := 0; i < n; i++ {
		off, kl, ovf, ok := plainCell(c, page, i, dirEnd, ce)
		if !ok {
			return errPlainCell
		}
		pos := off + kl
		s := Sep{Key: page[off:pos]}
		if ovf {
			ke := getKeyExt(page[pos:])
			s.KeyExt = &ke
			pos += keyExtSize
		}
		s.Ptr = UnitID(le.Uint64(page[pos:]))
		sink(s)
	}
	return nil
}

// InsertSep splices s in; false when it does not fit. s.Key must be
// absent. The page must have been initialized by Build.
func (l BranchPlain) InsertSep(c *Config, page []byte, s Sep, tc TailCompare) (bool, error) {
	if !owns(page, l.Type()) {
		return false, nil // never Built, or another layout's page
	}
	n, dirEnd, ce, ok := plainDir(c, page)
	if !ok {
		return false, errPlainDir
	}
	bs := branchStart(c)
	top := cellTop(page)
	if n == 0 {
		top = ce // CellTop 0 is the empty-page convention
	}
	sz := plainCellSize(c, s)
	if bs+plainDirEntry*(n+1) > top-sz {
		return false, nil
	}
	i, exact, err := l.findIdx(c, page, n, dirEnd, ce, s.Key, tc)
	if err != nil {
		return false, err
	}
	if exact {
		return false, nil
	}
	var raw uint16
	top, _, raw = plainPutCell(c, page, top, s)
	copy(page[bs+plainDirEntry*(i+1):bs+plainDirEntry*(n+1)], page[bs+plainDirEntry*i:bs+plainDirEntry*n])
	le.PutUint16(page[bs+plainDirEntry*i:], uint16(top))
	le.PutUint16(page[bs+plainDirEntry*i+2:], raw)
	le.PutUint16(page[2:], uint16(n+1))
	le.PutUint16(page[6:], uint16(bs+plainDirEntry*(n+1)))
	putCellTop(page, top)
	return true, nil
}

// SepCount is the separator count (children = SepCount + 1).
func (BranchPlain) SepCount(c *Config, page []byte) int { return pageCount(page) }

// ChildAt returns child pointer ci in [0, SepCount] without copying keys.
func (l BranchPlain) ChildAt(c *Config, page []byte, ci int) (UnitID, error) {
	n, dirEnd, ce, ok := plainDir(c, page)
	if !ok {
		return 0, errPlainDir
	}
	if ci < 0 || ci > n {
		return 0, errPlainIndex
	}
	if ci == 0 {
		return ptr0(c, page), nil
	}
	ptr, ok := plainPtrAt(c, page, ci-1, dirEnd, ce)
	if !ok {
		return 0, errPlainCell
	}
	return ptr, nil
}

// SepAt returns separator i without touching its neighbours: the key
// view borrows the page (kb unused here — plain cells store full
// resident bytes contiguously), overflow separators surface their
// resident bytes plus the reference, exactly DecodeAll's contract for
// the same index.
func (l BranchPlain) SepAt(c *Config, page []byte, i int, kb *[]byte) (Sep, error) {
	n, dirEnd, ce, ok := plainDir(c, page)
	if !ok {
		return Sep{}, errPlainDir
	}
	if i < 0 || i >= n {
		return Sep{}, errPlainIndex
	}
	off, kl, ovf, ok := plainCell(c, page, i, dirEnd, ce)
	if !ok {
		return Sep{}, errPlainCell
	}
	pos := off + kl
	s := Sep{Key: page[off:pos]}
	if ovf {
		ke := getKeyExt(page[pos:])
		s.KeyExt = &ke
		pos += keyExtSize
	}
	s.Ptr = UnitID(le.Uint64(page[pos:]))
	return s, nil
}

// StepPlainChildFence validates one BranchPlain (0x03) level routed to
// childIdx in [0, SepCount(page)] against incoming ancestor bounds [lo, hi)
// in a single header/directory pass without Sep allocations or scratch copies.
// lo and hi are caller-owned scratch/bound slices reused via [:0] on non-disarm
// success; they must have disjoint backing arrays and must not alias page.
func StepPlainChildFence(
	c *Config,
	page []byte,
	childIdx int,
	lo []byte, hasLo bool,
	hi []byte, hasHi bool,
) ([]byte, bool, []byte, bool, bool, error) {
	if len(page) < c.PageSize || !owns(page, PageBranchPlain) || page[1] != 0 || pageAux(page) != 0 || ExtentCount(page) != 0 {
		return lo, false, hi, false, false, errPlainShp
	}
	n, dirEnd, ce, ok := plainDir(c, page)
	if !ok {
		return lo, false, hi, false, false, errPlainDir
	}
	if childIdx < 0 || childIdx > n {
		return lo, false, hi, false, false, errFenceOrder
	}
	top := cellTop(page)
	if n == 0 {
		if top != 0 || pageDataEnd(page) != dirEnd {
			return lo, false, hi, false, false, errPlainShp
		}
		return lo, hasLo, hi, hasHi, false, nil
	}
	if pageDataEnd(page) != dirEnd || top < dirEnd || top > ce {
		return lo, false, hi, false, false, errPlainShp
	}
	var newLo, newHi []byte
	if childIdx > 0 {
		off, kl, ovf, cellOK := plainCell(c, page, childIdx-1, top, ce)
		if !cellOK {
			return lo, false, hi, false, false, errPlainCell
		}
		key := page[off : off+kl]
		if ovf {
			if hasLo {
				if _, ok := OvfSepMustBeGreater(key, lo); !ok {
					return lo, false, hi, false, false, errFenceOrder
				}
			}
			if hasHi {
				if _, ok := OvfSepMustBeLess(key, hi); !ok {
					return lo, false, hi, false, false, errFenceOrder
				}
			}
			return lo, false, hi, false, true, nil
		}
		if kl == 0 ||
			(hasLo && bytes.Compare(key, lo) < 0) ||
			(hasHi && bytes.Compare(key, hi) >= 0) {
			return lo, false, hi, false, false, errFenceOrder
		}
		newLo = key
	}
	if childIdx < n {
		off, kl, ovf, cellOK := plainCell(c, page, childIdx, top, ce)
		if !cellOK {
			return lo, false, hi, false, false, errPlainCell
		}
		key := page[off : off+kl]
		if ovf {
			if childIdx > 0 {
				if _, ok := OvfSepMustBeGreater(key, newLo); !ok {
					return lo, false, hi, false, false, errFenceOrder
				}
			} else if hasLo {
				if _, ok := OvfSepMustBeGreater(key, lo); !ok {
					return lo, false, hi, false, false, errFenceOrder
				}
			}
			if hasHi {
				if _, ok := OvfSepMustBeLess(key, hi); !ok {
					return lo, false, hi, false, false, errFenceOrder
				}
			}
			return lo, false, hi, false, true, nil
		}
		if kl == 0 ||
			(childIdx > 0 && bytes.Compare(key, newLo) <= 0) ||
			(childIdx == 0 && hasLo && bytes.Compare(key, lo) <= 0) ||
			(hasHi && bytes.Compare(key, hi) >= 0) {
			return lo, false, hi, false, false, errFenceOrder
		}
		newHi = key
	}
	for bLo, bHi := 0, n-1; bLo <= bHi; {
		m := int(uint(bLo+bHi) >> 1)
		if m < childIdx {
			if m < childIdx-1 {
				off, kl, ovf, cellOK := plainCell(c, page, m, top, ce)
				if !cellOK {
					return lo, false, hi, false, false, errPlainCell
				}
				mKey := page[off : off+kl]
				if ovf {
					disarm, ok := OvfSepMustBeLess(mKey, newLo)
					if !ok {
						return lo, false, hi, false, false, errFenceOrder
					}
					if disarm {
						return lo, false, hi, false, true, nil
					}
				} else if kl == 0 || bytes.Compare(mKey, newLo) >= 0 {
					return lo, false, hi, false, false, errFenceOrder
				}
			}
			bLo = m + 1
		} else {
			if m > childIdx {
				off, kl, ovf, cellOK := plainCell(c, page, m, top, ce)
				if !cellOK {
					return lo, false, hi, false, false, errPlainCell
				}
				mKey := page[off : off+kl]
				if ovf {
					disarm, ok := OvfSepMustBeGreater(mKey, newHi)
					if !ok {
						return lo, false, hi, false, false, errFenceOrder
					}
					if disarm {
						return lo, false, hi, false, true, nil
					}
				} else if kl == 0 || bytes.Compare(newHi, mKey) >= 0 {
					return lo, false, hi, false, false, errFenceOrder
				}
			}
			bHi = m - 1
		}
	}
	if childIdx > 0 {
		lo = append(lo[:0], newLo...)
		hasLo = true
	}
	if childIdx < n {
		hi = append(hi[:0], newHi...)
		hasHi = true
	}
	return lo, hasLo, hi, hasHi, false, nil
}

// ProbeOutsideChildInterval reports conservatively in zero allocations whether
// probe provably falls outside childIdx's local separator interval
// [sep[childIdx-1], sep[childIdx}) on branch page. It returns false whenever
// probe could route to childIdx, when an overflow bounding separator is
// encountered, or when page/childIdx has any structural or header fault so the
// caller falls through to full validation or root-to-leaf descent.
func ProbeOutsideChildInterval(c *Config, page []byte, childIdx int, probe []byte) bool {
	if len(page) < c.PageSize {
		return false
	}
	typ := page[0]
	switch typ {
	case PageBranchPlain:
		if page[1] != 0 || pageAux(page) != 0 || ExtentCount(page) != 0 {
			return false
		}
		n, dirEnd, ce, ok := plainDir(c, page)
		if !ok || childIdx < 0 || childIdx > n || n == 0 {
			return false
		}
		top := cellTop(page)
		if pageDataEnd(page) != dirEnd || top < dirEnd || top > ce {
			return false
		}
		bs := branchStart(c)
		var loKey []byte
		if childIdx > 0 {
			rec := le.Uint32(page[bs+plainDirEntry*(childIdx-1):])
			off := int(uint16(rec))
			raw := int(rec >> 16)
			if raw&ovfMark != 0 || raw == 0 || off < top || off+raw+8 > ce {
				return false
			}
			loKey = page[off : off+raw]
			cmp := bytes.Compare(probe, loKey)
			if cmp < 0 {
				return true
			}
			if cmp == 0 {
				return false
			}
		}
		if childIdx < n {
			rec := le.Uint32(page[bs+plainDirEntry*childIdx:])
			off := int(uint16(rec))
			raw := int(rec >> 16)
			if raw&ovfMark != 0 || raw == 0 || off < top || off+raw+8 > ce {
				return false
			}
			hiKey := page[off : off+raw]
			if bytes.Compare(probe, hiKey) >= 0 {
				return childIdx == 0 || bytes.Compare(loKey, hiKey) < 0
			}
		}
		return false
	case PageBranchSegBase, PageBranchSegBuffer:
		headStride := 0
		if typ == PageBranchSegBase {
			if page[1] != 0 || pageRegionBase(page) != 0 || ExtentCount(page) != 0 {
				return false
			}
			headStride = head4Size
		} else if page[1]&^bufKnownFlags != 0 || pageRegionBase(page) != 0 || ExtentCount(page) != 0 {
			return false
		}
		n, p, dirBase, hb, heapEnd, _, ce, ok := segbDirAt(c, page, headStride)
		if !ok || childIdx < 0 || childIdx > n || n == 0 {
			return false
		}
		if off0, _ := segbSlotAt(page, dirBase, 0); off0 != 0 {
			return false
		}
		var heads []byte
		if headStride > 0 {
			heads = page[dirBase-head4Size*n : dirBase]
		}
		validInlineSlot := func(idx int) ([]byte, bool) {
			span, ovf, spanOK := segbReadSpan(page, dirBase, idx, hb, heapEnd)
			if !spanOK || ovf || (p == 0 && len(span) == 0) {
				return nil, false
			}
			if headStride > 0 && getHead4At(heads, idx) != head4(span) {
				return nil, false
			}
			return span, true
		}
		probeSuf := probe
		if p > 0 {
			switch gatePrefix(probe, page[ce-p:ce]) {
			case -1:
				if childIdx == 0 {
					return false
				}
				_, slotOK := validInlineSlot(childIdx - 1)
				return slotOK
			case 1:
				if childIdx == n {
					return false
				}
				_, slotOK := validInlineSlot(childIdx)
				return slotOK
			}
			probeSuf = probe[p:]
		}
		var loSpan []byte
		if childIdx > 0 {
			var slotOK bool
			loSpan, slotOK = validInlineSlot(childIdx - 1)
			if !slotOK {
				return false
			}
			cmp := bytes.Compare(probeSuf, loSpan)
			if cmp < 0 {
				return true
			}
			if cmp == 0 {
				return false
			}
		}
		if childIdx < n {
			span, slotOK := validInlineSlot(childIdx)
			if !slotOK {
				return false
			}
			if bytes.Compare(probeSuf, span) >= 0 {
				return childIdx == 0 || bytes.Compare(loSpan, span) < 0
			}
		}
		return false
	default:
		return false
	}
}
