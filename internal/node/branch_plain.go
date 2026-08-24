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
// compression opportunity.
//
// An overflow separator marks bit 15 of its KeyLen record; its cell holds
// the resident first T bytes, the 12-byte key-extent reference, then the
// child pointer.
type BranchPlain struct{}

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
	off = int(le.Uint16(page[bs+plainDirEntry*i:]))
	raw := int(le.Uint16(page[bs+plainDirEntry*i+2:]))
	return off, raw &^ ovfMark, raw&ovfMark != 0
}

// plainCellSizeAt is the byte size of record i's cell.
func plainCellSizeAt(c *Config, page []byte, i int) int {
	_, kl, ovf := plainRecord(c, page, i)
	sz := kl + 8
	if ovf {
		sz += keyExtSize
	}
	return sz
}

// plainCmp orders record i's separator against a full probe key.
func plainCmp(c *Config, page []byte, i int, key []byte, tc TailCompare) int {
	off, kl, ovf := plainRecord(c, page, i)
	res := page[off : off+kl]
	if ovf {
		return cmpOvf(res, getKeyExt(page[off+kl:]), key, tc)
	}
	return bytes.Compare(res, key)
}

// plainPtrAt returns record i's child pointer.
func plainPtrAt(c *Config, page []byte, i int) UnitID {
	off, kl, ovf := plainRecord(c, page, i)
	pos := off + kl
	if ovf {
		pos += keyExtSize
	}
	return UnitID(le.Uint64(page[pos:]))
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

// Build fills page from sorted separators and returns how many fit.
// Suffix bounds, when declared, reset to the empty interval — the tree
// tier sets them from child bounds.
func (l BranchPlain) Build(c *Config, page []byte, ps []Sep, p0 UnitID) int {
	clear(page[:c.PageSize])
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
	putBranchHeader(c, page, l.Type(), n, bs+plainDirEntry*n, 0, p0)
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
// ordering >= key — and whether that separator matched exactly.
func (l BranchPlain) findIdx(c *Config, page []byte, key []byte, tc TailCompare) (int, bool) {
	return binarySearch(pageCount(page), func(m int) int {
		return plainCmp(c, page, m, key, tc)
	})
}

// Descend returns the child covering key.
func (l BranchPlain) Descend(c *Config, page []byte, key []byte, tc TailCompare) UnitID {
	_, child := l.DescendIdx(c, page, key, tc)
	return child
}

// DescendIdx is Descend returning also the separator index whose pointer
// was taken; -1 names the below-first-separator child.
func (l BranchPlain) DescendIdx(c *Config, page []byte, key []byte, tc TailCompare) (int, UnitID) {
	i, exact := l.findIdx(c, page, key, tc)
	if !exact {
		i-- // last separator <= key
	}
	if i < 0 {
		return -1, ptr0(c, page)
	}
	return i, plainPtrAt(c, page, i)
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
	if pageType(page) != l.Type() || idx >= pageCount(page) {
		panic(fmt.Sprintf("node: SetChild on type %#x page, idx %d of %d", pageType(page), idx, pageCount(page)))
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
func (l BranchPlain) DecodeAll(c *Config, page []byte, kb *[]byte, sink func(s Sep)) {
	n := pageCount(page)
	var ke KeyExtentRef
	for i := 0; i < n; i++ {
		off, kl, ovf := plainRecord(c, page, i)
		s := Sep{Key: page[off : off+kl], Ptr: plainPtrAt(c, page, i)}
		if ovf {
			ke = getKeyExt(page[off+kl:])
			s.KeyExt = &ke
		}
		sink(s)
	}
}

// InsertSep splices s in; false when it does not fit. s.Key must be
// absent. The page must have been initialized by Build.
func (l BranchPlain) InsertSep(c *Config, page []byte, s Sep, tc TailCompare) bool {
	if pageType(page) != l.Type() {
		return false // never Built, or another layout's page
	}
	bs := branchStart(c)
	n := pageCount(page)
	top := cellTop(page)
	if n == 0 {
		top = c.contentEnd() // CellTop 0 is the empty-page convention
	}
	sz := plainCellSize(c, s)
	if bs+plainDirEntry*(n+1) > top-sz {
		return false
	}
	i, exact := l.findIdx(c, page, s.Key, tc)
	if exact {
		return false
	}
	var raw uint16
	top, _, raw = plainPutCell(c, page, top, s)
	copy(page[bs+plainDirEntry*(i+1):bs+plainDirEntry*(n+1)], page[bs+plainDirEntry*i:bs+plainDirEntry*n])
	le.PutUint16(page[bs+plainDirEntry*i:], uint16(top))
	le.PutUint16(page[bs+plainDirEntry*i+2:], raw)
	le.PutUint16(page[2:], uint16(n+1))
	le.PutUint16(page[6:], uint16(bs+plainDirEntry*(n+1)))
	putCellTop(page, top)
	return true
}

// DeleteSep removes the separator equal to key, returning a marked
// cell's key extent; false when absent.
func (l BranchPlain) DeleteSep(c *Config, page []byte, key []byte, tc TailCompare) ([]ExtentRef, bool) {
	if pageType(page) != l.Type() {
		return nil, false
	}
	bs := branchStart(c)
	n := pageCount(page)
	i, exact := l.findIdx(c, page, key, tc)
	if !exact {
		return nil, false
	}
	off, kl, ovf := plainRecord(c, page, i)
	var freed []ExtentRef
	if ovf {
		freed = append(freed, freedFromKeyExt(c, getKeyExt(page[off+kl:])))
	}
	sz := plainCellSizeAt(c, page, i)
	top := cellTop(page)
	// Compact the cell region: cells below the hole slide up.
	copy(page[top+sz:off+sz], page[top:off])
	copy(page[bs+plainDirEntry*i:bs+plainDirEntry*(n-1)], page[bs+plainDirEntry*(i+1):bs+plainDirEntry*n])
	for j := 0; j < n-1; j++ {
		o := int(le.Uint16(page[bs+plainDirEntry*j:]))
		if o < off {
			le.PutUint16(page[bs+plainDirEntry*j:], uint16(o+sz))
		}
	}
	le.PutUint16(page[2:], uint16(n-1))
	le.PutUint16(page[6:], uint16(bs+plainDirEntry*(n-1)))
	if n-1 == 0 {
		putCellTop(page, 0) // empty-page convention; top+sz == contentEnd
	} else {
		putCellTop(page, top+sz)
	}
	return freed, true
}

// SepCount is the separator count (children = SepCount + 1).
func (BranchPlain) SepCount(c *Config, page []byte) int { return pageCount(page) }

// SepAt returns separator i without touching its neighbours: the key
// view borrows the page (kb unused here — plain cells store full
// resident bytes contiguously), overflow separators surface their
// resident bytes plus the reference, exactly DecodeAll's contract for
// the same index.
func (l BranchPlain) SepAt(c *Config, page []byte, i int, kb *[]byte) Sep {
	off, kl, ovf := plainRecord(c, page, i)
	s := Sep{Key: page[off : off+kl], Ptr: plainPtrAt(c, page, i)}
	if ovf {
		ke := getKeyExt(page[off+kl:])
		s.KeyExt = &ke
	}
	return s
}
