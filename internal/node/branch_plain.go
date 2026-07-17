package node

import "bytes"

// BranchPlain is the plain branch layout: a forward directory of
// (Offset u16, KeyLen u16) records in key order growing from the content
// start, and backward-packed cells of full separator bytes followed by an
// 8-byte child pointer. Full keys are the latency floor; the layout suits
// small hot trees where separator minimization already removed most
// compression opportunity.
type BranchPlain struct{}

func (BranchPlain) Type() byte { return PageBranchPlain }

const plainDirEntry = 4

// Build fills page from sorted separators and returns how many fit.
// Suffix bounds, when declared, reset to the empty interval — the tree
// tier sets them from child bounds.
func (l BranchPlain) Build(c *Config, page []byte, ps []Sep, p0 PageID) int {
	clear(page[:c.PageSize])
	if c.SuffixWidth > 0 {
		resetSuffixBounds(page)
	}
	ce := c.contentEnd()
	bs := branchStart(c)
	top := ce
	n := 0
	for _, s := range ps {
		cell := len(s.Key) + 8
		if bs+plainDirEntry*(n+1) > top-cell {
			break
		}
		top -= cell
		copy(page[top:], s.Key)
		le.PutUint64(page[top+len(s.Key):], uint64(s.Ptr))
		le.PutUint16(page[bs+plainDirEntry*n:], uint16(top))
		le.PutUint16(page[bs+plainDirEntry*n+2:], uint16(len(s.Key)))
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
// > key — and whether the separator at that comparison matched exactly.
func (l BranchPlain) findIdx(c *Config, page []byte, key []byte) (idx int, exact bool) {
	bs := branchStart(c)
	n := pageCount(page)
	lo, hi := 0, n-1
	idx = n
	for lo <= hi {
		m := int(uint(lo+hi) >> 1)
		off := int(le.Uint16(page[bs+plainDirEntry*m:]))
		kl := int(le.Uint16(page[bs+plainDirEntry*m+2:]))
		cc := bytes.Compare(page[off:off+kl], key)
		if cc == 0 {
			return m, true
		}
		if cc < 0 {
			lo = m + 1
		} else {
			idx = m
			hi = m - 1
		}
	}
	return lo, false
}

// Descend returns the child covering key.
func (l BranchPlain) Descend(c *Config, page []byte, key []byte) PageID {
	i, exact := l.findIdx(c, page, key)
	if !exact {
		i-- // last separator <= key
	}
	if i < 0 {
		return ptr0(c, page)
	}
	bs := branchStart(c)
	off := int(le.Uint16(page[bs+plainDirEntry*i:]))
	kl := int(le.Uint16(page[bs+plainDirEntry*i+2:]))
	return PageID(le.Uint64(page[off+kl:]))
}

// InsertSep splices s in; false when it does not fit. s.Key must be
// absent. The page must have been initialized by Build.
func (l BranchPlain) InsertSep(c *Config, page []byte, s Sep) bool {
	if pageType(page) != l.Type() {
		return false // never Built, or another layout's page
	}
	bs := branchStart(c)
	n := pageCount(page)
	top := cellTop(page)
	if n == 0 {
		top = c.contentEnd() // CellTop 0 is the empty-page convention
	}
	sz := len(s.Key) + 8
	if bs+plainDirEntry*(n+1) > top-sz {
		return false
	}
	i, exact := l.findIdx(c, page, s.Key)
	if exact {
		return false
	}
	top -= sz
	copy(page[top:], s.Key)
	le.PutUint64(page[top+len(s.Key):], uint64(s.Ptr))
	copy(page[bs+plainDirEntry*(i+1):bs+plainDirEntry*(n+1)], page[bs+plainDirEntry*i:bs+plainDirEntry*n])
	le.PutUint16(page[bs+plainDirEntry*i:], uint16(top))
	le.PutUint16(page[bs+plainDirEntry*i+2:], uint16(len(s.Key)))
	le.PutUint16(page[2:], uint16(n+1))
	le.PutUint16(page[6:], uint16(bs+plainDirEntry*(n+1)))
	putCellTop(page, top)
	return true
}

// DeleteSep removes the separator equal to key; false when absent.
func (l BranchPlain) DeleteSep(c *Config, page []byte, key []byte) bool {
	if pageType(page) != l.Type() {
		return false
	}
	bs := branchStart(c)
	n := pageCount(page)
	i, exact := l.findIdx(c, page, key)
	if !exact {
		return false
	}
	off := int(le.Uint16(page[bs+plainDirEntry*i:]))
	kl := int(le.Uint16(page[bs+plainDirEntry*i+2:]))
	sz := kl + 8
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
	return true
}
