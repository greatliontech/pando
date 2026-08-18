package node

// In-place extent-reference remapping: the maintenance tier's
// relocation rewrites extent head ids on WRITABLE pages without
// touching page geometry — entry bytes, separators, buffers, and
// bounds stay identical, only the 8-byte Page field of each remapped
// reference changes. The walks mirror the decode bodies exactly; the
// remap-vs-decode property tests pin them together.

// remapAt rewrites the Page field (the leading u64 of both ref
// encodings) at off when remap moves it, returning 1 for a rewrite.
func remapAt(page []byte, off int, remap func(PageID) (PageID, bool)) int {
	old := PageID(le.Uint64(page[off:]))
	if nid, ok := remap(old); ok && nid != old {
		le.PutUint64(page[off:], uint64(nid))
		return 1
	}
	return 0
}

// RemapExtents rewrites every remapped key- and value-extent head id
// in place, returning the rewrite count.
func (l LeafInterleaved) RemapExtents(c *Config, page []byte, remap func(PageID) (PageID, bool)) int {
	if pageType(page) != l.Type() {
		return 0
	}
	ce := c.contentEnd()
	n := 0
	for j := 0; j < pageRestarts(page); j++ {
		base := ce - restartSize*(j+1)
		off := int(le.Uint16(page[base:]))
		cnt := int(page[base+2])
		flags := page[off]
		kl := int(le.Uint16(page[off+1:]))
		vl := int(le.Uint32(page[off+3:]))
		pos := off + 7 + kl
		if flags&entryKeyExt != 0 {
			n += remapAt(page, pos, remap)
			pos += keyExtSize
		}
		if flags&entryValExt != 0 {
			n += remapAt(page, pos, remap)
		}
		next := pos + vl
		for i := 1; i < cnt; i++ {
			dflags := page[next]
			u := int(le.Uint16(page[next+3:]))
			dvl := int(le.Uint32(page[next+5:]))
			pos = next + 9 + u
			if dflags&entryValExt != 0 {
				n += remapAt(page, pos, remap)
			}
			next = pos + dvl
		}
	}
	return n
}

// RemapExtents rewrites every remapped extent head id in place.
func (l LeafSegregated) RemapExtents(c *Config, page []byte, remap func(PageID) (PageID, bool)) int {
	if pageType(page) != l.Type() {
		return 0
	}
	ce := c.contentEnd()
	nR := pageRestarts(page)
	n := 0
	for j := 0; j < nR; j++ {
		base := ce - restartSize*(j+1)
		off := int(le.Uint16(page[base:]))
		cnt := int(page[base+2])
		flags := page[off]
		kl := int(le.Uint16(page[off+1:]))
		voff := int(le.Uint16(page[off+3:]))
		next := off + 5 + kl
		pos := voff
		if flags&entryKeyExt != 0 {
			n += remapAt(page, pos, remap)
			pos += keyExtSize
		}
		if flags&entryValExt != 0 {
			n += remapAt(page, pos, remap)
		}
		for i := 1; i < cnt; i++ {
			dflags := page[next]
			u := int(le.Uint16(page[next+3:]))
			vo := int(le.Uint16(page[next+5:]))
			next = next + 7 + u
			if dflags&entryValExt != 0 {
				n += remapAt(page, vo, remap)
			}
		}
	}
	return n
}

// segbRemapSepExtents is the shared segregated-family walk: overflow
// separators keep their key-extent ref at the span's tail.
func segbRemapSepExtents(c *Config, page []byte, remap func(PageID) (PageID, bool)) int {
	cnt := pageCount(page)
	hb := segbHeapBase(c, cnt)
	n := 0
	for i := 0; i < cnt; i++ {
		_, ovf := segbSlot(c, page, i)
		if !ovf {
			continue
		}
		end, _ := segbSlot(c, page, i+1)
		n += remapAt(page, hb+end-keyExtSize, remap)
	}
	return n
}

// RemapSepExtents rewrites every remapped separator key-extent head
// id in place.
func (l BranchSegregated) RemapSepExtents(c *Config, page []byte, remap func(PageID) (PageID, bool)) int {
	if pageType(page) != l.Type() {
		return 0
	}
	return segbRemapSepExtents(c, page, remap)
}

// RemapSepExtents rewrites every remapped separator key-extent head
// id in place; buffer state (messages, fence, sidecar link) is
// untouched — the walk never enters the gap.
func (l BranchBuffered) RemapSepExtents(c *Config, page []byte, remap func(PageID) (PageID, bool)) int {
	if pageType(page) != l.Type() {
		return 0
	}
	return segbRemapSepExtents(c, page, remap)
}

// RemapSepExtents rewrites every remapped separator key-extent head
// id in place.
func (l BranchPlain) RemapSepExtents(c *Config, page []byte, remap func(PageID) (PageID, bool)) int {
	if pageType(page) != l.Type() {
		return 0
	}
	n := 0
	for i := 0; i < pageCount(page); i++ {
		off, kl, ovf := plainRecord(c, page, i)
		if ovf {
			n += remapAt(page, off+kl, remap)
		}
	}
	return n
}
