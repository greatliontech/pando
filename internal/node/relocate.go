package node

// Extent-reference walks: ONE header-only traversal per layout
// enumerates every extent-reference offset without reconstructing
// keys or copying values, and serves two consumers — the in-place
// remapper (relocation rewrites the 8-byte Page field of each moved
// reference; geometry untouched) and the read-only enumerator
// (ExtentRefs/SepExtentRefs, the maintenance tier's reference scan;
// full DecodeAll here measured ~30% of steady-state CPU). The walks
// mirror the decode bodies exactly; the remap-vs-decode and
// refs-vs-decode property tests pin all three together.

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

// ivlVisitExtRefs walks every extent-reference offset of an
// interleaved leaf: f receives the byte offset and whether the ref
// is a key extent (keyExtSize record) or a value extent
// (valExtSize).
func ivlVisitExtRefs(c *Config, page []byte, f func(off int, key bool)) {
	ce := c.contentEnd()
	for j := 0; j < pageRestarts(page); j++ {
		base := ce - restartSize*(j+1)
		off := int(le.Uint16(page[base:]))
		cnt := int(page[base+2])
		flags := page[off]
		kl := int(le.Uint16(page[off+1:]))
		vl := int(le.Uint32(page[off+3:]))
		pos := off + 7 + kl
		if flags&entryKeyExt != 0 {
			f(pos, true)
			pos += keyExtSize
		}
		if flags&entryValExt != 0 {
			f(pos, false)
		}
		next := pos + vl
		for i := 1; i < cnt; i++ {
			dflags := page[next]
			u := int(le.Uint16(page[next+3:]))
			dvl := int(le.Uint32(page[next+5:]))
			pos = next + 9 + u
			if dflags&entryValExt != 0 {
				f(pos, false)
			}
			next = pos + dvl
		}
	}
}

// RemapExtents rewrites every remapped key- and value-extent head id
// in place, returning the rewrite count.
func (l LeafInterleaved) RemapExtents(c *Config, page []byte, remap func(PageID) (PageID, bool)) int {
	if pageType(page) != l.Type() {
		return 0
	}
	n := 0
	ivlVisitExtRefs(c, page, func(off int, _ bool) { n += remapAt(page, off, remap) })
	return n
}

// ExtentRefs enumerates every extent reference read-only — the
// maintenance reference scan.
func (l LeafInterleaved) ExtentRefs(c *Config, page []byte, keyExt func(KeyExtentRef), valExt func(ExtentRef)) {
	if pageType(page) != l.Type() {
		return
	}
	ivlVisitExtRefs(c, page, func(off int, key bool) {
		if key {
			keyExt(getKeyExt(page[off:]))
		} else {
			valExt(getValExt(page[off:]))
		}
	})
}

// segVisitExtRefs is ivlVisitExtRefs' segregated-leaf sibling.
func segVisitExtRefs(c *Config, page []byte, f func(off int, key bool)) {
	ce := c.contentEnd()
	nR := pageRestarts(page)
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
			f(pos, true)
			pos += keyExtSize
		}
		if flags&entryValExt != 0 {
			f(pos, false)
		}
		for i := 1; i < cnt; i++ {
			dflags := page[next]
			u := int(le.Uint16(page[next+3:]))
			vo := int(le.Uint16(page[next+5:]))
			next = next + 7 + u
			if dflags&entryValExt != 0 {
				f(vo, false)
			}
		}
	}
}

// RemapExtents rewrites every remapped extent head id in place.
func (l LeafSegregated) RemapExtents(c *Config, page []byte, remap func(PageID) (PageID, bool)) int {
	if pageType(page) != l.Type() {
		return 0
	}
	n := 0
	segVisitExtRefs(c, page, func(off int, _ bool) { n += remapAt(page, off, remap) })
	return n
}

// ExtentRefs enumerates every extent reference read-only.
func (l LeafSegregated) ExtentRefs(c *Config, page []byte, keyExt func(KeyExtentRef), valExt func(ExtentRef)) {
	if pageType(page) != l.Type() {
		return
	}
	segVisitExtRefs(c, page, func(off int, key bool) {
		if key {
			keyExt(getKeyExt(page[off:]))
		} else {
			valExt(getValExt(page[off:]))
		}
	})
}

// segbVisitSepRefs is the shared segregated-family separator walk:
// overflow separators keep their key-extent ref at the span's tail.
func segbVisitSepRefs(c *Config, page []byte, f func(off int)) {
	cnt := pageCount(page)
	hb := segbHeapBase(c, cnt)
	for i := 0; i < cnt; i++ {
		_, ovf := segbSlot(c, page, i)
		if !ovf {
			continue
		}
		end, _ := segbSlot(c, page, i+1)
		f(hb + end - keyExtSize)
	}
}

// segbRemapSepExtents rewrites remapped separator key-extent head
// ids over the shared walk.
func segbRemapSepExtents(c *Config, page []byte, remap func(PageID) (PageID, bool)) int {
	n := 0
	segbVisitSepRefs(c, page, func(off int) { n += remapAt(page, off, remap) })
	return n
}

func segbSepExtentRefs(c *Config, page []byte, keyExt func(KeyExtentRef)) {
	segbVisitSepRefs(c, page, func(off int) { keyExt(getKeyExt(page[off:])) })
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

// SepExtentRefs enumerates separator key-extent references read-only.
func (l BranchSegregated) SepExtentRefs(c *Config, page []byte, keyExt func(KeyExtentRef)) {
	if pageType(page) != l.Type() {
		return
	}
	segbSepExtentRefs(c, page, keyExt)
}

// SepExtentRefs enumerates separator key-extent references read-only;
// buffer state is untouched — the walk never enters the gap.
func (l BranchBuffered) SepExtentRefs(c *Config, page []byte, keyExt func(KeyExtentRef)) {
	if pageType(page) != l.Type() {
		return
	}
	segbSepExtentRefs(c, page, keyExt)
}

// plainVisitSepRefs walks the plain branch's separator ref offsets.
func plainVisitSepRefs(c *Config, page []byte, f func(off int)) {
	for i := 0; i < pageCount(page); i++ {
		off, kl, ovf := plainRecord(c, page, i)
		if ovf {
			f(off + kl)
		}
	}
}

// SepExtentRefs enumerates separator key-extent references read-only.
func (l BranchPlain) SepExtentRefs(c *Config, page []byte, keyExt func(KeyExtentRef)) {
	if pageType(page) != l.Type() {
		return
	}
	plainVisitSepRefs(c, page, func(off int) { keyExt(getKeyExt(page[off:])) })
}

// RemapSepExtents rewrites every remapped separator key-extent head
// id in place.
func (l BranchPlain) RemapSepExtents(c *Config, page []byte, remap func(PageID) (PageID, bool)) int {
	if pageType(page) != l.Type() {
		return 0
	}
	n := 0
	plainVisitSepRefs(c, page, func(off int) { n += remapAt(page, off, remap) })
	return n
}
