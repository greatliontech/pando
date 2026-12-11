package node

// Header-only typed scans: ONE traversal per layout enumerates every
// extent-reference offset — and, for branches, every child pointer —
// without reconstructing keys or copying values. Three consumers:
// the in-place remapper (relocation rewrites the 8-byte Page field
// of each moved reference; geometry untouched), the read-only
// reference enumerator (ExtentRefs/SepExtentRefs, the maintenance
// reference scan; full DecodeAll here measured ~30% of steady-state
// CPU), and the child enumerator (Children — the structural walks'
// descent, which paid full separator decode purely for the
// pointers). The walks mirror the decode bodies exactly; the
// remap-vs-decode, refs-vs-decode, and children-vs-decode property
// tests pin them together.

// remapAt rewrites the Page field (the leading u64 of both ref
// encodings) at off when remap moves it, returning 1 for a rewrite.
func remapAt(page []byte, off int, remap func(UnitID) (UnitID, bool)) int {
	old := UnitID(le.Uint64(page[off:]))
	if nid, ok := remap(old); ok && nid != old {
		le.PutUint64(page[off:], uint64(nid))
		return 1
	}
	return 0
}

// ivlVisitExtRefs walks every extent-reference offset of an
// interleaved leaf: f receives the byte offset and whether the ref
// is a key extent (keyExtSize record) or a value extent
// (valExtSize); every offset handed to f holds a whole reference
// inside the content.
func ivlVisitExtRefs(c *Config, page []byte, f func(off int, key bool)) error {
	nR, lim, ok := leafTable(c, page)
	if !ok {
		return errIvlTable
	}
	cs, ce := c.contentStart(), c.contentEnd()
	cnt, de, extCnt := pageCount(page), pageDataEnd(page), ExtentCount(page)
	if (nR == 0) != (cnt == 0) || cnt < nR || de < cs || de > lim || extCnt > 2*cnt {
		return errIvlShape
	}
	if extCnt == 0 {
		return nil
	}
	seen := 0
	for j := 0; j < nR; j++ {
		base := ce - restartSize*(j+1)
		off := int(le.Uint16(page[base:]))
		cnt := int(page[base+2])
		if !within(off, 7, cs, lim) {
			return errIvlEntry
		}
		flags := page[off]
		kl := int(le.Uint16(page[off+1:]))
		vl := int(le.Uint32(page[off+3:]))
		pos := off + 7 + kl
		if pos > lim {
			return errIvlEntry
		}
		if flags&entryKeyExt != 0 {
			if pos+keyExtSize > lim {
				return errIvlEntry
			}
			f(pos, true)
			seen++
			pos += keyExtSize
		}
		if flags&entryValExt != 0 {
			if pos+valExtSize > lim {
				return errIvlEntry
			}
			f(pos, false)
			seen++
		}
		if pos+vl > lim {
			return errIvlEntry
		}
		next := pos + vl
		for i := 1; i < cnt; i++ {
			if !within(next, 9, cs, lim) {
				return errIvlEntry
			}
			dflags := page[next]
			u := int(le.Uint16(page[next+3:]))
			dvl := int(le.Uint32(page[next+5:]))
			pos = next + 9 + u
			if pos+dvl > lim {
				return errIvlEntry
			}
			if dflags&entryValExt != 0 {
				if pos+valExtSize > lim {
					return errIvlEntry
				}
				f(pos, false)
				seen++
			}
			next = pos + dvl
		}
	}
	if seen != extCnt {
		return errIvlShape
	}
	return nil
}

// RemapExtents rewrites every remapped key- and value-extent head id
// in place, returning the rewrite count.
func (l LeafInterleaved) RemapExtents(c *Config, page []byte, remap func(UnitID) (UnitID, bool)) (int, error) {
	if !owns(page, l.Type()) {
		return 0, nil
	}
	n := 0
	err := ivlVisitExtRefs(c, page, func(off int, _ bool) { n += remapAt(page, off, remap) })
	return n, err
}

// ExtentRefs enumerates every extent reference read-only — the
// maintenance reference scan.
func (l LeafInterleaved) ExtentRefs(c *Config, page []byte, keyExt func(KeyExtentRef), valExt func(ExtentRef)) error {
	if !owns(page, l.Type()) {
		return nil
	}
	return ivlVisitExtRefs(c, page, func(off int, key bool) {
		if key {
			keyExt(getKeyExt(page[off:]))
		} else {
			valExt(getValExt(page[off:]))
		}
	})
}

// segVisitExtRefs is ivlVisitExtRefs' segregated-leaf sibling.
func segVisitExtRefs(c *Config, page []byte, f func(off int, key bool)) error {
	nR, _, lim, _, _, ok := segLeafTable(c, page)
	if !ok {
		return errSegTable
	}
	cs := c.contentStart()
	cnt, de, vb, extCnt := pageCount(page), pageDataEnd(page), vbase(page), ExtentCount(page)
	if (nR == 0) != (cnt == 0) || cnt < nR || de < cs || de > lim || extCnt > 2*cnt ||
		(nR == 0 && vb != 0) || (nR > 0 && (vb < de || vb > lim)) {
		return errSegShape
	}
	if extCnt == 0 {
		return nil
	}
	seen := 0
	for j := 0; j < nR; j++ {
		base := lim + restartSize*j
		off := int(le.Uint16(page[base:]))
		cnt := int(page[base+2])
		if !within(off, 5, cs, lim) {
			return errSegEntry
		}
		flags := page[off]
		kl := int(le.Uint16(page[off+1:]))
		voff := int(le.Uint16(page[off+3:]))
		next := off + 5 + kl
		if next > lim {
			return errSegEntry
		}
		pos := voff
		if flags&entryKeyExt != 0 {
			if !within(pos, keyExtSize, cs, lim) {
				return errSegEntry
			}
			f(pos, true)
			seen++
			pos += keyExtSize
		}
		if flags&entryValExt != 0 {
			if !within(pos, valExtSize, cs, lim) {
				return errSegEntry
			}
			f(pos, false)
			seen++
		}
		for i := 1; i < cnt; i++ {
			if !within(next, 7, cs, lim) {
				return errSegEntry
			}
			dflags := page[next]
			u := int(le.Uint16(page[next+3:]))
			vo := int(le.Uint16(page[next+5:]))
			next = next + 7 + u
			if dflags&entryValExt != 0 {
				if !within(vo, valExtSize, cs, lim) {
					return errSegEntry
				}
				f(vo, false)
				seen++
			}
		}
	}
	if seen != extCnt {
		return errSegShape
	}
	return nil
}

// RemapExtents rewrites every remapped extent head id in place.
func (l LeafSegregated) RemapExtents(c *Config, page []byte, remap func(UnitID) (UnitID, bool)) (int, error) {
	if !owns(page, l.Type()) {
		return 0, nil
	}
	n := 0
	err := segVisitExtRefs(c, page, func(off int, _ bool) { n += remapAt(page, off, remap) })
	return n, err
}

// ExtentRefs enumerates every extent reference read-only.
func (l LeafSegregated) ExtentRefs(c *Config, page []byte, keyExt func(KeyExtentRef), valExt func(ExtentRef)) error {
	if !owns(page, l.Type()) {
		return nil
	}
	return segVisitExtRefs(c, page, func(off int, key bool) {
		if key {
			keyExt(getKeyExt(page[off:]))
		} else {
			valExt(getValExt(page[off:]))
		}
	})
}

// segbVisitSepRefs is the shared segregated-family separator walk:
// overflow separators keep their key-extent ref at the span's tail.
func segbVisitSepRefs(c *Config, page []byte, headStride int, f func(off int)) error {
	n, _, dirBase, hb, heapEnd, _, _, ok := segbDirAt(c, page, headStride)
	if !ok {
		return errSegbLayout
	}
	for i := 0; i < n; i++ {
		_, end, ovf, ok := segbSpanAt(page, dirBase, i, heapEnd)
		if !ok {
			return errSegbSpan
		}
		if ovf {
			f(hb + end - keyExtSize)
		}
	}
	return nil
}

// segbRemapSepExtents rewrites remapped separator key-extent head
// ids over the shared walk.
func segbRemapSepExtents(c *Config, page []byte, want byte, headStride int, remap func(UnitID) (UnitID, bool)) (int, error) {
	if !owns(page, want) {
		return 0, nil
	}
	n := 0
	err := segbVisitSepRefs(c, page, headStride, func(off int) { n += remapAt(page, off, remap) })
	return n, err
}
func segbSepExtentRefs(c *Config, page []byte, want byte, headStride int, keyExt func(KeyExtentRef)) error {
	if !owns(page, want) {
		return nil
	}
	return segbVisitSepRefs(c, page, headStride, func(off int) { keyExt(getKeyExt(page[off:])) })
}

// RemapSepExtents rewrites every remapped separator key-extent head
// id in place.
func (l BranchSegregated) RemapSepExtents(c *Config, page []byte, remap func(UnitID) (UnitID, bool)) (int, error) {
	return segbRemapSepExtents(c, page, l.Type(), head4Size, remap)
}

// RemapSepExtents rewrites every remapped separator key-extent head
// id in place; buffer state (messages, fence, sidecar link) is
// untouched — the walk never enters the gap.
func (l BranchBuffered) RemapSepExtents(c *Config, page []byte, remap func(UnitID) (UnitID, bool)) (int, error) {
	return segbRemapSepExtents(c, page, l.Type(), 0, remap)
}

// SepExtentRefs enumerates separator key-extent references read-only.
func (l BranchSegregated) SepExtentRefs(c *Config, page []byte, keyExt func(KeyExtentRef)) error {
	return segbSepExtentRefs(c, page, l.Type(), head4Size, keyExt)
}

// SepExtentRefs enumerates separator key-extent references read-only;
// buffer state is untouched — the walk never enters the gap.
func (l BranchBuffered) SepExtentRefs(c *Config, page []byte, keyExt func(KeyExtentRef)) error {
	return segbSepExtentRefs(c, page, l.Type(), 0, keyExt)
}

// segbChildren is the shared segregated-family child walk: Ptr0
// first, then the pointer array below the prefix in separator order.
// want is the caller layout's type byte — the foreign-page guard is per layout.
func segbChildren(c *Config, page []byte, want byte, headStride int, f func(UnitID)) error {
	if !owns(page, want) {
		return nil
	}
	n, p, _, _, _, _, ce, ok := segbDirAt(c, page, headStride)
	if !ok {
		return errSegbLayout
	}
	f(ptr0(c, page))
	for i := 0; i < n; i++ {
		f(UnitID(le.Uint64(page[ce-p-8*(n-i):])))
	}
	return nil
}

// Children walks the child pointers header-only, Ptr0 first then each
// separator's pointer in order.
func (l BranchSegregated) Children(c *Config, page []byte, f func(UnitID)) error {
	return segbChildren(c, page, l.Type(), head4Size, f)
}

// Children walks the child pointers header-only; buffer state is
// untouched — the walk never enters the gap.
func (l BranchBuffered) Children(c *Config, page []byte, f func(UnitID)) error {
	return segbChildren(c, page, l.Type(), 0, f)
}

// plainVisitSepRefs walks the plain branch's separator ref offsets.
func plainVisitSepRefs(c *Config, page []byte, f func(off int)) error {
	n, dirEnd, ce, ok := plainDir(c, page)
	if !ok {
		return errPlainDir
	}
	for i := 0; i < n; i++ {
		off, kl, ovf, ok := plainCell(c, page, i, dirEnd, ce)
		if !ok {
			return errPlainCell
		}
		if ovf {
			f(off + kl)
		}
	}
	return nil
}

// Children walks the child pointers header-only, Ptr0 first then each
// separator's pointer in order (REQ-format-plain-branch: the pointer
// trails each cell's separator bytes).
func (l BranchPlain) Children(c *Config, page []byte, f func(UnitID)) error {
	if !owns(page, l.Type()) {
		return nil
	}
	n, dirEnd, ce, ok := plainDir(c, page)
	if !ok {
		return errPlainDir
	}
	f(ptr0(c, page))
	for i := 0; i < n; i++ {
		ptr, ok := plainPtrAt(c, page, i, dirEnd, ce)
		if !ok {
			return errPlainCell
		}
		f(ptr)
	}
	return nil
}

// SepExtentRefs enumerates separator key-extent references read-only.
func (l BranchPlain) SepExtentRefs(c *Config, page []byte, keyExt func(KeyExtentRef)) error {
	if !owns(page, l.Type()) {
		return nil
	}
	return plainVisitSepRefs(c, page, func(off int) { keyExt(getKeyExt(page[off:])) })
}

// RemapSepExtents rewrites every remapped separator key-extent head
// id in place.
func (l BranchPlain) RemapSepExtents(c *Config, page []byte, remap func(UnitID) (UnitID, bool)) (int, error) {
	if !owns(page, l.Type()) {
		return 0, nil
	}
	n := 0
	err := plainVisitSepRefs(c, page, func(off int) { n += remapAt(page, off, remap) })
	return n, err
}
