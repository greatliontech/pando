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
// interleaved leaf, either rewriting head unit IDs in place (when
// remap != nil) or dispatching read-only references to keyExt/valExt;
// every offset visited holds a whole reference inside the content.
func ivlVisitExtRefs(c *Config, page []byte, keyExt func(KeyExtentRef), valExt func(ExtentRef), remap func(UnitID) (UnitID, bool)) (int, error) {
	nR, lim, ok := leafTable(c, page)
	if !ok {
		return 0, errIvlTable
	}
	cs, ce := c.contentStart(), c.contentEnd()
	cnt, de, extCnt := pageCount(page), pageDataEnd(page), ExtentCount(page)
	if (nR == 0) != (cnt == 0) || cnt < nR || de < cs || de > lim || extCnt > 2*cnt {
		return 0, errIvlShape
	}
	if extCnt == 0 {
		return 0, nil
	}
	content := page[:lim:lim]
	seen, rewritten := 0, 0
	for j := 0; j < nR; j++ {
		base := ce - restartSize*(j+1)
		off := int(le.Uint16(page[base:]))
		cnt := int(page[base+2])
		if cnt == 0 || !within(off, 7, cs, lim) {
			return 0, errIvlEntry
		}
		rh := content[off : off+7]
		flags := rh[0]
		kl := int(le.Uint16(rh[1:3]))
		vl := int(le.Uint32(rh[3:7]))
		if !validRestartFlags(flags) || (flags&entryKeyExt != 0 && cnt != 1) || (flags&entryValExt != 0 && vl != valExtSize) {
			return 0, errIvlEntry
		}
		pos := off + 7 + kl
		if pos > lim {
			return 0, errIvlEntry
		}
		if flags&entryKeyExt != 0 {
			it := c.inlineT()
			if kl != it || pos+keyExtSize > lim {
				return 0, errIvlEntry
			}
			ke := getKeyExt(content[pos:])
			if ke.Len <= uint32(it) {
				return 0, errIvlEntry
			}
			if remap != nil {
				rewritten += remapAt(content, pos, remap)
			} else {
				keyExt(ke)
			}
			seen++
			pos += keyExtSize
		}
		if flags&entryValExt != 0 {
			if pos+valExtSize > lim {
				return 0, errIvlEntry
			}
			if remap != nil {
				rewritten += remapAt(content, pos, remap)
			} else {
				valExt(getValExt(content[pos:]))
			}
			seen++
		}
		if pos+vl > lim {
			return 0, errIvlEntry
		}
		keyLen := kl
		rem := content[pos+vl:]
		for i := 1; i < cnt; i++ {
			if len(rem) < 9 {
				return 0, errIvlEntry
			}
			hdr := rem[:9]
			dflags := hdr[0]
			sh := int(le.Uint16(hdr[1:3]))
			u := int(le.Uint16(hdr[3:5]))
			dvl := int(le.Uint32(hdr[5:9]))
			vpos := 9 + u
			if !validDeltaFlags(dflags) || sh > keyLen || dvl < 0 || vpos > len(rem) || dvl > len(rem)-vpos {
				return 0, errIvlEntry
			}
			if dflags&entryValExt != 0 {
				if dvl != valExtSize {
					return 0, errIvlEntry
				}
				if remap != nil {
					rewritten += remapAt(rem, vpos, remap)
				} else {
					valExt(getValExt(rem[vpos:]))
				}
				seen++
			}
			keyLen = sh + u
			rem = rem[vpos+dvl:]
		}
	}
	if seen != extCnt {
		return 0, errIvlShape
	}
	return rewritten, nil
}

// RemapExtents rewrites every remapped key- and value-extent head id
// in place, returning the rewrite count.
func (l LeafInterleaved) RemapExtents(c *Config, page []byte, remap func(UnitID) (UnitID, bool)) (int, error) {
	if !owns(page, l.Type()) {
		return 0, nil
	}
	return ivlVisitExtRefs(c, page, nil, nil, remap)
}

// ExtentRefs enumerates every extent reference read-only — the
// maintenance reference scan.
func (l LeafInterleaved) ExtentRefs(c *Config, page []byte, keyExt func(KeyExtentRef), valExt func(ExtentRef)) error {
	if !owns(page, l.Type()) {
		return nil
	}
	_, err := ivlVisitExtRefs(c, page, keyExt, valExt, nil)
	return err
}

// segVisitExtRefs is ivlVisitExtRefs' segregated-leaf sibling.
func segVisitExtRefs(c *Config, page []byte, keyExt func(KeyExtentRef), valExt func(ExtentRef), remap func(UnitID) (UnitID, bool)) (int, error) {
	nR, p, lim, _, _, ok := segLeafTable(c, page)
	if !ok {
		return 0, errSegTable
	}
	cs := c.contentStart()
	cnt, de, vb, extCnt := pageCount(page), pageDataEnd(page), vbase(page), ExtentCount(page)
	if (nR == 0) != (cnt == 0) || cnt < nR || de < cs || de > lim || extCnt > 2*cnt ||
		(nR == 0 && vb != 0) || (nR > 0 && (vb < de || vb > lim)) {
		return 0, errSegShape
	}
	if extCnt == 0 {
		return 0, nil
	}
	content := page[:lim:lim]
	meta := page[lim : lim+restartSize*nR]
	seen, rewritten := 0, 0
	for j := 0; j < nR; j++ {
		m := meta[restartSize*j : restartSize*(j+1)]
		off := int(le.Uint16(m[0:2]))
		cnt := int(m[2])
		if cnt == 0 || !within(off, 5, cs, lim) {
			return 0, errSegEntry
		}
		groupEnd := lim
		if j+1 < nR {
			no := int(le.Uint16(meta[restartSize*(j+1):]))
			if !within(no, 5, cs, lim) {
				return 0, errSegEntry
			}
			groupEnd = int(le.Uint16(content[no+3:]))
			if groupEnd > lim {
				return 0, errSegEntry
			}
		}
		rh := content[off : off+5]
		flags := rh[0]
		kl := int(le.Uint16(rh[1:3]))
		voff := int(le.Uint16(rh[3:5]))
		next := off + 5 + kl
		if !validRestartFlags(flags) || (flags&entryKeyExt != 0 && cnt != 1) || next > lim {
			return 0, errSegEntry
		}
		rem := content[next:]
		bound := groupEnd
		if cnt > 1 {
			if len(rem) < 7 {
				return 0, errSegEntry
			}
			bound = int(le.Uint16(rem[5:7]))
		}
		if voff < cs || bound < voff || bound > lim {
			return 0, errSegEntry
		}
		pos := voff
		if flags&entryKeyExt != 0 {
			it := c.inlineT()
			if p > it-head4Size || p+kl != it || pos+keyExtSize > bound {
				return 0, errSegEntry
			}
			ke := getKeyExt(content[pos:])
			if ke.Len <= uint32(it) {
				return 0, errSegEntry
			}
			if remap != nil {
				rewritten += remapAt(content, pos, remap)
			} else {
				keyExt(ke)
			}
			seen++
			pos += keyExtSize
		}
		if flags&entryValExt != 0 {
			if pos+valExtSize != bound {
				return 0, errSegEntry
			}
			if remap != nil {
				rewritten += remapAt(content, pos, remap)
			} else {
				valExt(getValExt(content[pos:]))
			}
			seen++
		}
		sufLen := kl
		for i := 1; i < cnt; i++ {
			hdr := rem[:7]
			dflags := hdr[0]
			sh := int(le.Uint16(hdr[1:3]))
			u := int(le.Uint16(hdr[3:5]))
			vo := bound
			end := 7 + u
			if !validDeltaFlags(dflags) || sh > sufLen || end > len(rem) {
				return 0, errSegEntry
			}
			sufLen = sh + u
			rem = rem[end:]
			if i < cnt-1 {
				if len(rem) < 7 {
					return 0, errSegEntry
				}
				bound = int(le.Uint16(rem[5:7]))
				if bound < vo || bound > lim {
					return 0, errSegEntry
				}
			} else {
				bound = groupEnd
				if bound < vo {
					return 0, errSegEntry
				}
			}
			if dflags&entryValExt != 0 {
				if bound-vo != valExtSize {
					return 0, errSegEntry
				}
				if remap != nil {
					rewritten += remapAt(content, vo, remap)
				} else {
					valExt(getValExt(content[vo:]))
				}
				seen++
			}
		}
	}
	if seen != extCnt {
		return 0, errSegShape
	}
	return rewritten, nil
}

// RemapExtents rewrites every remapped extent head id in place.
func (l LeafSegregated) RemapExtents(c *Config, page []byte, remap func(UnitID) (UnitID, bool)) (int, error) {
	if !owns(page, l.Type()) {
		return 0, nil
	}
	return segVisitExtRefs(c, page, nil, nil, remap)
}

// ExtentRefs enumerates every extent reference read-only.
func (l LeafSegregated) ExtentRefs(c *Config, page []byte, keyExt func(KeyExtentRef), valExt func(ExtentRef)) error {
	if !owns(page, l.Type()) {
		return nil
	}
	_, err := segVisitExtRefs(c, page, keyExt, valExt, nil)
	return err
}

// segbVisitSepRefs is the shared segregated-family separator walk:
// overflow separators keep their key-extent ref at the span's tail.
func segbVisitSepRefs(c *Config, page []byte, headStride int, f func(off int)) error {
	n, p, dirBase, hb, heapEnd, _, _, ok := segbDirAt(c, page, headStride)
	if !ok {
		return errSegbLayout
	}
	it := c.inlineT()
	maxOvfP := it - headStride
	for i := 0; i < n; i++ {
		pair := le.Uint32(page[dirBase+2*i:])
		off := int(pair) & 0x7fff
		end := int(pair>>16) & 0x7fff
		if off > end || end > heapEnd {
			return errSegbSpan
		}
		if pair&ovfMark != 0 {
			if end-off < keyExtSize {
				return errSegbSpan
			}
			sufEnd := end - keyExtSize
			if p > maxOvfP || p+(sufEnd-off) != it || getKeyExt(page[hb+sufEnd:]).Len <= uint32(it) {
				return errSegbSpan
			}
			f(hb + sufEnd)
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
	_, p, _, _, _, ptrBase, ce, ok := segbDirAt(c, page, headStride)
	if !ok {
		return errSegbLayout
	}
	f(ptr0(c, page))
	ptrs := page[ptrBase : ce-p]
	for i := 0; i < len(ptrs); i += 8 {
		f(UnitID(le.Uint64(ptrs[i:])))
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
	bs := branchStart(c)
	it := c.inlineT()
	for i := 0; i < n; i++ {
		rec := le.Uint32(page[bs+plainDirEntry*i:])
		off := int(uint16(rec))
		raw := int(rec >> 16)
		if raw&ovfMark == 0 {
			if off < dirEnd || off+raw+8 > ce {
				return errPlainCell
			}
			continue
		}
		kl := raw &^ ovfMark
		if kl != it || off < dirEnd || off+kl+keyExtSize+8 > ce || getKeyExt(page[off+kl:]).Len <= uint32(it) {
			return errPlainCell
		}
		f(off + kl)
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
