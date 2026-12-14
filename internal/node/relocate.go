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
	content := page[:de:de]
	seen, rewritten := 0, 0
	expectOff, total := cs, 0
	for j := 0; j < nR; j++ {
		base := ce - restartSize*(j+1)
		off := int(le.Uint16(page[base:]))
		gcnt := int(page[base+2])
		if off != expectOff || gcnt == 0 || page[base+3] != 0 || off+7 > de {
			return 0, errIvlEntry
		}
		rh := content[off : off+7]
		flags := rh[0]
		kl := int(le.Uint16(rh[1:3]))
		vl := int(le.Uint32(rh[3:7]))
		if !validRestartFlags(flags) || vl < 0 || (flags&entryKeyExt != 0 && gcnt != 1) || (flags&entryValExt != 0 && vl != valExtSize) {
			return 0, errIvlEntry
		}
		pos := off + 7 + kl
		if pos > de {
			return 0, errIvlEntry
		}
		if flags&entryKeyExt != 0 {
			it := c.inlineT()
			if kl != it || pos+keyExtSize > de || vl > de-(pos+keyExtSize) {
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
			if pos+valExtSize > de {
				return 0, errIvlEntry
			}
			if remap != nil {
				rewritten += remapAt(content, pos, remap)
			} else {
				valExt(getValExt(content[pos:]))
			}
			seen++
		}
		if pos+vl > de {
			return 0, errIvlEntry
		}
		keyLen := kl
		pos += vl
		for i := 1; i < gcnt; i++ {
			if pos+9 > de {
				return 0, errIvlEntry
			}
			hdr := content[pos : pos+9]
			dflags := hdr[0]
			sh := int(le.Uint16(hdr[1:3]))
			u := int(le.Uint16(hdr[3:5]))
			dvl := int(le.Uint32(hdr[5:9]))
			if !validDeltaFlags(dflags) || sh > keyLen || dvl < 0 || u > de-pos-9 {
				return 0, errIvlEntry
			}
			vpos := pos + 9 + u
			if dvl > de-vpos {
				return 0, errIvlEntry
			}
			if dflags&entryValExt != 0 {
				if dvl != valExtSize {
					return 0, errIvlEntry
				}
				if remap != nil {
					rewritten += remapAt(content, vpos, remap)
				} else {
					valExt(getValExt(content[vpos:]))
				}
				seen++
			}
			keyLen = sh + u
			pos = vpos + dvl
		}
		expectOff = pos
		total += gcnt
	}
	if expectOff != de || total != cnt || seen != extCnt {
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
	expectOff, expectVOff, total := cs, vb, 0
	off := int(le.Uint16(meta[0:2]))
	gcnt := int(meta[2])
	if off != expectOff || gcnt == 0 || meta[3] != 0 || off+5 > de {
		return 0, errSegEntry
	}
	for j := 0; j < nR; j++ {
		if off != expectOff || gcnt == 0 {
			return 0, errSegEntry
		}
		groupEnd := lim
		var nextOff, nextCnt int
		if j+1 < nR {
			nm := meta[restartSize*(j+1) : restartSize*(j+2)]
			nextOff = int(le.Uint16(nm[0:2]))
			nextCnt = int(nm[2])
			if nextCnt == 0 || nm[3] != 0 || !within(nextOff, 5, cs, de) {
				return 0, errSegEntry
			}
			groupEnd = int(le.Uint16(content[nextOff+3:]))
			if groupEnd > lim {
				return 0, errSegEntry
			}
		}
		rh := content[off : off+5]
		flags := rh[0]
		kl := int(le.Uint16(rh[1:3]))
		voff := int(le.Uint16(rh[3:5]))
		rpos := off + 5 + kl
		if !validRestartFlags(flags) || (flags&entryKeyExt != 0 && gcnt != 1) || rpos > de {
			return 0, errSegEntry
		}
		bound := groupEnd
		if gcnt > 1 {
			if rpos+7 > de {
				return 0, errSegEntry
			}
			bound = int(le.Uint16(content[rpos+5 : rpos+7]))
		}
		if voff != expectVOff || bound < voff || bound > lim {
			return 0, errSegEntry
		}
		pos := voff
		if flags&entryKeyExt != 0 {
			it := c.inlineT()
			if p > it-head4Size || p+kl != it || pos+keyExtSize > bound || (flags&entryValExt != 0 && pos+keyExtSize+valExtSize != bound) {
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
		for i := 1; i < gcnt; i++ {
			hdr := content[rpos : rpos+7]
			dflags := hdr[0]
			sh := int(le.Uint16(hdr[1:3]))
			u := int(le.Uint16(hdr[3:5]))
			vo := bound
			rpos += 7 + u
			if !validDeltaFlags(dflags) || sh > sufLen || rpos > de {
				return 0, errSegEntry
			}
			sufLen = sh + u
			if i < gcnt-1 {
				if rpos+7 > de {
					return 0, errSegEntry
				}
				bound = int(le.Uint16(content[rpos+5 : rpos+7]))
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
		expectOff = rpos
		expectVOff = groupEnd
		total += gcnt
		off, gcnt = nextOff, nextCnt
	}
	if expectOff != de || total != cnt || seen != extCnt {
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
func segbVisitSepRefs(c *Config, page []byte, headStride int, f func(off int, ke KeyExtentRef)) error {
	n, p, dirBase, hb, heapEnd, _, _, ok := segbDirAt(c, page, headStride)
	if !ok {
		return errSegbLayout
	}
	if n == 0 {
		return nil
	}
	dir := page[dirBase : dirBase+2*(n+1)]
	prev := int(le.Uint16(dir[0:2]))
	for i := 0; i < n; i++ {
		next := int(le.Uint16(dir[2*(i+1):]))
		off := prev & 0x7fff
		end := next & 0x7fff
		if off > end || end > heapEnd {
			return errSegbSpan
		}
		if prev&ovfMark != 0 {
			suf, ke, ok := segbOpenOvfSpan(c, page[hb+off:hb+end], p, headStride)
			if !ok {
				return errSegbSpan
			}
			f(hb+off+len(suf), ke)
		}
		prev = next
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
	err := segbVisitSepRefs(c, page, headStride, func(off int, _ KeyExtentRef) { n += remapAt(page, off, remap) })
	return n, err
}
func segbSepExtentRefs(c *Config, page []byte, want byte, headStride int, keyExt func(KeyExtentRef)) error {
	if !owns(page, want) {
		return nil
	}
	return segbVisitSepRefs(c, page, headStride, func(_ int, ke KeyExtentRef) { keyExt(ke) })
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

func segbAppendChildren(c *Config, page []byte, want byte, headStride int, dst []UnitID) ([]UnitID, bool, error) {
	if !owns(page, want) {
		return dst, false, nil
	}
	n, p, dirBase, _, _, ptrBase, ce, ok := segbDirAt(c, page, headStride)
	if !ok {
		return dst, true, errSegbLayout
	}
	base := len(dst)
	total := 1 + n
	if cap(dst)-base < total {
		grown := make([]UnitID, base+total)
		copy(grown, dst)
		dst = grown
	} else {
		dst = dst[:base+total]
	}
	out := dst[base : base+total]
	out[0] = ptr0(c, page)
	ptrs := page[ptrBase : ce-p]
	for i := 0; i < n; i++ {
		out[i+1] = UnitID(le.Uint64(ptrs[8*i:]))
	}
	return dst, segbHasMarked(page, dirBase, n), nil
}

// AppendChildren appends Ptr0 followed by each separator's child pointer in
// separator order to dst without materializing separator keys or invoking
// per-child closures. On error, dst's original prefix is returned intact.
func (l BranchSegregated) AppendChildren(c *Config, page []byte, dst []UnitID) ([]UnitID, error) {
	out, _, err := segbAppendChildren(c, page, l.Type(), head4Size, dst)
	return out, err
}

// AppendChildren appends Ptr0 followed by each separator's child pointer in
// separator order to dst; buffer state is untouched.
func (l BranchBuffered) AppendChildren(c *Config, page []byte, dst []UnitID) ([]UnitID, error) {
	out, _, err := segbAppendChildren(c, page, l.Type(), 0, dst)
	return out, err
}

// plainVisitSepRefs walks the plain branch's separator ref offsets.
func plainVisitSepRefs(c *Config, page []byte, f func(off int, ke KeyExtentRef)) error {
	n, dirEnd, ce, ok := plainDir(c, page)
	if !ok {
		return errPlainDir
	}
	bs := branchStart(c)
	it := 0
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
		if it == 0 {
			it = c.inlineT()
		}
		kl := raw &^ ovfMark
		if kl != it || off < dirEnd || off+kl+keyExtSize+8 > ce {
			return errPlainCell
		}
		ke := getKeyExt(page[off+kl:])
		if ke.Len <= uint32(it) {
			return errPlainCell
		}
		f(off+kl, ke)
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
	return plainVisitSepRefs(c, page, func(_ int, ke KeyExtentRef) { keyExt(ke) })
}

// RemapSepExtents rewrites every remapped separator key-extent head
// id in place.
func (l BranchPlain) RemapSepExtents(c *Config, page []byte, remap func(UnitID) (UnitID, bool)) (int, error) {
	if !owns(page, l.Type()) {
		return 0, nil
	}
	n := 0
	err := plainVisitSepRefs(c, page, func(off int, _ KeyExtentRef) { n += remapAt(page, off, remap) })
	return n, err
}

// AppendChildren appends Ptr0 followed by each separator's child pointer in
// separator order to dst, rolling dst back to its entry length on any corrupt
// cell or directory.
func (l BranchPlain) AppendChildren(c *Config, page []byte, dst []UnitID) ([]UnitID, error) {
	out, _, err := plainAppendChildren(c, page, dst)
	return out, err
}

func plainAppendChildren(c *Config, page []byte, dst []UnitID) ([]UnitID, bool, error) {
	if !owns(page, PageBranchPlain) {
		return dst, false, nil
	}
	n, dirEnd, ce, ok := plainDir(c, page)
	if !ok {
		return dst, true, errPlainDir
	}
	base := len(dst)
	total := 1 + n
	if cap(dst)-base < total {
		grown := make([]UnitID, base+total)
		copy(grown, dst)
		dst = grown
	} else {
		dst = dst[:base+total]
	}
	out := dst[base : base+total]
	out[0] = ptr0(c, page)
	bs := branchStart(c)
	dir := page[bs:dirEnd]
	it := 0
	hasMarked := false
	for i := 0; i < n; i++ {
		rec := le.Uint32(dir[plainDirEntry*i:])
		off := int(uint16(rec))
		raw := int(rec >> 16)
		if raw&ovfMark == 0 {
			pos := off + raw
			if off < dirEnd || pos+8 > ce {
				return dst[:base], true, errPlainCell
			}
			out[i+1] = UnitID(le.Uint64(page[pos:]))
			continue
		}
		hasMarked = true
		if it == 0 {
			it = c.inlineT()
		}
		kl := raw &^ ovfMark
		pos := off + kl + keyExtSize
		if kl != it || off < dirEnd || pos+8 > ce || getKeyExt(page[off+kl:]).Len <= uint32(it) {
			return dst[:base], true, errPlainCell
		}
		out[i+1] = UnitID(le.Uint64(page[pos:]))
	}
	return dst, hasMarked, nil
}

// AppendBranchChildren appends Ptr0 followed by each separator's child pointer
// in separator order to dst and reports in the same single header/directory
// pass whether the branch page carries any overflow-marked separator slot. On
// error, dst is rolled back to its entry length and hasMarked is true.
func AppendBranchChildren(c *Config, page []byte, dst []UnitID) ([]UnitID, bool, error) {
	if len(page) < headerSize {
		return dst, false, nil
	}
	switch page[0] {
	case PageBranchPlain:
		return plainAppendChildren(c, page, dst)
	case PageBranchSegBase:
		return segbAppendChildren(c, page, PageBranchSegBase, head4Size, dst)
	case PageBranchSegBuffer:
		return segbAppendChildren(c, page, PageBranchSegBuffer, 0, dst)
	default:
		return dst, false, nil
	}
}

// HasMarkedSeps reports whether a branch page's directory carries any
// overflow-marked separator slot, returning true conservatively when a branch
// directory header fails layout bounds under c.
func HasMarkedSeps(c *Config, page []byte) bool {
	if len(page) == 0 {
		return false
	}
	switch page[0] {
	case PageBranchSegBase, PageBranchSegBuffer:
		headStride := 0
		if page[0] == PageBranchSegBase {
			headStride = head4Size
		}
		n, _, dirBase, _, _, _, _, ok := segbDirAt(c, page, headStride)
		if !ok {
			return true
		}
		return segbHasMarked(page, dirBase, n)
	case PageBranchPlain:
		n, _, _, ok := plainDir(c, page)
		if !ok {
			return true
		}
		bs := branchStart(c)
		i := 0
		for ; i+2 <= n; i += 2 {
			if le.Uint64(page[bs+plainDirEntry*i:])&0x8000000080000000 != 0 {
				return true
			}
		}
		if i < n && int(le.Uint16(page[bs+plainDirEntry*i+2:]))&ovfMark != 0 {
			return true
		}
		return false
	default:
		return false
	}
}
