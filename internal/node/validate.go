package node

import "bytes"

// Validation at the shadow. A writer runs over the batch's private
// copy of a page, which nothing changes under it, so one structural
// check over the copy — taken when the batch takes the copy — makes
// every index the writer derives from the page sound: the splice
// bodies and their cursors then run unchecked, as they were written.
// The readers over the mapping cannot use this (their bytes can
// change under them) and bound each read instead.
//
// What a layout's Validate pins is what its writers rely on beyond
// the readers' per-entry bounds: the page's regions in order and
// accounted for (every group contiguous and the data end at the last
// one; the value region packed from VBase to the table; the plain
// directory ending at the data end with every cell above CellTop;
// the segregated heap ordered and ending at the data end; the
// buffered run packed, in key order, its table inside the window)
// and every entry's own fields inside its region. Validate may be
// stricter than a writer needs — a built page always validates, and
// the writers preserve validity — never weaker. It walks the whole
// page once per shadow: a form that checked only the table and had
// each writer check the group it splices measured worse on every
// write shape (the check ran per splice, and a batch splices the
// same leaf many times).

const (
	errIvlShape  StructError = "type 0x1 page: page shape: groups not contiguous or the header not accounted for"
	errSegShape  StructError = "type 0x2 page: page shape: regions not contiguous or the header not accounted for"
	errPlainShp  StructError = "type 0x3 page: page shape: directory or cells not accounted for"
	errSegbShape StructError = "type 0x4 page: page shape: heap not ordered or the header not accounted for"
	errBufShape  StructError = "type 0x5 page: page shape: run not packed or its fence malformed"
	errSideShape StructError = "type 0x7 page: page shape: run not packed"
)

// Validate checks every structural fact the interleaved leaf's
// writers rely on.
func (l LeafInterleaved) Validate(c *Config, page []byte) error {
	if len(page) < c.PageSize || !owns(page, l.Type()) {
		return errIvlShape
	}
	nR, lim, ok := leafTable(c, page)
	if !ok {
		return errIvlTable
	}
	cs := c.contentStart()
	if nR == 0 {
		if pageCount(page) != 0 || pageDataEnd(page) != cs || ExtentCount(page) != 0 {
			return errIvlShape
		}
		return nil
	}
	// Every group contiguous from the content start, each walked,
	// the data end at the last one, the entry and extent counts accounted for.
	pos, total, totalExts := cs, 0, 0
	for j := 0; j < nR; j++ {
		off, cnt := restartOff(c, page, j), restartCnt(c, page, j)
		if off != pos || cnt == 0 {
			return errIvlShape
		}
		end, exts, err := ivlGroupEnd(c, page, j, lim)
		if err != nil {
			return err
		}
		pos, total, totalExts = end, total+cnt, totalExts+exts
	}
	if pos != pageDataEnd(page) || total != pageCount(page) || totalExts != ExtentCount(page) {
		return errIvlShape
	}
	return nil
}

// ivlGroupEnd walks group j's entry headers below the table — the
// bounds, a delta sharing no more than its predecessor holds, an
// overflow restart a singleton whose key reaches past the threshold,
// an extent value a 16-byte reference — and returns the group's end
// and extent-reference count.
func ivlGroupEnd(c *Config, page []byte, j, lim int) (int, int, error) {
	content := page[:lim:lim]
	pos, cnt := restartOff(c, page, j), restartCnt(c, page, j)
	if cnt == 0 || pos < c.contentStart() {
		return 0, 0, errIvlShape
	}
	if pos+7 > lim {
		return 0, 0, errIvlEntry
	}
	flags := content[pos]
	kl := int(le.Uint16(content[pos+1:]))
	vl := int(le.Uint32(content[pos+3:]))
	pos += 7 + kl
	exts := 0
	if flags&entryKeyExt != 0 {
		if cnt != 1 || pos+keyExtSize > lim || getKeyExt(content[pos:]).Len <= uint32(c.inlineT()) {
			return 0, 0, errIvlShape // an overflow restart is a singleton, its key past the threshold
		}
		pos += keyExtSize
		exts++
	}
	if flags&entryValExt != 0 {
		if vl != valExtSize {
			return 0, 0, errIvlShape
		}
		exts++
	}
	if pos > lim || pos+vl > lim {
		return 0, 0, errIvlEntry
	}
	pos += vl
	keyLen := kl
	for i := 1; i < cnt; i++ {
		if pos+9 > lim {
			return 0, 0, errIvlEntry
		}
		dflags := content[pos]
		sh := int(le.Uint16(content[pos+1:]))
		u := int(le.Uint16(content[pos+3:]))
		dvl := int(le.Uint32(content[pos+5:]))
		if sh > keyLen || dflags&entryKeyExt != 0 || (dflags&entryValExt != 0 && dvl != valExtSize) {
			return 0, 0, errIvlShape
		}
		if dflags&entryValExt != 0 {
			exts++
		}
		pos += 9 + u
		if pos > lim || pos+dvl > lim {
			return 0, 0, errIvlEntry
		}
		pos += dvl
		keyLen = sh + u
	}
	return pos, exts, nil
}

// Validate checks every structural fact the segregated leaf's
// writers rely on: the key region's groups contiguous up to the data
// end, the value region packed in entry order from VBase up to the
// table — each entry's offset at or past its predecessor's, with
// room for the predecessor's references — and the data end at or
// below VBase.
func (l LeafSegregated) Validate(c *Config, page []byte) error {
	if len(page) < c.PageSize || !owns(page, l.Type()) {
		return errSegShape
	}
	nR, p, lim, headsBase, _, ok := segLeafTable(c, page)
	if !ok {
		return errSegTable
	}
	cs := c.contentStart()
	if nR == 0 {
		if pageCount(page) != 0 || pageDataEnd(page) != cs || vbase(page) != 0 || ExtentCount(page) != 0 {
			return errSegShape
		}
		return nil
	}
	content := page[:lim:lim]
	meta := page[lim : lim+restartSize*nR]
	heads := page[headsBase : headsBase+head4Size*nR]
	pos, total, totalExts := cs, 0, 0
	vb := vbase(page)
	if vb < cs || vb > lim {
		return errSegShape
	}
	maxOvfP := max(0, c.inlineT()-head4Size)
	prevVOff, prevRefs := 0, 0
	for j := 0; j < nR; j++ {
		m := meta[restartSize*j : restartSize*(j+1)]
		off, cnt := int(le.Uint16(m[0:2])), int(m[2])
		if off != pos || cnt == 0 || m[3] != 0 {
			return errSegShape
		}
		if pos+5 > lim {
			return errSegEntry
		}
		rh := content[pos : pos+5]
		flags := rh[0]
		kl := int(le.Uint16(rh[1:3]))
		voff := int(le.Uint16(rh[3:5]))
		if flags&entryKeyExt != 0 {
			if cnt != 1 || p > maxOvfP || kl < head4Size || !within(voff, keyExtSize, cs, lim) || getKeyExt(content[voff:]).Len <= uint32(c.inlineT()) {
				return errSegShape // an overflow restart is a singleton, its key past the threshold and head4 exact
			}
		}
		if j == 0 {
			if voff != vb {
				return errSegShape
			}
		} else if voff > lim || voff-prevVOff < prevRefs {
			return errSegShape
		}
		prevVOff, prevRefs = voff, refSize(flags)
		totalExts += b2i(flags&entryKeyExt != 0) + b2i(flags&entryValExt != 0)
		if pos+5+kl > lim {
			return errSegEntry
		}
		rk := content[pos+5 : pos+5+kl]
		var want uint32
		if kl >= 4 {
			want = be.Uint32(rk)
		} else {
			want = head4(rk)
		}
		if le.Uint32(heads[head4Size*j:]) != want {
			return errSegShape
		}
		pos += 5 + kl
		keyLen := kl
		for i := 1; i < cnt; i++ {
			if pos+7 > lim {
				return errSegEntry
			}
			hdr := content[pos : pos+7]
			dflags := hdr[0]
			sh := int(le.Uint16(hdr[1:3]))
			u := int(le.Uint16(hdr[3:5]))
			dvo := int(le.Uint16(hdr[5:7]))
			if sh > keyLen || dflags&entryKeyExt != 0 || dvo > lim || dvo-prevVOff < prevRefs {
				return errSegShape
			}
			prevVOff = dvo
			if dflags&entryValExt != 0 {
				prevRefs = valExtSize
				totalExts++
			} else {
				prevRefs = 0
			}
			pos += 7 + u
			if pos > lim {
				return errSegEntry
			}
			keyLen = sh + u
		}
		total += cnt
	}
	if lim-prevVOff < prevRefs || pos != pageDataEnd(page) || total != pageCount(page) || totalExts != ExtentCount(page) || pos > vb {
		return errSegShape
	}
	return nil
}

// refSize is the reference bytes an entry's flags place at the head
// of its value-region content.
func refSize(flags byte) int {
	n := 0
	if flags&entryKeyExt != 0 {
		n += keyExtSize
	}
	if flags&entryValExt != 0 {
		n += valExtSize
	}
	return n
}

// Validate checks every structural fact the plain branch's writers
// rely on: the directory ending at the data end, CellTop at or above
// it with every cell between CellTop and the content end.
func (l BranchPlain) Validate(c *Config, page []byte) error {
	if len(page) < c.PageSize || !owns(page, l.Type()) || ExtentCount(page) != 0 {
		return errPlainShp
	}
	n, dirEnd, ce, ok := plainDir(c, page)
	if !ok {
		return errPlainDir
	}
	top := cellTop(page)
	if n == 0 {
		if top != 0 || pageDataEnd(page) != dirEnd {
			return errPlainShp
		}
		return nil
	}
	if pageDataEnd(page) != dirEnd || top < dirEnd || top > ce {
		return errPlainShp
	}
	for i := 0; i < n; i++ {
		if _, _, _, ok := plainCell(c, page, i, top, ce); !ok {
			return errPlainCell
		}
	}
	return nil
}

// Validate checks every structural fact the segregated branch's
// writers rely on: the directory under the pointer array, the heap
// ordered and inside its bounds, the data end at the heap's end.
func (l BranchSegregated) Validate(c *Config, page []byte) error {
	if !owns(page, l.Type()) {
		return errSegbShape
	}
	return segbValidate(c, page, head4Size)
}

func segbValidate(c *Config, page []byte, headStride int) error {
	if len(page) < c.PageSize || ExtentCount(page) != 0 {
		return errSegbShape
	}
	n, p, dirBase, hb, heapEnd, _, _, ok := segbDirAt(c, page, headStride)
	if !ok {
		return errSegbLayout
	}
	dir := page[dirBase : dirBase+2*(n+1)]
	// The sentinel is never marked: the splice reads it raw as the
	// heap's extent.
	if le.Uint16(dir[2*n:])&ovfMark != 0 {
		return errSegbShape
	}
	heap := page[hb : hb+heapEnd]
	maxOvfP := max(0, c.inlineT()-headStride)
	raw := int(le.Uint16(dir[0:2]))
	if headStride > 0 {
		bs := branchStart(c)
		heads := page[bs : bs+head4Size*n]
		for i := 0; i < n; i++ {
			off, ovf := raw&^ovfMark, raw&ovfMark != 0
			nextRaw := int(le.Uint16(dir[2*i+2:]))
			end := nextRaw &^ ovfMark
			if off > end || end > heapEnd {
				return errSegbSpan
			}
			sufEnd := end
			if ovf {
				if end-off < keyExtSize {
					return errSegbSpan
				}
				sufEnd = end - keyExtSize
				if p > maxOvfP || sufEnd-off < head4Size {
					return errSegbShape
				}
			}
			var want uint32
			if sufEnd-off >= 4 {
				want = be.Uint32(heap[off:])
			} else {
				want = head4(heap[off:sufEnd])
			}
			if le.Uint32(heads[head4Size*i:]) != want {
				return errSegbShape
			}
			raw = nextRaw
		}
	} else {
		for i := 0; i < n; i++ {
			off, ovf := raw&^ovfMark, raw&ovfMark != 0
			nextRaw := int(le.Uint16(dir[2*i+2:]))
			end := nextRaw &^ ovfMark
			if off > end || end > heapEnd {
				return errSegbSpan
			}
			if ovf {
				if end-off < keyExtSize {
					return errSegbSpan
				}
				if p > maxOvfP {
					return errSegbShape
				}
			}
			raw = nextRaw
		}
	}
	if pageDataEnd(page) != hb+heapEnd {
		return errSegbShape
	}
	return nil
}

// Validate checks the buffered branch: the segregated facts (without
// SepHeads), then the window's run packed and its fence well-formed.
func (l BranchBuffered) Validate(c *Config, page []byte) error {
	if !owns(page, l.Type()) {
		return errBufShape
	}
	if err := segbValidate(c, page, 0); err != nil {
		return err
	}
	g, ok, err := bufGeometry(c, page)
	if err != nil {
		return err
	}
	if !ok {
		if g.linked {
			return errBufWindow // a link needs the window its id field lives in
		}
		return nil
	}
	if g.fenced {
		fb := g.fenceOff()
		if int(page[fb]) > fenceLen || int(page[fb+1]) > fenceLen {
			return errBufFence
		}
	}
	if (g.linked || runCount(page, g.hi) > 0) && !subtreeBuffered(page) {
		return errBufShape
	}
	return validateRun(page, g.lo, g.hi, errBufShape)
}

// ValidateSidecar checks a sidecar page: typed, its run packed
// inside the content past the chain link.
func ValidateSidecar(c *Config, side []byte) error {
	if len(side) < c.PageSize || !owns(side, PageBufferSidecar) || ExtentCount(side) != 0 {
		return errSideShape
	}
	return validateRun(side, sidecarRunLo, c.contentEnd(), errSideShape)
}

// validateRun checks a sorted run over [lo, hi): the table fits the
// window, the messages are packed from lo up to the used bytes in
// some order, no message reaches the table, and the table walk is
// in key order.
func validateRun(b []byte, lo, hi int, shape error) error {
	cnt, used := runMeta(b, hi)
	tb := hi - 4 - 2*cnt
	if tb < lo || lo+used > tb {
		return shape
	}
	if cnt == 0 {
		if used != 0 {
			return shape
		}
		return nil
	}
	// A length sum alone admits repeated offsets and pointers into
	// message payloads. Mark the physical record starts. A table with
	// the same count and strictly increasing (key, offset) pairs then
	// names each start exactly once, in arrival order within a key.
	var starts [MaxPageSize / 8]byte
	off := 0
	for range cnt {
		_, n, ok := getMsg(b[lo+off : lo+used])
		if !ok {
			return shape
		}
		starts[off/8] |= 1 << (off % 8)
		off += n
	}
	if off != used {
		return shape
	}
	var prev []byte
	prevOff := -1
	for i := 0; i < cnt; i++ {
		off := int(le.Uint16(b[hi-4-2*(i+1):]))
		mask := byte(1 << (off % 8))
		if off >= used || starts[off/8]&mask == 0 {
			return shape
		}
		m, _, ok := getMsg(b[lo+off : lo+used])
		if !ok {
			return shape
		}
		// The table walk is the sorted run (arrival-stable within a
		// key): the spill's merge and tail append rely on it.
		if cmp := bytes.Compare(m.Key, prev); cmp < 0 || cmp == 0 && off <= prevOff {
			return shape
		}
		prev, prevOff = m.Key, off
	}
	return nil
}
