package node

import "bytes"

// SameLogicalKey reports whether full keys a and b belong to the same
// logical key under version-suffix width w: equal total length, with
// equal bytes before the trailing w-byte suffix (or exact byte equality
// when w <= 0 or len(a) < w, where keys carry no version suffix).
func SameLogicalKey(a, b []byte, w int) bool {
	if len(a) != len(b) {
		return false
	}
	pl := logicalPrefixLen(len(a), w)
	return bytes.Equal(a[:pl], b[:pl])
}

func logicalPrefixLen(keyLen, w int) int {
	if w <= 0 || keyLen < w {
		return keyLen
	}
	return keyLen - w
}

// Version-run skipping from delta headers alone: two entries hold
// versions of one logical key exactly when their total key lengths are
// equal and the delta's stored shared-length covers the logical prefix
// — both facts sit in the entry header, so a version run is skipped at
// one header read per entry, no key bytes touched or reconstructed.
// The length equality is load-bearing: a longer key can share bytes
// past another key's logical prefix.

// VersionRunEnd reports how far group g continues a version run of full
// key: idx is the in-group index of the first entry that is NOT such a
// version; all reports the whole group is versions. The group's restart
// is checked via SameLogicalKey once (an overflow restart is
// conservatively not-a-version — the caller's decode-and-check handles
// it); deltas ride the header arithmetic by induction from the restart:
// shared >= logicalPrefixLen(len(key), c.SuffixWidth) with sh+u == len(key)
// means the entry agrees with its in-run predecessor on every logical
// prefix byte.
func (l LeafInterleaved) VersionRunEnd(c *Config, page []byte, g int, key []byte) (idx int, all bool, err error) {
	nR, lim, ok := leafTable(c, page)
	if !ok {
		return 0, false, errIvlTable
	}
	if g < 0 || g >= nR {
		return 0, false, errIvlGroup
	}
	cs := c.contentStart()
	base := c.contentEnd() - restartSize*(g+1)
	off := int(le.Uint16(page[base:]))
	cnt := int(page[base+2])
	if cnt == 0 || !within(off, 7, cs, lim) {
		return 0, false, errIvlEntry
	}
	flags := page[off]
	kl := int(le.Uint16(page[off+1:]))
	vl := int(le.Uint32(page[off+3:]))
	if !validRestartFlags(flags) || (flags&entryKeyExt != 0 && cnt != 1) || (flags&entryValExt != 0 && vl != valExtSize) {
		return 0, false, errIvlEntry
	}
	pos := off + 7
	if !within(pos, kl, cs, lim) {
		return 0, false, errIvlEntry
	}
	rk := page[pos : pos+kl]
	pos += kl
	if flags&entryKeyExt != 0 {
		it := c.inlineT()
		if kl != it || pos+keyExtSize+vl > lim || getKeyExt(page[pos:]).Len <= uint32(it) {
			return 0, false, errIvlEntry
		}
		return 0, false, nil
	}
	if pos+vl > lim {
		return 0, false, errIvlEntry
	}
	if !SameLogicalKey(rk, key, c.SuffixWidth) {
		return 0, false, nil
	}
	curLen := len(key)
	pl := logicalPrefixLen(curLen, c.SuffixWidth)
	next := pos + vl
	for i := 1; i < cnt; i++ {
		if !within(next, 9, cs, lim) {
			return 0, false, errIvlEntry
		}
		dflags := page[next]
		sh := int(le.Uint16(page[next+1:]))
		u := int(le.Uint16(page[next+3:]))
		dvl := int(le.Uint32(page[next+5:]))
		if !validDeltaFlags(dflags) || (dflags&entryValExt != 0 && dvl != valExtSize) || sh > curLen || next+9+u+dvl > lim {
			return 0, false, errIvlEntry
		}
		if sh+u != curLen || sh < pl {
			return i, false, nil
		}
		next += 9 + u + dvl
	}
	return 0, true, nil
}

// VersionRunEnd is the segregated form of the same header walk.
func (l LeafSegregated) VersionRunEnd(c *Config, page []byte, g int, key []byte) (idx int, all bool, err error) {
	nR, p, lim, _, prefixBase, ok := segLeafTable(c, page)
	if !ok {
		return 0, false, errSegTable
	}
	if g < 0 || g >= nR {
		return 0, false, errSegGroup
	}
	cs := c.contentStart()
	base := lim + restartSize*g
	off := int(le.Uint16(page[base:]))
	cnt := int(page[base+2])
	if cnt == 0 || !within(off, 5, cs, lim) {
		return 0, false, errSegEntry
	}
	groupEnd := lim
	if g+1 < nR {
		no := int(le.Uint16(page[base+restartSize:]))
		if !within(no, 5, cs, lim) {
			return 0, false, errSegEntry
		}
		groupEnd = int(le.Uint16(page[no+3:]))
		if groupEnd > lim {
			return 0, false, errSegEntry
		}
	}
	flags := page[off]
	kl := int(le.Uint16(page[off+1:]))
	voff := int(le.Uint16(page[off+3:]))
	if !validRestartFlags(flags) || (flags&entryKeyExt != 0 && cnt != 1) || !within(off+5, kl, cs, lim) {
		return 0, false, errSegEntry
	}
	next := off + 5 + kl
	bound := groupEnd
	if cnt > 1 {
		if !within(next, 7, cs, lim) {
			return 0, false, errSegEntry
		}
		bound = int(le.Uint16(page[next+5:]))
	}
	if voff < cs || bound < voff || bound > lim {
		return 0, false, errSegEntry
	}
	if flags&entryKeyExt != 0 {
		it := c.inlineT()
		if p > it-head4Size || p+kl != it {
			return 0, false, errSegEntry
		}
		if flags&entryValExt != 0 {
			if bound-voff != keyExtSize+valExtSize {
				return 0, false, errSegEntry
			}
		} else if bound-voff < keyExtSize {
			return 0, false, errSegEntry
		}
		if getKeyExt(page[voff:]).Len <= uint32(it) {
			return 0, false, errSegEntry
		}
		return 0, false, nil
	}
	if flags&entryValExt != 0 && bound-voff != valExtSize {
		return 0, false, errSegEntry
	}
	curLen := len(key)
	if p+kl != curLen {
		return 0, false, nil
	}
	pl := logicalPrefixLen(curLen, c.SuffixWidth)
	if p > 0 {
		cmpLen := min(p, pl)
		if !bytes.Equal(page[prefixBase:prefixBase+cmpLen], key[:cmpLen]) {
			return 0, false, nil
		}
	}
	if pl > p && !bytes.Equal(page[off+5:off+5+pl-p], key[p:pl]) {
		return 0, false, nil
	}
	sufLen := kl
	for i := 1; i < cnt; i++ {
		dflags := page[next]
		sh := int(le.Uint16(page[next+1:]))
		u := int(le.Uint16(page[next+3:]))
		vo := bound
		end := next + 7 + u
		if !validDeltaFlags(dflags) || sh > sufLen || end > lim {
			return 0, false, errSegEntry
		}
		if i < cnt-1 {
			if end+7 > lim {
				return 0, false, errSegEntry
			}
			bound = int(le.Uint16(page[end+5:]))
			if bound < vo || bound > lim {
				return 0, false, errSegEntry
			}
		} else {
			bound = groupEnd
			if bound < vo {
				return 0, false, errSegEntry
			}
		}
		if dflags&entryValExt != 0 && bound-vo != valExtSize {
			return 0, false, errSegEntry
		}
		if p+sh+u != curLen || p+sh < pl {
			return i, false, nil
		}
		sufLen = sh + u
		next = end
	}
	return 0, true, nil
}
