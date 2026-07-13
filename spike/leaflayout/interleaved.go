package leaflayout

import "bytes"

// ivl covers the interleaved candidates (key and value bytes adjacent per
// entry), parameterized on the two axes the prior engines disagree on plus
// the two unexplored ones:
//
//   - groveOrder: value length AFTER the key bytes (grove) vs all fixed
//     fields before the key bytes (gmdb).
//   - skip: phase-2 scan uses shared-length arithmetic to decide order
//     against the target without COMPARING key bytes when possible. Key
//     reconstruction still runs on skipped entries — later deltas reference
//     the running predecessor — so the saving is comparisons, not decode.
//   - anchor: delta entries share against the group's restart key instead of
//     the predecessor, making every entry decodable independently; search
//     compares against the anchored form without reconstructing.
//
// Entry forms (restart / delta):
//
//	grove:  [F][KL u16][key][VL u32][val]      [F][S u16][U u16][uns][VL u32][val]
//	gmdb:   [F][KL u16][VL u32][key][val]      [F][S u16][U u16][VL u32][uns][val]
type ivl struct {
	name       string
	groveOrder bool
	skip       bool
	anchor     bool
}

func (l ivl) Name() string { return l.name }

func (l ivl) restartEntrySize(e Entry) int      { return 3 + len(e.Key) + 4 + len(e.Val) }
func (l ivl) deltaEntrySize(u int, e Entry) int { return 9 + u + len(e.Val) }

func (l ivl) Build(page []byte, es []Entry) int {
	clear(page)
	de := headerSize
	nR, count, groupCnt := 0, 0, 0
	var base []byte // delta base: predecessor, or restart key when anchored
	for _, e := range es {
		restart := groupCnt == 0 || groupCnt == groupTarget
		var s, u, sz int
		if restart {
			sz = l.restartEntrySize(e)
		} else {
			s = lcp(base, e.Key)
			u = len(e.Key) - s
			sz = l.deltaEntrySize(u, e)
		}
		table := restartSize * nR
		if restart {
			table += restartSize
		}
		if de+sz > ContentEnd-table {
			break
		}
		if restart {
			putRestart(page, nR, de, 1)
			nR++
			groupCnt = 0
			page[de] = 1
			le.PutUint16(page[de+1:], uint16(len(e.Key)))
			if l.groveOrder {
				copy(page[de+3:], e.Key)
				le.PutUint32(page[de+3+len(e.Key):], uint32(len(e.Val)))
				copy(page[de+7+len(e.Key):], e.Val)
			} else {
				le.PutUint32(page[de+3:], uint32(len(e.Val)))
				copy(page[de+7:], e.Key)
				copy(page[de+7+len(e.Key):], e.Val)
			}
			if l.anchor {
				base = e.Key
			}
		} else {
			cbase := ContentEnd - restartSize*nR
			page[cbase+2]++ // bump group count
			page[de] = 0
			le.PutUint16(page[de+1:], uint16(s))
			le.PutUint16(page[de+3:], uint16(u))
			uns := e.Key[s:]
			if l.groveOrder {
				copy(page[de+5:], uns)
				le.PutUint32(page[de+5+u:], uint32(len(e.Val)))
				copy(page[de+9+u:], e.Val)
			} else {
				le.PutUint32(page[de+5:], uint32(len(e.Val)))
				copy(page[de+9:], uns)
				copy(page[de+9+u:], e.Val)
			}
		}
		de += sz
		groupCnt++
		count++
		if !l.anchor {
			base = e.Key
		}
	}
	putHeader(page, count, nR, de)
	return count
}

// decodeRestart returns the key, value, and next-entry offset at off.
func (l ivl) decodeRestart(p []byte, off int) (key, val []byte, next int) {
	kl := int(le.Uint16(p[off+1:]))
	if l.groveOrder {
		key = p[off+3 : off+3+kl]
		vl := int(le.Uint32(p[off+3+kl:]))
		val = p[off+7+kl : off+7+kl+vl]
	} else {
		vl := int(le.Uint32(p[off+3:]))
		key = p[off+7 : off+7+kl]
		val = p[off+7+kl : off+7+kl+vl]
	}
	return key, val, off + 7 + kl + len(val)
}

// decodeDelta returns the shared length, unshared bytes, value, and next
// offset at off.
func (l ivl) decodeDelta(p []byte, off int) (s int, uns, val []byte, next int) {
	s = int(le.Uint16(p[off+1:]))
	u := int(le.Uint16(p[off+3:]))
	if l.groveOrder {
		uns = p[off+5 : off+5+u]
		vl := int(le.Uint32(p[off+5+u:]))
		val = p[off+9+u : off+9+u+vl]
	} else {
		vl := int(le.Uint32(p[off+5:]))
		uns = p[off+9 : off+9+u]
		val = p[off+9+u : off+9+u+vl]
	}
	return s, uns, val, off + 9 + u + len(val)
}

func (l ivl) restartKey(p []byte, off int) []byte {
	kl := int(le.Uint16(p[off+1:]))
	if l.groveOrder {
		return p[off+3 : off+3+kl]
	}
	return p[off+7 : off+7+kl]
}

func (l ivl) Search(page []byte, key []byte, kb *[]byte) ([]byte, bool) {
	j := phase1(page, key, func(j int) []byte {
		return l.restartKey(page, restartOff(page, j))
	})
	if j < 0 {
		return nil, false
	}
	off, cnt := restartOff(page, j), restartCnt(page, j)
	rk, rv, next := l.decodeRestart(page, off)
	cmp, kl := compareLCP(rk, key)
	if cmp == 0 {
		return rv, true
	}
	if cmp > 0 {
		return nil, false
	}
	if l.anchor {
		return l.searchAnchored(page, key, rk, kl, next, cnt)
	}
	buf := append((*kb)[:0], rk...)
	l0 := kl // lcp(key, current entry) — maintained only by the skip variant
	for i := 1; i < cnt; i++ {
		s, uns, val, nx := l.decodeDelta(page, next)
		if l.skip {
			switch {
			case s > l0: // entry diverges from key where the predecessor did: entry < key
				buf = append(buf[:s], uns...)
				next = nx
				continue
			case s < l0: // entry's first unshared byte exceeds key's: entry > key
				*kb = buf
				return nil, false
			}
			c, li := compareLCP(uns, key[l0:])
			buf = append(buf[:s], uns...)
			if c == 0 {
				*kb = buf
				return val, true
			}
			if c > 0 {
				*kb = buf
				return nil, false
			}
			l0 += li
			next = nx
			continue
		}
		buf = append(buf[:s], uns...)
		c := bytes.Compare(buf, key)
		if c == 0 {
			*kb = buf
			return val, true
		}
		if c > 0 {
			*kb = buf
			return nil, false
		}
		next = nx
	}
	*kb = buf
	return nil, false
}

// searchAnchored scans a group whose deltas share against the restart key.
// l0 = lcp(key, anchor) is fixed for the whole group, so ordering against the
// target resolves from the shared length alone except when s == l0, and no
// key reconstruction ever happens.
func (l ivl) searchAnchored(page, key, anchor []byte, l0, off, cnt int) ([]byte, bool) {
	for i := 1; i < cnt; i++ {
		s, uns, val, nx := l.decodeDelta(page, off)
		switch {
		case s > l0: // entry[l0] == anchor[l0] < key[l0]: entry < key
			off = nx
			continue
		case s < l0: // entry[s] > anchor[s] == key[s]: entry > key
			return nil, false
		}
		c, _ := compareLCP(uns, key[l0:])
		if c == 0 {
			return val, true
		}
		if c > 0 {
			return nil, false
		}
		off = nx
	}
	return nil, false
}

func (l ivl) DecodeAll(page []byte, kb *[]byte, sink func(k, v []byte)) {
	nR := pageRestarts(page)
	buf := (*kb)[:0]
	for j := 0; j < nR; j++ {
		off, cnt := restartOff(page, j), restartCnt(page, j)
		rk, rv, next := l.decodeRestart(page, off)
		buf = append(buf[:0], rk...)
		sink(buf, rv)
		for i := 1; i < cnt; i++ {
			s, uns, val, nx := l.decodeDelta(page, next)
			// Anchored shared lengths are non-increasing within a group
			// (for sorted a <= k1 <= k2, lcp(a,k2) <= lcp(a,k1)), so
			// buf[:s] already equals anchor[:s] — the predecessor
			// variant's incremental reconstruction applies unchanged.
			buf = append(buf[:s], uns...)
			sink(buf, val)
			next = nx
		}
	}
	*kb = buf
}
