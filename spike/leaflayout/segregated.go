package leaflayout

import "bytes"

// seg is the key-segregated candidate: entry headers and key bytes pack
// contiguously from the front (the search region), value bytes pack in entry
// order into their own region just below the restart table. A search touches
// only the search region until the hit, then one jump for the value.
//
// Entry forms (restart / delta):
//
//	[F][KL u16][VOff u16][key]        [F][S u16][U u16][VOff u16][uns]
//
// VOff is the absolute page offset of the entry's value; its length is the
// next entry's VOff (values pack in entry order) or the value-region end,
// which is ContentEnd minus the restart table. Storing a u16 offset instead
// of a u32 length also saves two bytes per entry.
type seg struct {
	name string
	skip bool
}

func (l seg) Name() string { return l.name }

func (l seg) Build(page []byte, es []Entry) int {
	clear(page)
	// Pass 1: greedy fit — key-region bytes + value bytes + restart table.
	keyBytes, valBytes, nR, count, groupCnt := 0, 0, 0, 0, 0
	var prev []byte
	for _, e := range es {
		restart := groupCnt == 0 || groupCnt == groupTarget
		var ksz int
		if restart {
			ksz = 5 + len(e.Key)
		} else {
			ksz = 7 + len(e.Key) - lcp(prev, e.Key)
		}
		table := restartSize * nR
		if restart {
			table += restartSize
		}
		if headerSize+keyBytes+ksz+valBytes+len(e.Val)+table > ContentEnd {
			break
		}
		keyBytes += ksz
		valBytes += len(e.Val)
		if restart {
			nR++
			groupCnt = 0
		}
		groupCnt++
		count++
		prev = e.Key
	}
	// Pass 2: encode. Values end exactly at the restart table base.
	de := headerSize
	voff := ContentEnd - restartSize*nR - valBytes
	nR, groupCnt = 0, 0
	prev = nil
	for _, e := range es[:count] {
		restart := groupCnt == 0 || groupCnt == groupTarget
		if restart {
			putRestart(page, nR, de, 1)
			nR++
			groupCnt = 0
			page[de] = 1
			le.PutUint16(page[de+1:], uint16(len(e.Key)))
			le.PutUint16(page[de+3:], uint16(voff))
			copy(page[de+5:], e.Key)
			de += 5 + len(e.Key)
		} else {
			page[ContentEnd-restartSize*nR+2]++
			s := lcp(prev, e.Key)
			u := len(e.Key) - s
			page[de] = 0
			le.PutUint16(page[de+1:], uint16(s))
			le.PutUint16(page[de+3:], uint16(u))
			le.PutUint16(page[de+5:], uint16(voff))
			copy(page[de+7:], e.Key[s:])
			de += 7 + u
		}
		copy(page[voff:], e.Val)
		voff += len(e.Val)
		groupCnt++
		prev = e.Key
	}
	putHeader(page, count, nR, de)
	le.PutUint16(page[6:], uint16(ContentEnd-restartSize*nR-valBytes)) // value-region base
	return count
}

func vbase(p []byte) int { return int(le.Uint16(p[6:])) }

func (l seg) vregEnd(p []byte) int { return ContentEnd - restartSize*pageRestarts(p) }

// entryVOff reads the VOff field of the entry at off; restart is whether the
// entry is a restart form.
func entryVOff(p []byte, off int, restart bool) int {
	if restart {
		return int(le.Uint16(p[off+3:]))
	}
	return int(le.Uint16(p[off+5:]))
}

// valBound returns the end of the value of the entry whose successor starts
// at nextOff — the successor's VOff in page order. rem is how many entries
// remain in the current group after the current one (zero means the
// successor, if any, is group j+1's restart); the last entry page-wide is
// bounded by the value-region end. O(1): only the j+1 slot is consulted.
func (l seg) valBound(p []byte, nextOff, rem, j int) int {
	if rem > 0 {
		return entryVOff(p, nextOff, false)
	}
	if j+1 < pageRestarts(p) {
		return entryVOff(p, restartOff(p, j+1), true)
	}
	return l.vregEnd(p)
}

func (l seg) Search(page []byte, key []byte, kb *[]byte) ([]byte, bool) {
	j := phase1(page, key, func(j int) []byte {
		off := restartOff(page, j)
		kl := int(le.Uint16(page[off+1:]))
		return page[off+5 : off+5+kl]
	})
	if j < 0 {
		return nil, false
	}
	off, cnt := restartOff(page, j), restartCnt(page, j)
	kl := int(le.Uint16(page[off+1:]))
	rk := page[off+5 : off+5+kl]
	voff := entryVOff(page, off, true)
	next := off + 5 + kl
	cmp, l0 := compareLCP(rk, key)
	if cmp == 0 {
		return page[voff:l.valBound(page, next, cnt-1, j)], true
	}
	if cmp > 0 {
		return nil, false
	}
	buf := append((*kb)[:0], rk...)
	for i := 1; i < cnt; i++ {
		s := int(le.Uint16(page[next+1:]))
		u := int(le.Uint16(page[next+3:]))
		vo := int(le.Uint16(page[next+5:]))
		uns := page[next+7 : next+7+u]
		nx := next + 7 + u
		rem := cnt - 1 - i
		if l.skip {
			switch {
			case s > l0:
				buf = append(buf[:s], uns...)
				next = nx
				continue
			case s < l0:
				*kb = buf
				return nil, false
			}
			c, li := compareLCP(uns, key[l0:])
			buf = append(buf[:s], uns...)
			if c == 0 {
				*kb = buf
				return page[vo:l.valBound(page, nx, rem, j)], true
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
			return page[vo:l.valBound(page, nx, rem, j)], true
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

func (l seg) DecodeAll(page []byte, kb *[]byte, sink func(k, v []byte)) {
	nR := pageRestarts(page)
	buf := (*kb)[:0]
	for j := 0; j < nR; j++ {
		off, cnt := restartOff(page, j), restartCnt(page, j)
		kl := int(le.Uint16(page[off+1:]))
		voff := entryVOff(page, off, true)
		buf = append(buf[:0], page[off+5:off+5+kl]...)
		next := off + 5 + kl
		sink(buf, page[voff:l.valBound(page, next, cnt-1, j)])
		for i := 1; i < cnt; i++ {
			s := int(le.Uint16(page[next+1:]))
			u := int(le.Uint16(page[next+3:]))
			vo := int(le.Uint16(page[next+5:]))
			buf = append(buf[:s], page[next+7:next+7+u]...)
			next = next + 7 + u
			sink(buf, page[vo:l.valBound(page, next, cnt-1-i, j)])
		}
	}
	*kb = buf
}
