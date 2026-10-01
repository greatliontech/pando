package node

import "bytes"

// Version-run skipping from delta headers alone: two entries hold
// versions of one logical key exactly when their total key lengths are
// equal and the delta's stored shared-length covers the logical prefix
// — both facts sit in the entry header, so a version run is skipped at
// one header read per entry, no key bytes touched or reconstructed.
// The length equality is load-bearing: a longer key can share bytes
// past another key's logical prefix.

// VersionRunEnd reports how far group g continues a version run of the
// logical key (prefix, curLen): idx is the in-group index of the first
// entry that is NOT such a version; all reports the whole group is
// versions. The group's restart is byte-compared once (a restart stores
// its full key; an overflow restart is conservatively not-a-version —
// the caller's decode-and-check handles it); deltas ride the header
// arithmetic, by induction from the restart: shared >= len(prefix)
// means the entry agrees with its in-run predecessor on every logical
// prefix byte.
func (l LeafInterleaved) VersionRunEnd(c *Config, page []byte, g int, prefix []byte, curLen int) (idx int, all bool, err error) {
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
	if !within(off, 7, cs, lim) {
		return 0, false, errIvlEntry
	}
	flags := page[off]
	kl := int(le.Uint16(page[off+1:]))
	vl := int(le.Uint32(page[off+3:]))
	if !within(off+7, kl, cs, lim) || off+7+kl+vl > lim {
		return 0, false, errIvlEntry
	}
	if flags&entryKeyExt != 0 || kl != curLen || kl < len(prefix) ||
		!bytes.Equal(page[off+7:off+7+len(prefix)], prefix) {
		return 0, false, nil
	}
	next := off + 7 + kl + vl
	for i := 1; i < cnt; i++ {
		if !within(next, 9, cs, lim) {
			return 0, false, errIvlEntry
		}
		sh := int(le.Uint16(page[next+1:]))
		u := int(le.Uint16(page[next+3:]))
		dvl := int(le.Uint32(page[next+5:]))
		if next+9+u+dvl > lim {
			return 0, false, errIvlEntry
		}
		if sh+u != curLen || sh < len(prefix) {
			return i, false, nil
		}
		next += 9 + u + dvl
	}
	return 0, true, nil
}

// VersionRunEnd is the segregated form of the same header walk.
func (l LeafSegregated) VersionRunEnd(c *Config, page []byte, g int, prefix []byte, curLen int) (idx int, all bool, err error) {
	nR, lim, ok := leafTable(c, page)
	if !ok {
		return 0, false, errSegTable
	}
	if g < 0 || g >= nR {
		return 0, false, errSegGroup
	}
	cs := c.contentStart()
	base := c.contentEnd() - restartSize*(g+1)
	off := int(le.Uint16(page[base:]))
	cnt := int(page[base+2])
	if !within(off, 5, cs, lim) {
		return 0, false, errSegEntry
	}
	flags := page[off]
	kl := int(le.Uint16(page[off+1:]))
	if !within(off+5, kl, cs, lim) {
		return 0, false, errSegEntry
	}
	if flags&entryKeyExt != 0 || kl != curLen || kl < len(prefix) ||
		!bytes.Equal(page[off+5:off+5+len(prefix)], prefix) {
		return 0, false, nil
	}
	next := off + 5 + kl
	for i := 1; i < cnt; i++ {
		if !within(next, 7, cs, lim) {
			return 0, false, errSegEntry
		}
		sh := int(le.Uint16(page[next+1:]))
		u := int(le.Uint16(page[next+3:]))
		if next+7+u > lim {
			return 0, false, errSegEntry
		}
		if sh+u != curLen || sh < len(prefix) {
			return i, false, nil
		}
		next += 7 + u
	}
	return 0, true, nil
}
