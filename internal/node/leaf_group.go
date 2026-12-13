package node

// Group-granular leaf access: the cursor's positioning tier. A whole-
// leaf decode prices a single seek at the full page; restart groups are
// the natural window — SeekGroup binary-searches the restart table
// exactly as Search's first phase does, and DecodeGroup materializes
// one group's entries through the same walk DecodeAll runs per group.

// Groups is page p's restart-group count.
func Groups(p []byte) int { return int(le.Uint16(p[4:])) }

// SeekGroup returns the last group whose restart key is <= key, or -1
// when key precedes every restart (the key, if present, would then be
// in no group; a lower-bound scan starts at group 0). On parked
// conservative TailCompare ties (where an unreadable extent reports 0),
// advancing on cc <= 0 ensures the landing never undershoots the true
// position, which backward cursor group walks rely on. A restart the
// table names outside the content is the structure's verdict.
func (l LeafInterleaved) SeekGroup(c *Config, page []byte, key []byte, tc TailCompare) (int, error) {
	nR, lim, ok := leafTable(c, page)
	if !ok {
		return 0, errIvlTable
	}
	cs, ce := c.contentStart(), c.contentEnd()
	lo, hi, j := 0, nR-1, -1
	for lo <= hi {
		m := int(uint(lo+hi) >> 1)
		cc, ok := ivlCmpRestart(c, page, int(le.Uint16(page[ce-restartSize*(m+1):])), cs, lim, key, tc)
		if !ok {
			return 0, errIvlEntry
		}
		if cc <= 0 {
			j = m
			lo = m + 1
		} else {
			hi = m - 1
		}
	}
	return j, nil
}

// SeekGroup returns the last group whose restart key is <= key, or -1.
func (l LeafSegregated) SeekGroup(c *Config, page []byte, key []byte, tc TailCompare) (int, error) {
	nR, p, lim, headsBase, prefixBase, ok := segLeafTable(c, page)
	if !ok {
		return 0, errSegTable
	}
	if nR == 0 {
		return -1, nil
	}
	tail := key
	if p > 0 {
		switch gatePrefix(key, page[prefixBase:prefixBase+p]) {
		case -1:
			return -1, nil
		case 1:
			return nR - 1, nil
		}
		tail = key[p:]
	}
	j, ok := segSeekTail(c, page, c.contentStart(), nR, p, lim, headsBase, tail, tc)
	if !ok {
		return 0, errSegEntry
	}
	return j, nil
}

// DecodeGroup walks group j's entries in order — the same views and
// validity contract as DecodeAll, one group wide. j is bounded
// against the table the page holds NOW: a caller's group count read
// earlier may no longer be the page's.
func (l LeafInterleaved) DecodeGroup(c *Config, page []byte, j int, kb *[]byte, sink func(k, v []byte, ke *KeyExtentRef, ve *ExtentRef)) error {
	nR, lim, ok := leafTable(c, page)
	if !ok {
		return errIvlTable
	}
	if j < 0 || j >= nR {
		return errIvlGroup
	}
	var err error
	*kb, err = ivlDecodeGroup(c, page, j, lim, (*kb)[:0], sink)
	return err
}

// DecodeGroup walks group j's entries in order.
func (l LeafSegregated) DecodeGroup(c *Config, page []byte, j int, kb *[]byte, sink func(k, v []byte, ke *KeyExtentRef, ve *ExtentRef)) error {
	nR, p, lim, _, prefixBase, ok := segLeafTable(c, page)
	if !ok {
		return errSegTable
	}
	if j < 0 || j >= nR {
		return errSegGroup
	}
	buf := *kb
	if cap(buf) < p+128 {
		buf = make([]byte, 0, max(128, p+128))
	} else {
		buf = buf[:0]
	}
	if p > 0 {
		buf = append(buf, page[prefixBase:prefixBase+p]...)
	}
	var err error
	*kb, err = segDecodeGroup(c, page, c.contentStart(), j, nR, p, lim, buf, sink)
	return err
}
