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
// in no group; a lower-bound scan starts at group 0).
func (l LeafInterleaved) SeekGroup(c *Config, page []byte, key []byte, tc TailCompare) int {
	ce := c.contentEnd()
	lo, hi, j := 0, pageRestarts(page)-1, -1
	for lo <= hi {
		m := int(uint(lo+hi) >> 1)
		if ivlCmpRestart(page, int(le.Uint16(page[ce-restartSize*(m+1):])), key, tc) <= 0 {
			j = m
			lo = m + 1
		} else {
			hi = m - 1
		}
	}
	return j
}

// SeekGroup returns the last group whose restart key is <= key, or -1.
func (l LeafSegregated) SeekGroup(c *Config, page []byte, key []byte, tc TailCompare) int {
	ce := c.contentEnd()
	lo, hi, j := 0, pageRestarts(page)-1, -1
	for lo <= hi {
		m := int(uint(lo+hi) >> 1)
		if segCmpRestart(c, page, int(le.Uint16(page[ce-restartSize*(m+1):])), key, tc) <= 0 {
			j = m
			lo = m + 1
		} else {
			hi = m - 1
		}
	}
	return j
}

// DecodeGroup walks group j's entries in order — the same views and
// validity contract as DecodeAll, one group wide.
func (l LeafInterleaved) DecodeGroup(c *Config, page []byte, j int, kb *[]byte, sink func(k, v []byte, ke *KeyExtentRef, ve *ExtentRef)) {
	*kb = ivlDecodeGroup(c, page, j, (*kb)[:0], sink)
}

// DecodeGroup walks group j's entries in order.
func (l LeafSegregated) DecodeGroup(c *Config, page []byte, j int, kb *[]byte, sink func(k, v []byte, ke *KeyExtentRef, ve *ExtentRef)) {
	*kb = segDecodeGroup(c, page, j, (*kb)[:0], sink)
}
