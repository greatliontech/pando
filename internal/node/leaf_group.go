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
	return phase1(page, func(g int) int {
		return ivlCmpRestart(page, restartOff(c, page, g), key, tc)
	})
}

// SeekGroup returns the last group whose restart key is <= key, or -1.
func (l LeafSegregated) SeekGroup(c *Config, page []byte, key []byte, tc TailCompare) int {
	return phase1(page, func(g int) int {
		return segCmpRestart(c, page, restartOff(c, page, g), key, tc)
	})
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
