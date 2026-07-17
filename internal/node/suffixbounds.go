package node

import "bytes"

// Per-page suffix bounds: a 16-byte min/max pair over the bound regions of
// every version suffix reachable through the page, maintained
// conservatively — widened on mutation, never narrowed in place, recomputed
// exactly on page rebuild. The aggregation is structural: raw suffix bytes,
// never interpreted. A key shorter than the declared width carries no
// suffix (a bare prefix) and does not contribute.

const boundLen = 8

// suffixBoundsOff is where the pair lives when the tree declares a suffix.
const suffixBoundsOff = headerSize

// boundRegion extracts key's bound region — the suffix's leading
// min(W, 8) bytes, left-aligned and zero-padded to 8 bytes — into dst.
// ok is false when the key carries no suffix.
func boundRegion(c *Config, key []byte, dst *[boundLen]byte) (ok bool) {
	w := c.SuffixWidth
	if w == 0 || len(key) < w {
		return false
	}
	*dst = [boundLen]byte{}
	copy(dst[:], key[len(key)-w:])
	return true
}

// resetSuffixBounds writes the empty interval: min above every region,
// max below every region.
func resetSuffixBounds(p []byte) {
	for i := range boundLen {
		p[suffixBoundsOff+i] = 0xff
		p[suffixBoundsOff+boundLen+i] = 0x00
	}
}

// widenSuffixBounds folds one bound region into the stored pair.
func widenSuffixBounds(p []byte, reg *[boundLen]byte) {
	mn := p[suffixBoundsOff : suffixBoundsOff+boundLen]
	mx := p[suffixBoundsOff+boundLen : suffixBoundsOff+2*boundLen]
	if lessBytes(reg[:], mn) {
		copy(mn, reg[:])
	}
	if lessBytes(mx, reg[:]) {
		copy(mx, reg[:])
	}
}

// widenSuffixBoundsKey widens by key's region, if it has one.
func widenSuffixBoundsKey(c *Config, p []byte, key []byte) {
	if c.SuffixWidth == 0 {
		return
	}
	var reg [boundLen]byte
	if boundRegion(c, key, &reg) {
		widenSuffixBounds(p, &reg)
	}
}

// SuffixBounds returns the stored pair. Valid only for trees with a
// declared suffix.
func SuffixBounds(c *Config, p []byte) (mn, mx [boundLen]byte) {
	copy(mn[:], p[suffixBoundsOff:])
	copy(mx[:], p[suffixBoundsOff+boundLen:])
	return mn, mx
}

func lessBytes(a, b []byte) bool {
	for i := range a {
		if a[i] != b[i] {
			return a[i] < b[i]
		}
	}
	return false
}

// WidenSuffixBoundsKey widens page p's bounds with key's suffix region;
// a key without a suffix contributes nothing. The tree tier calls this
// on every branch of a write descent — interior maintenance rides the
// copy-on-write path rewrite.
func WidenSuffixBoundsKey(c *Config, p []byte, key []byte) {
	widenSuffixBoundsKey(c, p, key)
}

// WidenSuffixBoundsPair widens page p's bounds with a child's [mn, mx]
// pair. An empty-interval child (min all-FF, max all-00) contributes
// nothing by construction.
func WidenSuffixBoundsPair(c *Config, p []byte, mn, mx [boundLen]byte) {
	pmn := p[suffixBoundsOff : suffixBoundsOff+boundLen]
	pmx := p[suffixBoundsOff+boundLen : suffixBoundsOff+2*boundLen]
	if bytes.Compare(mn[:], pmn) < 0 {
		copy(pmn, mn[:])
	}
	if bytes.Compare(mx[:], pmx) > 0 {
		copy(pmx, mx[:])
	}
}
