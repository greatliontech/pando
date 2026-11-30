package node

import "encoding/binary"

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

// boundRegionU64 extracts key's bound region directly into a big-endian
// 64-bit word without intermediate byte-slice comparisons.
func boundRegionU64(w int, key []byte) (uint64, bool) {
	if w == 0 || len(key) < w {
		return 0, false
	}
	s := key[len(key)-w:]
	if w >= boundLen {
		return binary.BigEndian.Uint64(s), true
	}
	var reg [boundLen]byte
	copy(reg[:], s)
	return binary.BigEndian.Uint64(reg[:]), true
}

// resetSuffixBounds writes the empty interval: min above every region,
// max below every region.
func resetSuffixBounds(p []byte) {
	_ = p[suffixBoundsOff+2*boundLen-1]
	binary.BigEndian.PutUint64(p[suffixBoundsOff:suffixBoundsOff+boundLen], ^uint64(0))
	binary.BigEndian.PutUint64(p[suffixBoundsOff+boundLen:suffixBoundsOff+2*boundLen], 0)
}

// widenSuffixBoundsFull widens p's bounds to the entire [0, ^0] space.
func widenSuffixBoundsFull(p []byte) {
	_ = p[suffixBoundsOff+2*boundLen-1]
	binary.BigEndian.PutUint64(p[suffixBoundsOff:suffixBoundsOff+boundLen], 0)
	binary.BigEndian.PutUint64(p[suffixBoundsOff+boundLen:suffixBoundsOff+2*boundLen], ^uint64(0))
}

// widenSuffixBoundsU64 folds one big-endian bound region into the stored pair.
func widenSuffixBoundsU64(p []byte, rv uint64) {
	_ = p[suffixBoundsOff+2*boundLen-1]
	if rv < binary.BigEndian.Uint64(p[suffixBoundsOff:suffixBoundsOff+boundLen]) {
		binary.BigEndian.PutUint64(p[suffixBoundsOff:suffixBoundsOff+boundLen], rv)
	}
	if rv > binary.BigEndian.Uint64(p[suffixBoundsOff+boundLen:suffixBoundsOff+2*boundLen]) {
		binary.BigEndian.PutUint64(p[suffixBoundsOff+boundLen:suffixBoundsOff+2*boundLen], rv)
	}
}

// widenSuffixBoundsKey widens by key's region, if it has one.
func widenSuffixBoundsKey(c *Config, p []byte, key []byte) {
	if rv, ok := boundRegionU64(c.SuffixWidth, key); ok {
		widenSuffixBoundsU64(p, rv)
	}
}

// SuffixBounds returns the stored pair. Valid only for trees with a
// declared suffix.
func SuffixBounds(c *Config, p []byte) (mn, mx [boundLen]byte) {
	copy(mn[:], p[suffixBoundsOff:])
	copy(mx[:], p[suffixBoundsOff+boundLen:])
	return mn, mx
}

// SuffixBoundsU64 returns the stored [min, max] bound regions as big-endian
// 64-bit words. When SuffixWidth == 0 or page is shorter than the suffix
// bounds header, it returns the empty interval (^uint64(0), 0).
func SuffixBoundsU64(c *Config, page []byte) (mn, mx uint64) {
	if c.SuffixWidth == 0 || len(page) < suffixBoundsOff+2*boundLen {
		return ^uint64(0), 0
	}
	_ = page[suffixBoundsOff+2*boundLen-1]
	return binary.BigEndian.Uint64(page[suffixBoundsOff : suffixBoundsOff+boundLen]),
		binary.BigEndian.Uint64(page[suffixBoundsOff+boundLen : suffixBoundsOff+2*boundLen])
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
	_ = p[suffixBoundsOff+2*boundLen-1]
	if mnv := binary.BigEndian.Uint64(mn[:]); mnv < binary.BigEndian.Uint64(p[suffixBoundsOff:suffixBoundsOff+boundLen]) {
		binary.BigEndian.PutUint64(p[suffixBoundsOff:suffixBoundsOff+boundLen], mnv)
	}
	if mxv := binary.BigEndian.Uint64(mx[:]); mxv > binary.BigEndian.Uint64(p[suffixBoundsOff+boundLen:suffixBoundsOff+2*boundLen]) {
		binary.BigEndian.PutUint64(p[suffixBoundsOff+boundLen:suffixBoundsOff+2*boundLen], mxv)
	}
}
