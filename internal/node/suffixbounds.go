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
	return boundPrefixU64(key[len(key)-w:]), true
}

// boundPrefixU64 packs the leading min(len(s), 8) bytes of s into a big-endian
// 64-bit word, zero-padded on the right when len(s) < 8.
func boundPrefixU64(s []byte) uint64 {
	if len(s) >= boundLen {
		return binary.BigEndian.Uint64(s)
	}
	var reg [boundLen]byte
	copy(reg[:], s)
	return binary.BigEndian.Uint64(reg[:])
}

const errOvfSuffixTail StructError = "overflow key extent shorter than suffix bound region"

// widenSuffixBoundsEntry widens page's suffix bounds with e's suffix region.
// For a resident-truncated overflow key (len(e.Key) < int(e.KeyExt.Len)):
//   - when KeyExt.Len < SuffixWidth, the full key carries no suffix (no-op);
//   - when the leading min(SuffixWidth, 8) suffix bytes lie wholly inside
//     resident e.Key, they widen page directly without extent I/O;
//   - otherwise page widens conservatively to [0, ^0] until
//     RecomputeSuffixBounds resolves the extent tail.
func widenSuffixBoundsEntry(c *Config, page []byte, e Entry) {
	w := c.SuffixWidth
	if w <= 0 {
		return
	}
	if e.KeyExt == nil {
		widenSuffixBoundsKey(c, page, e.Key)
		return
	}
	r, l := len(e.Key), int(e.KeyExt.Len)
	if l < w {
		return
	}
	if r >= l {
		widenSuffixBoundsKey(c, page, e.Key[:l])
		return
	}
	s := l - w
	b := min(w, boundLen)
	if s+b <= r {
		widenSuffixBoundsU64(page, boundPrefixU64(e.Key[s:s+b]))
		return
	}
	widenSuffixBoundsFull(page)
}

func entryNeedsTailBounds(w int, e Entry) bool {
	if e.KeyExt == nil {
		return false
	}
	r, l := len(e.Key), int(e.KeyExt.Len)
	if r >= l || l < w {
		return false
	}
	return (l-w)+min(w, boundLen) > r
}

// RecomputeSuffixBounds recomputes page's [12:28] suffix bounds tightly across
// es, reading overflow key tails via kt only when at least one entry's bound
// region extends past its resident key slice into KeyExt. On inline,
// unversioned, ValExt-only, full-key, or resident-suffix leaves it exits
// without extent I/O; when kt is nil it preserves Build's conservative bounds.
// Any error from kt (or a tail shorter than the referenced suffix region)
// aborts before overwriting page[12:28].
func RecomputeSuffixBounds(c *Config, page []byte, es []Entry, kt KeyTail) error {
	w := c.SuffixWidth
	if w <= 0 || len(page) < suffixBoundsOff+2*boundLen || ExtentCount(page) == 0 {
		return nil
	}
	hasTail := false
	for i := range es {
		if entryNeedsTailBounds(w, es[i]) {
			hasTail = true
			break
		}
	}
	if !hasTail || kt == nil {
		return nil
	}
	b := min(w, boundLen)
	mn, mx := ^uint64(0), uint64(0)
	for i := range es {
		e := es[i]
		if e.KeyExt == nil {
			if rv, ok := boundRegionU64(w, e.Key); ok {
				mn, mx = min(mn, rv), max(mx, rv)
			}
			continue
		}
		r, l := len(e.Key), int(e.KeyExt.Len)
		if l < w {
			continue
		}
		if r >= l {
			if rv, ok := boundRegionU64(w, e.Key[:l]); ok {
				mn, mx = min(mn, rv), max(mx, rv)
			}
			continue
		}
		s := l - w
		if s+b <= r {
			rv := boundPrefixU64(e.Key[s : s+b])
			mn, mx = min(mn, rv), max(mx, rv)
			continue
		}
		tail, err := kt(*e.KeyExt)
		if err != nil {
			return err
		}
		need := s + b - r
		if len(tail) < need {
			return errOvfSuffixTail
		}
		var rv uint64
		if s < r {
			var reg [boundLen]byte
			n := copy(reg[:], e.Key[s:r])
			copy(reg[n:b], tail[:b-n])
			rv = binary.BigEndian.Uint64(reg[:])
		} else {
			tOff := s - r
			rv = boundPrefixU64(tail[tOff : tOff+b])
		}
		mn, mx = min(mn, rv), max(mx, rv)
	}
	binary.BigEndian.PutUint64(page[suffixBoundsOff:suffixBoundsOff+boundLen], mn)
	binary.BigEndian.PutUint64(page[suffixBoundsOff+boundLen:suffixBoundsOff+2*boundLen], mx)
	return nil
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
