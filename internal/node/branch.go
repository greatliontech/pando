package node

import "bytes"

// Branch economics differ from leaves: fanout compounds into tree depth,
// the per-entry "value" is a fixed 8-byte child pointer, and stored keys
// are minimized separators (short), so fixed per-cell overhead dominates
// density.
//
// Branch pages share the common 12-byte node header with these slot
// meanings: [4:6] PrefixLen (the page-wide shared prefix length; leaves
// use the slot for the restart count) and [8:10] CellTop (plain branch
// only: the lowest cell offset; leaves use the slot for VBase). The
// 8-byte below-first-separator child pointer sits immediately after the
// header (and the suffix-bounds pair, when declared); content follows it.
//
// Suffix bounds on branch pages cover entries reachable through children,
// which a byte-pure page operation cannot see — the tree tier maintains
// them via SetSuffixBounds during copy-on-write path rewrites. Build
// resets the pair to the empty interval; a consumer must not consult
// branch bounds the tree has not yet maintained.

// PageID names a page. The zero value is never a valid page.
type PageID uint64

// Sep is one separator and the child covering keys >= it (up to the next
// separator). A non-nil KeyExt marks an overflow separator: Key holds the
// full separator on the build path; on-page cells store the resident
// portion (prefix end to T) plus the 12-byte reference, marked in bit 15
// of the directory record.
type Sep struct {
	Key    []byte
	Ptr    PageID
	KeyExt *KeyExtentRef
}

// ovfMark is the overflow marker: bit 15 of a branch directory record.
const ovfMark = 0x8000

// Branch is the branch half of the node algebra. It grows with the
// algebra; every operation works on one page's bytes and nothing else.
type Branch interface {
	// Type is the layout's page type byte.
	Type() byte
	// Build encodes as many of ps as fit and returns how many it
	// consumed. ps is sorted and unique; ptr0 is the child for keys
	// below the first separator.
	Build(c *Config, page []byte, ps []Sep, ptr0 PageID) int
	// Descend returns the child covering key: the pointer of the last
	// separator <= key, or ptr0 when key precedes them all. tc resolves
	// ties through overflow separators' resident bytes.
	Descend(c *Config, page []byte, key []byte, tc TailCompare) PageID
	// InsertSep splices s in; false (page unchanged) when it does not
	// fit, s.Key falls outside the page prefix's key space, or the
	// layout routes overflow separators through Build instead (the
	// segregated layout refuses splices touching marked cells — the
	// tree rebuilds the page, its ordinary fallback). s.Key must be
	// absent. The page must have been initialized by this layout's
	// Build — a zeroed page or another layout's page is refused (branch
	// pages are always born from Build; there is no first-insert
	// initialization, unlike leaves).
	InsertSep(c *Config, page []byte, s Sep, tc TailCompare) bool
	// DeleteSep removes the separator equal to key, returning the extent
	// references the removal unreferences (a marked cell's key extent) —
	// the caller routes them to Retire. ok is false when absent, when
	// the page was not initialized by this layout's Build, or under the
	// segregated layout's marked-cell refusal.
	DeleteSep(c *Config, page []byte, key []byte, tc TailCompare) (freed []ExtentRef, ok bool)
}

// Branch header slots (see the header comment in node.go for the common
// layout).

func pagePrefix(p []byte) int       { return int(le.Uint16(p[4:])) }
func putPagePrefix(p []byte, v int) { le.PutUint16(p[4:], uint16(v)) }
func cellTop(p []byte) int          { return int(le.Uint16(p[8:])) }
func putCellTop(p []byte, v int)    { le.PutUint16(p[8:], uint16(v)) }

// ptr0Off is the byte offset of the below-first-separator child pointer.
func ptr0Off(c *Config) int { return c.contentStart() }

func ptr0(c *Config, p []byte) PageID { return PageID(le.Uint64(p[ptr0Off(c):])) }

func putPtr0(c *Config, p []byte, v PageID) { le.PutUint64(p[ptr0Off(c):], uint64(v)) }

// branchStart is the first content byte of a branch page: past the header,
// the optional suffix-bounds pair, and the ptr0 field.
func branchStart(c *Config) int { return c.contentStart() + 8 }

// putBranchHeader writes the shared branch header fields.
func putBranchHeader(c *Config, p []byte, t byte, count, dataEnd, prefixLen int, p0 PageID) {
	putPageType(p, t)
	le.PutUint16(p[2:], uint16(count))
	le.PutUint16(p[6:], uint16(dataEnd))
	putPagePrefix(p, prefixLen)
	putPtr0(c, p, p0)
}

// SetSuffixBounds stores the pair on a page whose bounds the caller — the
// tree tier, aggregating over children — has computed. Valid only for
// trees with a declared suffix.
func SetSuffixBounds(c *Config, p []byte, mn, mx [boundLen]byte) {
	copy(p[suffixBoundsOff:], mn[:])
	copy(p[suffixBoundsOff+boundLen:], mx[:])
}

// gatePrefix routes key against the page-wide prefix region: cmp < 0
// means every separator exceeds key (ptr0 side), cmp > 0 means key
// exceeds every separator (last child), cmp == 0 means binary-search the
// suffixes with key[len(prefix):].
func gatePrefix(key, prefix []byte) int {
	n := min(len(key), len(prefix))
	if c := bytes.Compare(key[:n], prefix[:n]); c != 0 {
		return c
	}
	if len(key) < len(prefix) {
		return -1 // key is a strict prefix of the shared prefix: below all
	}
	return 0
}

// sharedPrefix is the byte prefix common to the first n sorted separators.
func sharedPrefix(ps []Sep, n int) int {
	if n < 2 {
		return 0
	}
	return lcp(ps[0].Key, ps[n-1].Key)
}
