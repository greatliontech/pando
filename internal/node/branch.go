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

// UnitID names one allocation unit; a node frame's id is its first
// unit's. The zero value is never a valid id.
type UnitID uint64

// Sep is one separator and the child covering keys >= it (up to the next
// separator). A non-nil KeyExt marks an overflow separator: Key holds the
// full separator on the build path; on-page cells store the resident
// portion (prefix end to T) plus the 12-byte reference, marked in bit 15
// of the directory record.
type Sep struct {
	Key    []byte
	Ptr    UnitID
	KeyExt *KeyExtentRef
}

// ovfMark is the overflow marker: bit 15 of a branch directory record.
const ovfMark = 0x8000

// branch is the package-internal twin of the tree tier's Branch
// interface — the contract's one owner is its consumer (package tree);
// this unexported set exists only so the package's helpers and tests
// can range over the layouts. Method docs live with the concrete
// layouts and the tree-side declaration. All three branch layouts,
// the buffered one included, satisfy the full set.
type branch interface {
	Type() byte
	Build(c *Config, page []byte, ps []Sep, ptr0 UnitID) int
	Descend(c *Config, page []byte, key []byte, tc TailCompare) UnitID
	DescendIdx(c *Config, page []byte, key []byte, tc TailCompare) (int, UnitID)
	Ptr0(c *Config, page []byte) UnitID
	SepCount(c *Config, page []byte) int
	SepAt(c *Config, page []byte, i int, kb *[]byte) Sep
	SetChild(c *Config, page []byte, idx int, child UnitID)
	DecodeAll(c *Config, page []byte, kb *[]byte, sink func(s Sep))
	InsertSep(c *Config, page []byte, s Sep, tc TailCompare) bool
	DeleteSep(c *Config, page []byte, key []byte, tc TailCompare) (freed []ExtentRef, ok bool)
	RemapSepExtents(c *Config, page []byte, remap func(UnitID) (UnitID, bool)) int
	SepExtentRefs(c *Config, page []byte, keyExt func(KeyExtentRef))
	Children(c *Config, page []byte, f func(UnitID))
}

// Branch header slots (see the header comment in node.go for the common
// layout).

func pagePrefix(p []byte) int       { return int(le.Uint16(p[4:])) }
func putPagePrefix(p []byte, v int) { le.PutUint16(p[4:], uint16(v)) }
func cellTop(p []byte) int          { return int(le.Uint16(p[8:])) }
func putCellTop(p []byte, v int)    { le.PutUint16(p[8:], uint16(v)) }

// ptr0Off is the byte offset of the below-first-separator child pointer.
func ptr0Off(c *Config) int { return c.contentStart() }

func ptr0(c *Config, p []byte) UnitID { return UnitID(le.Uint64(p[ptr0Off(c):])) }

func putPtr0(c *Config, p []byte, v UnitID) { le.PutUint64(p[ptr0Off(c):], uint64(v)) }

// branchStart is the first content byte of a branch page: past the header,
// the optional suffix-bounds pair, and the ptr0 field.
func branchStart(c *Config) int { return c.contentStart() + 8 }

// putBranchHeader writes the shared branch header fields.
func putBranchHeader(c *Config, p []byte, t byte, count, dataEnd, prefixLen int, p0 UnitID) {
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
