package node

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"math/bits"
	"unsafe"

	"github.com/zeebo/xxh3"
)

// VerdictError is an immutable format/corruption sentinel supporting
// hierarchical errors.Is unwrapping (ErrDigest and ErrStructure unwrap to ErrCorrupt).
type VerdictError string

func (e VerdictError) Error() string { return string(e) }

func (e VerdictError) Unwrap() error {
	switch e {
	case ErrDigest, ErrStructure:
		return ErrCorrupt
	default:
		return nil
	}
}

// DigestError is an immutable digest-mismatch sentinel carrying a component
// label while unwrapping to ErrDigest (and transitively ErrCorrupt).
type DigestError string

func (e DigestError) Error() string {
	return "pando: corrupt: stored digest mismatch: " + string(e)
}
func (DigestError) Unwrap() error { return ErrDigest }

// StructError is an immutable structural-corruption sentinel carrying a
// detail message while unwrapping to ErrStructure (and transitively ErrCorrupt).
type StructError string

func (e StructError) Error() string {
	return "pando: corrupt: malformed structure: " + string(e)
}
func (StructError) Unwrap() error { return ErrStructure }

// The corruption verdicts, at the format tier so every tier above
// wraps the same values: ErrCorrupt is the one answer a reader gives
// for a page or record it cannot trust, and beneath it ErrDigest (a
// stored digest or AEAD authentication tag did not match the bytes —
// the medium changed them) and ErrStructure (the bytes are not a
// well-formed page, record or file: the format violated, or an
// invariant the engine's own structure should have upheld failed) say
// which; every verdict wraps one of the two, and errors.Is reaches all
// three.
const (
	ErrCorrupt   VerdictError = "pando: corrupt"
	ErrDigest    VerdictError = "pando: corrupt: stored digest mismatch"
	ErrStructure VerdictError = "pando: corrupt: malformed structure"
)

// Overflow-extent head page layout (wire, pinned in the file-format
// spec's overflow requirements):
//
//	[0]     Type u8      0x06
//	[1:8]   reserved     zero
//	[8:16]  RunDigest u64  XXH3-64 over the extent bytes; zero when
//	                       checksums are disabled or store is encrypted
//	[16:24] Len u64        the extent's byte length, cross-checked
//	                       against the referencing entry
//	[24:64] BodyAuth       BodyNonce[24] || BodyTag[16] when store is
//	                       encrypted; zero otherwise
//	rest    reserved to the trailing page digest or 40-byte AEAD trailer
//
// The content lives entirely in the follower pages: the one-slice
// value contract requires the extent bytes contiguous, and the head's
// own trailing page digest would otherwise punch a hole through them.
// The head is a normal digest-carrying page; the followers carry
// nothing but content. The two fields past the header are read by
// the tree's extent code and the pager's scrub from here.
const (
	ExtentRunDigestOff = 8
	ExtentLenOff       = 16
	// ExtentBodyAuthOff is the 40-byte follower (BodyNonce[24] || BodyTag[16])
	// offset inside an encrypted 0x06 overflow head page (REQ-format-overflow-head).
	ExtentBodyAuthOff = 24
)

// ExtentRunDigest and ExtentLen read an overflow head's two fields.
func ExtentRunDigest(head []byte) uint64 { return le.Uint64(head[ExtentRunDigestOff:]) }
func ExtentLen(head []byte) uint64       { return le.Uint64(head[ExtentLenOff:]) }

// OverflowHeadReservedOK reports whether an already type-checked 0x06
// overflow head page carries zero in Reserved[1:8] (REQ-format-overflow-head).
func OverflowHeadReservedOK(head []byte) bool {
	return len(head) >= 8 && le.Uint64(head[0:8]) == PageOverflowHead
}

// ErrExtentRunDigest is the canonical digest-mismatch verdict for an overflow
// run's follower body (shared by XXH3 run digests and encrypted follower AEAD).
const ErrExtentRunDigest DigestError = "extent run"

// VerifyRunDigest checks an extent run's content against the digest
// its head stores: the one check the reader and the scrub share, so
// they agree on the verdict's kind — a mismatch is the medium's.
func VerifyRunDigest(head, content []byte) error {
	if xxh3.Hash(content) != ExtentRunDigest(head) {
		return ErrExtentRunDigest
	}
	return nil
}

// Page type bytes. The first byte of every node and overflow head page
// identifies the page's type and layout variant; a reader rejects a page
// whose type byte it does not recognize.
const (
	PageLeafInterleaved = 0x01
	PageLeafSegregated  = 0x02
	PageBranchPlain     = 0x03
	PageBranchSegBase   = 0x04
	PageBranchSegBuffer = 0x05
	PageOverflowHead    = 0x06
	PageBufferSidecar   = 0x07
)

const (
	// UnitSize is the store's fixed 4096-byte allocation unit.
	UnitSize = 4096

	// MaxPageSize is the 64 KiB structural u16 offset cap on node frames.
	MaxPageSize = 65536

	// digestSize is the per-page XXH3-64 reserve when checksums are enabled.
	digestSize = 8

	// aeadTrailerSize is the per-frame XAES-256-GCM trailer reserve (Tag[16] || Nonce[24])
	// when store-level encryption is enabled.
	aeadTrailerSize = 40

	// headerSize is the fixed 12-byte header on node and sidecar frames
	// (0x01..0x05, 0x07). Sidecars (0x07) store 0 across [1:12] (run
	// count and byte length live in the run trailer):
	//
	//	[0]     Type     u8
	//	[1]     Flags    u8   (0x05 pages: bit 0 = fence present,
	//	                       bit 1 = sidecar linked, bit 2 = fence armed,
	//	                       bit 3 = subtree buffered; all other types: 0)
	//	[2:4]   Count    u16  (0x07: 0)
	//	[4:6]   leaves: Restarts u16 | 0x04/0x05 branches: PrefixLen u16 | 0x03/0x07: 0
	//	[6:8]   DataEnd  u16  (0x07: 0)
	//	[8:10]  0x02 leaf: VBase u16 (0 when empty) | 0x03 branch: CellTop u16 (0 when empty) | others: 0
	//	[10:12] leaves: ExtentCount u16 | branches/sidecars: 0 u16
	headerSize = 12

	// suffixBoundsSize is the per-page min/max pair over the bound regions
	// of the resident version suffixes, present only when the tree declares
	// a version suffix. Each bound is the suffix's leading min(W, 8) bytes,
	// left-aligned and zero-padded to 8 bytes.
	suffixBoundsSize = 16

	// restartSize is one restart-table record: Offset u16 | Count u8 | pad u8.
	restartSize = 4

	// head4Size is the 4-byte little-endian u32 post-prefix key head stored per
	// separator on segregated branches (0x04) and per restart group on
	// segregated leaves (0x02).
	head4Size = 4

	// segPrefixLenSize is the trailing u16 PrefixLen stored at [contentEnd-2:contentEnd]
	// on segregated leaves (0x02).
	segPrefixLenSize = 2

	// segRestartEntrySize is the combined per-restart trailer cost on segregated
	// leaves (0x02): 4B RestartMeta + 4B RestartHeads.
	segRestartEntrySize = restartSize + head4Size

	// MaxGroupEntries is the u8 entry-count wire bound of one restart group
	// (REQ-format-restart-table).
	MaxGroupEntries = 255
)

var (
	le = binary.LittleEndian
	be = binary.BigEndian
)

// head4 packs the leading up to 4 bytes of b into a uint32 in big-endian byte
// significance, right-padded with zero bytes. For any two byte slices a and b:
//   - head4(a) < head4(b) implies bytes.Compare(a, b) < 0
//   - head4(a) > head4(b) implies bytes.Compare(a, b) > 0
//
// Only head4(a) == head4(b) requires full byte comparison.
func head4(b []byte) uint32 {
	if len(b) >= 4 {
		return be.Uint32(b)
	}
	switch len(b) {
	case 1:
		return uint32(b[0]) << 24
	case 2:
		return uint32(b[0])<<24 | uint32(b[1])<<16
	case 3:
		return uint32(b[0])<<24 | uint32(b[1])<<16 | uint32(b[2])<<8
	default:
		return 0
	}
}

func putHead4(dst, b []byte) {
	le.PutUint32(dst, head4(b))
}

func getHead4(src []byte) uint32 {
	return le.Uint32(src)
}

func getHead4At(heads []byte, idx int) uint32 {
	return le.Uint32(heads[idx*4 : idx*4+4])
}

// lowerBoundHead4 returns the smallest index i in [0, len(heads)/4) with
// head[i] >= pt, or len(heads)/4 if all heads are < pt. Marked noinline so
// the hot binary-search loop runs frameless in registers without spilling
// the caller's page-directory state on every iteration.
//
//go:noinline
func lowerBoundHead4(heads []byte, pt uint32) int {
	lo, hi := 0, len(heads)>>2
	for lo < hi {
		m := (lo + hi) >> 1
		if le.Uint32(heads[m*4:m*4+4]) < pt {
			lo = m + 1
		} else {
			hi = m
		}
	}
	return lo
}

// upperBoundHead4 returns the smallest index i in [0, len(heads)/4) with
// head[i] > pt, or len(heads)/4 if all heads are <= pt.
//
//go:noinline
func upperBoundHead4(heads []byte, pt uint32) int {
	lo, hi := 0, len(heads)>>2
	for lo < hi {
		m := (lo + hi) >> 1
		if le.Uint32(heads[m*4:m*4+4]) <= pt {
			lo = m + 1
		} else {
			hi = m
		}
	}
	return lo
}

// Config carries the per-tree facts every page operation needs. It is
// plain data: one value per open tree, shared read-only across operations.
type Config struct {
	PageSize    int // node frame size in bytes: UnitSize x 2^NodeSizeExp, power of two in [4096, 65536]
	GroupTarget int // restart-group size target; on-disk counts make it freely tunable
	SuffixWidth int // declared version-suffix width W; 0 = no suffix
	InlineT     int // inline threshold T; 0 = DeriveInlineT's maximum
	// LeafType and BranchType are the tree's declared layouts' page type
	// bytes, from which the inline threshold derives
	// (REQ-format-inline-threshold); the tree tier stamps them from the
	// layouts it runs. Zero, or a byte naming no layout, leaves that side
	// undeclared, and the derivation then covers every layout of the side
	// — the conservative threshold.
	LeafType      byte
	BranchType    byte
	Checksums     bool   // page digests enabled: the last 8 page bytes are reserved
	Encrypted     bool   // XAES-256-GCM enabled: the last 40 page bytes are reserved
	BufferFence   bool   // buffered branches carry the key-prefix fence band
	BufferReserve uint16 // target free gap in bytes when packing buffered branches

	// Flush-policy carriers: per-tree runtime policy rides the shared
	// config so one path (the registry record) configures every tier.
	// The tree tier owns the chain bound and drain choice.
	SpillDepth   int  // sidecar chain bound in [0, MaxSpillDepth]: 0 = no sidecar; k = full in-page runs spill into a chain of at most k pages before a drain is forced
	DrainFullest bool // enqueue tries the fullest child band first when unlinked
}

// inlineT resolves the effective threshold.
func (c *Config) inlineT() int {
	if c.InlineT > 0 {
		return c.InlineT
	}
	return DeriveInlineT(c)
}

// InlineThreshold is the effective inline threshold T — the single
// source for the resident/extent cut: the tree tier's cut and the
// layouts' resident arithmetic must be the same T, so both read it
// here.
func (c *Config) InlineThreshold() int { return c.inlineT() }

// FrameUnits is the node frame's length in 4 KiB allocation units.
func (c *Config) FrameUnits() int {
	return c.PageSize / UnitSize
}

// Validate reports the first violated constraint on c.
func (c *Config) Validate() error {
	if c.PageSize < UnitSize || c.PageSize > MaxPageSize || bits.OnesCount(uint(c.PageSize)) != 1 {
		return fmt.Errorf("node: page size %d not a power of two in [4KiB, 64KiB]", c.PageSize)
	}
	if c.GroupTarget < 1 || c.GroupTarget > 255 {
		return fmt.Errorf("node: group target %d outside [1, 255]", c.GroupTarget)
	}
	if c.SuffixWidth < 0 {
		return fmt.Errorf("node: negative suffix width %d", c.SuffixWidth)
	}
	if c.SpillDepth < 0 || c.SpillDepth > MaxSpillDepth {
		return fmt.Errorf("node: spill depth %d outside [0, %d]", c.SpillDepth, MaxSpillDepth)
	}
	if c.InlineT < 0 || (c.InlineT > 0 && c.InlineT < head4Size) {
		return fmt.Errorf("node: inline threshold %d outside [0] or [%d, %d]", c.InlineT, head4Size, DeriveInlineT(c))
	}
	if max := DeriveInlineT(c); c.InlineT > max {
		return fmt.Errorf("node: inline threshold %d exceeds the geometry's maximum %d", c.InlineT, max)
	}
	return nil
}

// contentEnd is the first byte past usable page content: the AEAD
// trailer reserve (when encrypted) or digest reserve (when checksums
// are enabled) is excluded. The restart table packs backward from here.
func (c *Config) contentEnd() int {
	if c.Encrypted {
		return c.PageSize - aeadTrailerSize
	}
	if c.Checksums {
		return c.PageSize - digestSize
	}
	return c.PageSize
}

// contentStart is the first byte of entry data: the fixed header plus the
// suffix-bounds pair when the tree declares a version suffix.
func (c *Config) contentStart() int {
	if c.SuffixWidth > 0 {
		return headerSize + suffixBoundsSize
	}
	return headerSize
}

// Entry flag bits (byte 0 of every leaf entry).
const (
	entryRestart = 0x01 // restart form (full key) vs delta form
	entryValExt  = 0x02 // value lives in an extent; the 16-byte reference stands in
	entryKeyExt  = 0x04 // key overflows: resident first T bytes + 12-byte reference
)

func validRestartFlags(flags byte) bool {
	return (flags^entryRestart)&^(entryKeyExt|entryValExt) == 0
}

func validDeltaFlags(dflags byte) bool {
	return dflags&^entryValExt == 0
}

// MaxExtentBytes is the largest payload byte length whose 1 + followers
// 4 KiB unit count fits in int without overflow.
const MaxExtentBytes = uint64(math.MaxInt/UnitSize-1) * UnitSize

// ExtentFollowers returns the 4 KiB follower-unit count for content payload
// bytes and whether 1 + followers fits in int without overflow.
func ExtentFollowers(content uint64) (int, bool) {
	if content == 0 {
		return 0, true
	}
	if content > MaxExtentBytes {
		return 0, false
	}
	return int(1 + (content-1)/UnitSize), true
}

// ExtentRunUnits is an extent run's total 4 KiB unit count — the head
// plus content followers — for content bytes of payload. The one
// canonical copy of the run geometry: reachability accounting, scrub
// cross-checks, and relocation budgets all divide by it. Overflowing
// untrusted lengths clamp to math.MaxInt/UnitSize so every readable-bounds
// and scrub check refuses them instead of wrapping to 1.
func ExtentRunUnits(content uint64) int {
	followers, ok := ExtentFollowers(content)
	if !ok {
		return math.MaxInt / UnitSize
	}
	return 1 + followers
}

// ExtentRef names a value extent: 16 bytes on the wire, ExtPage u64 and
// TotalLen u64 — value refs never sit in a search path, so the width is
// free and no cap is forced on value size.
type ExtentRef struct {
	Page UnitID
	Len  uint64
}

// KeyExtentRef names a key extent: 12 bytes on the wire, ExtPage u64 and
// TotalLen u32 (the full key's length) — keys beyond 4 GiB are outside
// any consumer's space, and the narrower field matters in search paths.
type KeyExtentRef struct {
	Page UnitID
	Len  uint32
}

// freedFromKeyExt converts a key-extent reference into the retire-facing
// form: the extent's page and its byte length (the key's bytes past the
// resident cut).
func freedFromKeyExt(c *Config, ke KeyExtentRef) ExtentRef {
	it := uint64(c.inlineT())
	if uint64(ke.Len) <= it {
		// Malformed — no tail exists. Validate refuses such a
		// reference before any writer reaches it; this keeps the
		// subtraction from wrapping should one ever be reached.
		return ExtentRef{Page: ke.Page, Len: 0}
	}
	return ExtentRef{Page: ke.Page, Len: uint64(ke.Len) - it}
}

// TailCompare resolves a comparison that ties through an overflow key's
// resident bytes: it compares the extent remainder named by ref against
// keyTail (the probe key's bytes past the resident cut) and reports the
// usual sign. Injected by the tree tier; the node tier never reads other
// pages.
type TailCompare func(ref KeyExtentRef, keyTail []byte) int

// KeyTail returns an overflow key's extent bytes past the resident cut.
// Injected by the tree tier via Scratch.KeyTail and RecomputeSuffixBounds
// so Config values remain comparable.
type KeyTail func(ref KeyExtentRef) ([]byte, error)

// Entry is one key/value pair. Keys are unique and sorted where a slice
// of entries feeds a builder. A non-nil KeyExt means Key holds exactly
// the resident first T bytes and the remainder lives in the extent; a
// non-nil ValExt means the value lives in an extent and Val is unused.
type Entry struct {
	Key, Val []byte
	KeyExt   *KeyExtentRef
	ValExt   *ExtentRef
}

const (
	valExtSize = 16
	keyExtSize = 12
)

// residentLen is the on-page key length: the full key, or the resident
// cut for overflow keys.
func residentLen(c *Config, e Entry) int {
	if e.KeyExt != nil {
		return min(len(e.Key), c.inlineT())
	}
	return len(e.Key)
}

// storedValLen is the on-page value-field length.
func storedValLen(e Entry) int {
	if e.ValExt != nil {
		return valExtSize
	}
	return len(e.Val)
}

func putValExt(dst []byte, r ExtentRef) {
	le.PutUint64(dst[0:], uint64(r.Page))
	le.PutUint64(dst[8:], r.Len)
}

func getValExt(src []byte) ExtentRef {
	return ExtentRef{Page: UnitID(le.Uint64(src[0:])), Len: le.Uint64(src[8:])}
}

func putKeyExt(dst []byte, r KeyExtentRef) {
	le.PutUint64(dst[0:], uint64(r.Page))
	le.PutUint32(dst[8:], r.Len)
}

func getKeyExt(src []byte) KeyExtentRef {
	return KeyExtentRef{Page: UnitID(le.Uint64(src[0:])), Len: le.Uint32(src[8:])}
}

// LeafTypes returns the canonical enumeration of leaf page type bytes.
func LeafTypes() [2]byte {
	return [2]byte{PageLeafInterleaved, PageLeafSegregated}
}

// BranchTypes returns the canonical enumeration of branch page type bytes.
func BranchTypes() [3]byte {
	return [3]byte{PageBranchPlain, PageBranchSegBase, PageBranchSegBuffer}
}

// DeriveInlineT computes the inline threshold from the page geometry and
// the declared layouts: the largest T such that every page type the tree
// declares can always hold two entries of worst-case overflow form.
// Worst cases per type (content bytes for two entries plus their table
// records):
//
//	interleaved leaf:  2 x (7 + T + 12 + 16) + 2 x 4
//	segregated leaf:   2 x (5 + T) + 2 x (12 + 16) + 2 x (4 + 4) + 2 (zero shared prefix)
//	plain branch:      2 x (T + 12 + 8) + 2 x 4
//	buffered branch:   2 x (T + 12) + 2 x 8 + 3 x 2                  (zero shared prefix, no SepHeads)
//	segregated branch: 2 x (T + 12) + 2 x 8 + 2 x 4 + 3 x 2          (zero shared prefix)
//
// and the segregated (and buffered) branch's heap additionally stays
// inside its offsets' 15-bit domain (segbHeapMax): 2 x (T + 12) <=
// segbHeapMax, the binding term only above 32 KiB nodes. An undeclared
// side (Config.LeafType or BranchType zero) takes every layout's term.
func DeriveInlineT(c *Config) int {
	t := 1 << 30
	leafUsable := c.contentEnd() - c.contentStart()
	switch c.LeafType {
	case PageLeafInterleaved:
		if v := leafUsable/2 - (7 + 12 + 16 + restartSize); v < t {
			t = v
		}
	default:
		// PageLeafSegregated (and undeclared leaf layouts) bind at 41 bytes per
		// restart entry plus the 2-byte PrefixLen trailer, strictly tighter than
		// PageLeafInterleaved's 39.
		if v := (leafUsable-segPrefixLenSize)/2 - (5 + 12 + 16 + segRestartEntrySize); v < t {
			t = v
		}
	}
	branchUsable := c.contentEnd() - (c.contentStart() + 8)
	switch c.BranchType {
	case PageBranchPlain:
		if v := branchUsable/2 - (12 + 8 + plainDirEntry); v < t {
			t = v
		}
	case PageBranchSegBuffer:
		if v := (branchUsable-2)/2 - (12 + 8 + 2); v < t {
			t = v
		}
		if v := segbHeapMax/2 - keyExtSize; v < t {
			t = v
		}
	default:
		// PageBranchSegBase (and undeclared branch layouts) bind at 26 bytes per
		// entry (12B keyExt + 8B ptr + 4B head + 2B offset) plus the 2-byte
		// sentinel, strictly tighter than PageBranchPlain's 24 and
		// PageBranchSegBuffer's 22+sentinel; segbHeapMax still caps >32 KiB nodes.
		if v := (branchUsable-2)/2 - (12 + 8 + head4Size + 2); v < t {
			t = v
		}
		if v := segbHeapMax/2 - keyExtSize; v < t {
			t = v
		}
	}
	return t
}

// MaxInlineVal returns the largest inline value byte length for a key of keyLen
// bytes under inline threshold inlineT such that the entry's combined inline
// leaf payload (resident key + optional 12-byte keyExt + inline or 16-byte
// valExt) never exceeds inlineT + keyExtSize + valExtSize — the exact per-entry
// budget DeriveInlineT fits twice per leaf (REQ-core-write-completeness).
func MaxInlineVal(inlineT, keyLen int) int {
	keyFootprint := keyLen
	if keyFootprint > inlineT {
		keyFootprint = inlineT + keyExtSize
	}
	return min(inlineT, inlineT+keyExtSize+valExtSize-keyFootprint)
}

// leaf is the package-internal twin of the tree tier's Leaf interface —
// the contract's one owner is its consumer (package tree); this
// unexported set exists only so the package's helpers and tests can
// range over the layouts. Method docs live with the concrete layouts
// and the tree-side declaration.
type leaf interface {
	// Type is the layout's page type byte.
	Type() byte
	// Build encodes as many of es as fit into page and returns how many
	// it consumed. es is sorted and unique, keys full-length; entries
	// with a key extent encode their resident first T bytes.
	Build(c *Config, page []byte, es []Entry) int
	// Fit is Build's dry run: how many of es fit one page, by the same
	// sizing, with no page written. lcps is AdjacentLCPs(es) or nil.
	Fit(c *Config, es []Entry, lcps []int) int
	// Search returns the entry stored under key: an inline value, or a
	// value-extent reference (hasVE true). Slices borrow the page; kb is
	// the caller's key-reconstruction buffer.
	Search(c *Config, page []byte, key []byte, kb *[]byte, tc TailCompare) (val []byte, ve ExtentRef, hasVE bool, ok bool, err error)
	// Insert splices e into sorted position; false (page unchanged) when
	// it does not fit. e.Key must be absent and full-length.
	Insert(c *Config, page []byte, sc *Scratch, e Entry, tc TailCompare) (bool, error)
	// Delete splices the entry under key out, returning the extent
	// references the removal unreferences — the caller routes them to
	// Retire; a dropped reference is a leaked extent. ok is false when
	// the key is absent (freed is then nil).
	Delete(c *Config, page []byte, sc *Scratch, key []byte, tc TailCompare) (freed []ExtentRef, ok bool, err error)
	// DecodeAll walks every entry in order, passing the key and value
	// views plus the extent references (nil for inline entries). Views
	// borrow the page, the shared key buffer, and per-call ref storage:
	// valid only until the next call. Overflow keys surface their
	// resident bytes plus the reference. Plain arguments, not an Entry:
	// the sink runs per entry on the rebuild and scan workhorse, and
	// struct traffic through an escaping parameter measured as a parity
	// regression against the spike.
	DecodeAll(c *Config, page []byte, kb *[]byte, sink func(k, v []byte, ke *KeyExtentRef, ve *ExtentRef)) error
	SeekGroup(c *Config, page []byte, key []byte, tc TailCompare) (int, error)
	DecodeGroup(c *Config, page []byte, j int, kb *[]byte, sink func(k, v []byte, ke *KeyExtentRef, ve *ExtentRef)) error
	VersionRunEnd(c *Config, page []byte, j int, key []byte) (idx int, all bool, err error)
}

// cmpOvf orders a stored overflow key (resident bytes + extent ref)
// against a full probe key. Resolvable from resident bytes alone except
// when the probe extends past an equal resident prefix — the one case
// that reads the extent, via tc.
func cmpOvf(resident []byte, ref KeyExtentRef, probe []byte, tc TailCompare) int {
	n := min(len(resident), len(probe))
	if c := bytes.Compare(resident[:n], probe[:n]); c != 0 {
		return c
	}
	if len(probe) <= len(resident) {
		// The stored key strictly extends the probe (its tail is
		// non-empty by construction): stored > probe.
		return 1
	}
	if tc == nil {
		panic("node: TailCompare required — overflow key comparison ties through resident bytes")
	}
	return tc(ref, probe[len(resident):])
}

// Scratch owns the reusable buffers a splice needs. One Scratch belongs to
// one writer at a time; operations sharing a Scratch must not run
// concurrently.
type Scratch struct {
	key       []byte  // full key of the entry under the cursor
	prev      []byte  // its predecessor's full key
	del       []byte  // saved copy of a key about to be overwritten
	succ      []byte  // saved copy of a successor key
	val       []byte  // saved copy of a value
	uns       []byte  // unshared-bytes assembly
	nb        []byte  // replacement-block assembly
	tmp       []byte  // single-entry encode buffer
	blob      []byte  // rebuild: flattened key/value bytes
	spans     []span  // rebuild: blob offsets per entry
	ents      []Entry // rebuild: entry views over blob
	seps      []Sep   // branch rebuild: separator views over blob
	page      []byte  // rebuild: staging page
	arena     []byte  // spill merge: flattened message bytes
	msgs      []Msg   // merges: the collected runs (arena views on a spill, page views on a merged run)
	merged    []Msg   // merges: the merged order (the spill's rebuild order, the merged run's ping-pong buffer)
	bounds    []int   // merged run: each collected run's end
	sinkOwner *Scratch
	entrySink func(k, v []byte, ke *KeyExtentRef, ve *ExtentRef)
	sepSink   func(d Sep)
	KeyTail   KeyTail
}

func (sc *Scratch) ensureSinks() {
	if sc.sinkOwner != sc {
		sc.sinkOwner = sc
		sc.entrySink = sc.onMergedEntry
		sc.sepSink = sc.onMergedSep
	}
}

func (sc *Scratch) onMergedEntry(k, v []byte, ke *KeyExtentRef, ve *ExtentRef) {
	ko := len(sc.blob)
	sc.blob = append(sc.blob, k...)
	vo := len(sc.blob)
	sc.blob = append(sc.blob, v...)
	sp := span{ko: ko, kl: len(k), vo: vo, vl: len(v)}
	if ke != nil {
		sp.ke, sp.hasKE = *ke, true
	}
	if ve != nil {
		sp.ve, sp.hasVE = *ve, true
	}
	sc.spans = append(sc.spans, sp)
}

func (sc *Scratch) onMergedSep(d Sep) {
	ko := len(sc.blob)
	sc.blob = append(sc.blob, d.Key...)
	sp := span{ko: ko, kl: len(d.Key), ptr: d.Ptr}
	if d.KeyExt != nil {
		sp.ke, sp.hasKE = *d.KeyExt, true
	}
	sc.spans = append(sc.spans, sp)
}

// msgBuf hands out the scratch's collected-runs buffer emptied, with
// room for n messages — the spill's and the merged run's collection.
// Like mergedBuf and boundsBuf, its contents are valid only until the
// scratch's next use: a spill or another merged run.
func (sc *Scratch) msgBuf(n int) []Msg {
	if cap(sc.msgs) < n {
		sc.msgs = make([]Msg, 0, n)
	}
	return sc.msgs[:0]
}

// mergedBuf hands out the scratch's merged-order buffer emptied, with
// room for n messages: the spill's rebuild order, the merged run's
// ping-pong buffer.
func (sc *Scratch) mergedBuf(n int) []Msg {
	if cap(sc.merged) < n {
		sc.merged = make([]Msg, 0, n)
	}
	return sc.merged[:0]
}

// boundsBuf hands out the scratch's run-ends buffer emptied, with
// room for n runs: where each of the merged run's collected runs
// ends.
func (sc *Scratch) boundsBuf(n int) []int {
	if cap(sc.bounds) < n {
		sc.bounds = make([]int, 0, n)
	}
	return sc.bounds[:0]
}

type span struct {
	ko, kl, vo, vl int
	ptr            UnitID // branch decode: the separator's child
	ke             KeyExtentRef
	ve             ExtentRef
	hasKE, hasVE   bool
}

func (sc *Scratch) ensure(c *Config) {
	if cap(sc.tmp) < c.PageSize {
		sc.tmp = make([]byte, c.PageSize)
	}
	sc.tmp = sc.tmp[:cap(sc.tmp)]
}

// ReleasePages scrubs pointer-bearing slice backing arrays so pooled
// trees never retain borrowed page, slab, or caller slices across
// transactions.
func (sc *Scratch) ReleasePages() {
	if cap(sc.ents) > 0 {
		clear(sc.ents[:cap(sc.ents)])
		sc.ents = sc.ents[:0]
	}
	if cap(sc.seps) > 0 {
		clear(sc.seps[:cap(sc.seps)])
		sc.seps = sc.seps[:0]
	}
	if cap(sc.msgs) > 0 {
		clear(sc.msgs[:cap(sc.msgs)])
		sc.msgs = sc.msgs[:0]
	}
	if cap(sc.merged) > 0 {
		clear(sc.merged[:cap(sc.merged)])
		sc.merged = sc.merged[:0]
	}
}

// groupCap is the group size at which an insert re-groups the page. The
// hard wire bound is 255 (Count is u8); staying near the group-size target
// also keeps group scans short. Rebuild cost amortizes: a group must
// absorb ~3x its target in inserts to trigger again.
func groupCap(c *Config) int {
	return min(255, 4*c.GroupTarget)
}

// GroupCap is the largest group an in-place insert may grow: on-disk
// group counts are explicit, so a rebuild may legitimately encode
// groups up to this size when the configured target cannot reproduce
// the density in-place growth reached.
func GroupCap(c *Config) int { return groupCap(c) }

// MergedEntries decodes page's entries into Scratch-backed storage,
// merging e (when non-nil) into sorted position, and returns the entry
// views. The views and their backing are valid until the next operation
// that uses sc; e.Key must be full-length and absent from the page. This
// is the decode half of every rebuild and split: the caller re-encodes
// the result through Build.
func MergedEntries(c *Config, l leaf, page []byte, sc *Scratch, e *Entry, tc TailCompare) ([]Entry, error) {
	ents, _, err := MergedEntriesPos(c, l, page, sc, e, tc)
	return ents, err
}

// MergedEntriesPos is MergedEntries plus the exact slice index where e was
// inserted (-1 when e is nil), avoiding post-merge key comparisons against
// resident-truncated overflow-key entries.
func MergedEntriesPos(c *Config, l leaf, page []byte, sc *Scratch, e *Entry, tc TailCompare) ([]Entry, int, error) {
	if cap(sc.blob) < 2*c.PageSize {
		sc.blob = make([]byte, 0, 2*c.PageSize)
	}
	if cap(sc.spans) < 128 {
		sc.spans = make([]span, 0, 128)
	}
	sc.blob = sc.blob[:0]
	sc.spans = sc.spans[:0]
	sc.ensureSinks()
	err := l.DecodeAll(c, page, &sc.prev, sc.entrySink)
	if err != nil {
		return nil, -1, err
	}
	if need := len(sc.spans) + 1; cap(sc.ents) < need {
		sc.ents = make([]Entry, 0, max(128, need))
	}
	sc.ents = sc.ents[:0]
	insertIdx := -1
	inserted := e == nil
	for i := range sc.spans {
		sp := &sc.spans[i]
		k := sc.blob[sp.ko : sp.ko+sp.kl]
		if !inserted {
			var cmp int
			if sp.hasKE {
				cmp = cmpOvf(k, sp.ke, e.Key, tc)
			} else {
				cmp = bytes.Compare(k, e.Key)
			}
			if cmp > 0 {
				insertIdx = len(sc.ents)
				sc.ents = append(sc.ents, *e)
				inserted = true
			}
		}
		d := Entry{Key: k, Val: sc.blob[sp.vo : sp.vo+sp.vl]}
		if sp.hasKE {
			d.KeyExt = &sp.ke
		}
		if sp.hasVE {
			d.ValExt = &sp.ve
		}
		sc.ents = append(sc.ents, d)
	}
	if !inserted {
		insertIdx = len(sc.ents)
		sc.ents = append(sc.ents, *e)
	}
	return sc.ents, insertIdx, nil
}

// LeafGroupCounts extracts page's per-restart-group entry counts into dst,
// validating that the restart table lies in-page, every group count is
// non-zero, and the group counts sum to pageCount(page).
func LeafGroupCounts(c *Config, page []byte, dst []uint8) ([]uint8, bool) {
	if len(page) < c.PageSize {
		return nil, false
	}
	dst = dst[:0]
	total := 0
	switch pageType(page) {
	case PageLeafSegregated:
		nR, _, lim, _, _, ok := segLeafTable(c, page)
		if !ok {
			return nil, false
		}
		for j := 0; j < nR; j++ {
			cnt := segRestartCnt(page, lim, j)
			if cnt == 0 {
				return nil, false
			}
			total += cnt
			dst = append(dst, uint8(cnt))
		}
	case PageLeafInterleaved:
		nR, _, ok := leafTable(c, page)
		if !ok {
			return nil, false
		}
		for j := 0; j < nR; j++ {
			cnt := restartCnt(c, page, j)
			if cnt == 0 {
				return nil, false
			}
			total += cnt
			dst = append(dst, uint8(cnt))
		}
	default:
		return nil, false
	}
	if total != pageCount(page) {
		return nil, false
	}
	return dst, true
}

// ClipGroupCounts projects per-group entry counts over the contiguous entry
// subrange [start, end) of the original leaf, preserving each surviving
// entry's original group membership.
func ClipGroupCounts(dst, counts []uint8, start, end int) []uint8 {
	dst = dst[:0]
	pos := 0
	for _, c := range counts {
		next := pos + int(c)
		lo := max(pos, start)
		hi := min(next, end)
		if hi > lo {
			dst = append(dst, uint8(hi-lo))
		}
		pos = next
		if pos >= end {
			break
		}
	}
	return dst
}

// BuildLeafGroups encodes es into page using explicit per-group entry counts
// groups rather than a uniform GroupTarget cadence, allowing subsets of an
// in-place-grown multi-unit leaf (> 255 entries across non-uniform groups)
// to rebuild within their pre-existing size bound.
func BuildLeafGroups(c *Config, leafType byte, page []byte, es []Entry, groups []uint8) int {
	switch leafType {
	case PageLeafInterleaved:
		return (LeafInterleaved{}).build(c, page, es, nil, groups)
	case PageLeafSegregated:
		return (LeafSegregated{}).build(c, page, es, groups)
	default:
		return 0
	}
}

// MergedSeps is MergedEntries for branch pages: page's separators with s
// (when non-nil) merged into sorted position, Scratch-backed. The
// below-first-separator pointer is the layout's Ptr0, unaffected here.
func MergedSeps(c *Config, b branch, page []byte, sc *Scratch, s *Sep, tc TailCompare) ([]Sep, error) {
	if cap(sc.blob) < 2*c.PageSize {
		sc.blob = make([]byte, 0, 2*c.PageSize)
	}
	if cap(sc.spans) < 128 {
		sc.spans = make([]span, 0, 128)
	}
	sc.blob = sc.blob[:0]
	sc.spans = sc.spans[:0]
	sc.ensureSinks()
	err := b.DecodeAll(c, page, &sc.prev, sc.sepSink)
	if err != nil {
		return nil, err
	}
	if need := len(sc.spans) + 1; cap(sc.seps) < need {
		sc.seps = make([]Sep, 0, max(128, need))
	}
	sc.seps = sc.seps[:0]
	inserted := s == nil
	for i := range sc.spans {
		sp := &sc.spans[i]
		k := sc.blob[sp.ko : sp.ko+sp.kl]
		if !inserted {
			var cmp int
			if sp.hasKE {
				cmp = cmpOvf(k, sp.ke, s.Key, tc)
			} else {
				cmp = bytes.Compare(k, s.Key)
			}
			if cmp > 0 {
				sc.seps = append(sc.seps, *s)
				inserted = true
			}
		}
		d := Sep{Key: k, Ptr: sp.ptr}
		if sp.hasKE {
			d.KeyExt = &sp.ke
		}
		sc.seps = append(sc.seps, d)
	}
	if !inserted {
		sc.seps = append(sc.seps, *s)
	}
	return sc.seps, nil
}

// StagingPage returns sc's page-sized staging buffer — rebuilds encode
// into it and copy over the source page only on success, so a failed
// re-encode leaves the source untouched.
func StagingPage(c *Config, sc *Scratch) []byte {
	if cap(sc.page) < c.PageSize {
		sc.page = make([]byte, c.PageSize)
	}
	sc.page = sc.page[:c.PageSize]
	return sc.page
}

// rebuildWithInsert re-encodes the whole page with e added, staged so a
// failure leaves the page untouched. This is the escape for the group-cap
// and every overflow-adjacent insert: Build re-groups at the target,
// keeps overflow singletons, and recomputes suffix bounds exactly.
// Returns false when the page's entries plus e no longer fit.
func rebuildWithInsert(c *Config, l leaf, page []byte, sc *Scratch, e Entry, tc TailCompare) (bool, error) {
	ents, err := MergedEntries(c, l, page, sc, &e, tc)
	if err != nil {
		return false, err
	}
	stage := StagingPage(c, sc)
	if l.Build(c, stage, ents) != len(ents) {
		return false, nil
	}
	if err := RecomputeSuffixBounds(c, stage, ents, sc.KeyTail); err != nil {
		return false, err
	}
	copy(page[:c.PageSize], stage)
	return true, nil
}

// MaxSpillDepth is THE sidecar chain bound (the registry record's
// byte): every other limit — config validation, walk guards, the
// public TreeConfig type — derives from it, so a second bound cannot
// drift.
const MaxSpillDepth = 255

// TypeOf is page p's type byte — the dispatch discriminator. The tree
// tier rejects a page whose type byte is not the one its descent
// expects; rejection before decode is the reader half of the page-type
// contract.
func TypeOf(p []byte) byte { return p[0] }

// Count is page p's entry count (leaf) or separator count (branch).
func Count(p []byte) int { return int(le.Uint16(p[2:])) }

// Header accessors. DataEnd names the byte where the last group ends;
// groups pack contiguously in table order from contentStart.

func pageType(p []byte) byte { return p[0] }

// owns reports whether page carries layout type t — the foreign-page
// guard on the entry points that take a page the tree tier has not
// already typed: the header-only walks (children, extent references
// and remaps), the buffer and sidecar operations, the splices and
// SetChild. On a page of another layout, or an unbuilt one, those
// answer empty, refuse with the page untouched, or — SetChild, the
// one write with no empty answer — panic as a wiring fault. The
// other entry points — Descend, DescendIdx, Ptr0, SepCount, SepAt,
// DecodeAll, BufferAt, and the leaf search, insert and delete — carry
// no guard: the tree tier types every page it fetches before
// dispatching to a layout, which is where REQ-format-page-type's
// rejection lives.
func owns(page []byte, t byte) bool { return len(page) >= headerSize && pageType(page) == t }
func pageCount(p []byte) int        { return int(le.Uint16(p[2:])) }
func pageAux(p []byte) int          { return int(le.Uint16(p[4:])) }
func pageRestarts(p []byte) int     { return int(le.Uint16(p[4:])) }
func pageDataEnd(p []byte) int      { return int(le.Uint16(p[6:])) }
func pageRegionBase(p []byte) int   { return int(le.Uint16(p[8:])) }
func vbase(p []byte) int            { return int(le.Uint16(p[8:])) }
func putVBase(p []byte, v int)      { le.PutUint16(p[8:], uint16(v)) }
func putPageType(p []byte, t byte)  { p[0] = t }

// ExtentCount reads header slot [10:12] (leaf overflow extent reference
// count; zero on branches and sidecars).
func ExtentCount(p []byte) int { return int(le.Uint16(p[10:])) }

func b2i(b bool) int {
	if b {
		return 1
	}
	return 0
}

func putHeader(p []byte, count, restarts, dataEnd, extCount int) {
	le.PutUint16(p[2:], uint16(count))
	le.PutUint16(p[4:], uint16(restarts))
	le.PutUint16(p[6:], uint16(dataEnd))
	le.PutUint16(p[10:], uint16(extCount))
}

// Restart-table accessors. The table lives at descending addresses from
// contentEnd, slot j at contentEnd - restartSize*(j+1).

func restartOff(c *Config, p []byte, j int) int {
	return int(le.Uint16(p[c.contentEnd()-restartSize*(j+1):]))
}

// Structure verdicts. A reader of a page the mapping serves checks
// every page-derived offset, length and count against the page it
// holds before indexing by it, and answers ErrStructure for bytes it
// cannot parse as its layout — never a panic, never a read outside
// the page. A committed page's bytes can change under a reader at
// any instant (the medium rots and the page cache refaults it), so a
// check is sound only when the value it checked is the value it
// indexes by: a local, never a second read of the page. Writers run
// only over the batch's private copies, which do not change under
// them. The verdict names the layout; the tree names the page.

// within reports whether [off, off+n) lies inside [lo, hi).
func within(off, n, lo, hi int) bool { return off >= lo && n >= 0 && off+n <= hi }

// The bounds add u16 and u32 fields widened to int and rely on the
// sums never wrapping: a 64-bit int. A 32-bit build fails here rather
// than wrapping a 4 GiB length into a negative bound.
var _ [unsafe.Sizeof(int(0)) - 8]struct{}

// leafTable bounds a leaf page's restart table before anything is
// read through it: the record count and the content limit — the
// table's base, below which every entry and value must lie. ok=false
// on a short page or a table reaching into the header — the layout's
// table verdict, named by the caller so this stays inlinable; a table
// slot j < nR is then in-page by construction.
func leafTable(c *Config, page []byte) (nR, lim int, ok bool) {
	if len(page) < c.PageSize {
		return 0, 0, false
	}
	nR = pageRestarts(page)
	lim = c.contentEnd() - restartSize*nR
	return nR, lim, lim >= c.contentStart()
}
func restartCnt(c *Config, p []byte, j int) int {
	return int(p[c.contentEnd()-restartSize*(j+1)+2])
}

func putRestart(c *Config, p []byte, j, off, cnt int) {
	base := c.contentEnd() - restartSize*(j+1)
	le.PutUint16(p[base:], uint16(off))
	p[base+2] = uint8(cnt)
	p[base+3] = 0
}

func bumpRestartCnt(c *Config, p []byte, j, delta int) {
	p[c.contentEnd()-restartSize*(j+1)+2] = uint8(restartCnt(c, p, j) + delta)
}

// removeGroupSlot deletes restart-table slot j; slot values are preserved
// (the table lives at descending addresses, lower-index slots higher).
func removeGroupSlot(c *Config, p []byte, j int) {
	ce := c.contentEnd()
	nR := pageRestarts(p)
	copy(p[ce-restartSize*(nR-1):ce-restartSize*j],
		p[ce-restartSize*nR:ce-restartSize*(j+1)])
}

// shiftData moves page data [from, dataEnd) by delta and adds delta to the
// restart offsets of groups >= fromGroup.
func shiftData(c *Config, p []byte, from, dataEnd, delta, fromGroup int) {
	if delta != 0 && dataEnd > from {
		copy(p[from+delta:dataEnd+delta], p[from:dataEnd])
	}
	if delta == 0 {
		return
	}
	ce := c.contentEnd()
	nR := pageRestarts(p)
	for g := fromGroup; g < nR; g++ {
		base := ce - restartSize*(g+1)
		le.PutUint16(p[base:], uint16(int(le.Uint16(p[base:]))+delta))
	}
}

// AdjacentLCPs fills dst (reused, grown as needed) with, at each
// i >= 1, the common prefix length of es[i-1].Key and es[i].Key
// (index 0 is zero): the prefix comparisons a leaf build spends,
// computed once for a caller that fits many suffixes of the same set
// (every suffix's deltas are the set's own adjacent pairs).
func AdjacentLCPs(dst []int, es []Entry) []int {
	if cap(dst) < len(es) {
		dst = make([]int, len(es))
	} else {
		dst = dst[:len(es)]
	}
	if len(es) > 0 {
		dst[0] = 0
	}
	for i := 1; i < len(es); i++ {
		dst[i] = lcp(es[i-1].Key, es[i].Key)
	}
	return dst
}

// LCP returns the byte length of the longest common prefix of a and b.
func LCP(a, b []byte) int {
	return lcp(a, b)
}

func lcp(a, b []byte) int {
	n := min(len(a), len(b))
	i := 0
	for i+8 <= n {
		if x := binary.LittleEndian.Uint64(a[i:]) ^ binary.LittleEndian.Uint64(b[i:]); x != 0 {
			return i + bits.TrailingZeros64(x)>>3
		}
		i += 8
	}
	for i < n && a[i] == b[i] {
		i++
	}
	return i
}

// compareLCP compares a against b and also reports their common prefix
// length. Kept under the inliner budget so leaf-group search inlines
// the 8-byte word prefix scan directly.
func compareLCP(a, b []byte) (cmp, l int) {
	n := min(len(a), len(b))
	for l+8 <= n {
		if x := le.Uint64(a[l:]) ^ le.Uint64(b[l:]); x != 0 {
			l += bits.TrailingZeros64(x) >> 3
			break
		}
		l += 8
	}
	for l < n && a[l] == b[l] {
		l++
	}
	d := len(a) - len(b)
	if l < n {
		d = int(a[l]) - int(b[l])
	}
	return (d >> 63) | int(uint(-d)>>63), l
}

// binarySearch returns the first index in [0, n) whose element orders
// >= the probe under cmp — the sign of element i against the probe —
// and whether that element matched exactly. idx == n when every
// element orders below the probe. A parked conservative tie (a tail
// comparison that cannot read its key extent reports equality and
// parks the failure) can make cmp zero at several indices; the exact
// early exit then lands on an unspecified member of that tie run, and
// callers trust the result only after checking the parked failure.
func binarySearch(n int, cmp func(i int) int) (idx int, exact bool) {
	lo, hi := 0, n-1
	for lo <= hi {
		m := int(uint(lo+hi) >> 1)
		cc := cmp(m)
		if cc == 0 {
			return m, true
		}
		if cc < 0 {
			lo = m + 1
		} else {
			hi = m - 1
		}
	}
	return lo, false
}

// phase1 binary-searches an nR-record restart table for the last
// group whose restart key is <= the probe. cmp must return the sign
// of group j's restart key against the probe (overflow ties
// included); a restart that cannot be read is the comparator's to
// record (it answers 0 and sets its caller's flag), which keeps
// phase1 inlinable. Not a
// binarySearch adaptation: parked conservative ties make cmp
// non-strict, and phase1's consumers rely on its overshoot bound —
// the landing never undershoots the true position, because a parked
// zero only ever stands in for a genuine sign and no group at or
// below the true position can report > 0 (the merge cursor's
// backward walk is reasoned from exactly that bound). Over a
// contiguous zero run the bound concretizes to the run's last
// member; scattered zeros may land earlier, still never below.
func phase1(nR int, cmp func(j int) int) int {
	lo, hi, j := 0, nR-1, -1
	for lo <= hi {
		m := int(uint(lo+hi) >> 1)
		if cmp(m) <= 0 {
			j = m
			lo = m + 1
		} else {
			hi = m - 1
		}
	}
	return j
}
