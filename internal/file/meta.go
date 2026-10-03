// Package file owns the database file's fixed structures outside node
// pages: the meta slots and recovery over them. The last durable meta
// root denotes a complete, consistent state, so recovery is root
// selection — never log replay.
package file

import (
	"encoding/binary"
	"errors"

	"github.com/zeebo/xxh3"
)

// Meta is one decoded meta slot: the durable naming of a committed
// state. Two slots alternate at the file's head — slot A at byte 0,
// slot B at byte SlotBOffset, in DISTINCT 4 KiB blocks at every unit
// size, so a torn writeback of one slot's block can never reach the
// other. A slot write targets the slot NOT holding the newest valid
// state, so the two
// slots always hold the two most recent durable states and a torn write
// can only damage the slot being replaced. Alternation is by
// last-written slot, not Seq parity: under anchored sync consecutive
// checkpoint seqs can share parity, and a parity rule would overwrite
// the only recent slot.
//
// Slot layout (little-endian):
//
//	[0:8]   Magic       "pando\0db"
//	[8:12]  Version     u32 format version
//	[12:16] UnitSize    u32 allocation unit
//	[16:24] Seq         u64 commit sequence, monotone
//	[24:32] HighWater   u64 first unallocated unit id
//	[32:40] Root        u64 registry-tree root page (0 = empty database)
//	[40:48] RPLHead     u64 oldest retired-page-log segment (0 = empty log)
//	[48:56] RPLTail     u64 newest retired-page-log segment (0 = empty log)
//	[56:60] RPLHeadSkip u32 head-segment entries already consumed
//	[60:64] reserved    zero
//	[64:72] Flags       u64 (bit 0: checksums enabled)
//	[72:80] Digest      u64 XXH3-64 over [0:72]
//
// The trailing digest makes a torn slot self-evident: recovery requires
// it to match, and a slot torn mid-write fails the check. One digest
// family serves the whole file: XXH3-64 here and in the page digests.
type Meta struct {
	Version     uint32
	UnitSize    uint32
	Seq         uint64
	HighWater   uint64
	Root        uint64
	RPLHead     uint64
	RPLTail     uint64
	RPLHeadSkip uint32
	Flags       uint64
}

const (
	// SlotSize is one encoded meta slot.
	SlotSize = 80

	// SlotBOffset is slot B's fixed byte offset: one 4 KiB block past
	// slot A regardless of the unit size, keeping the two slots
	// block-disjoint (the dual-slot torn-write guarantee rests on it).
	SlotBOffset = 4096

	// FormatVersion is the current file format.
	FormatVersion = 1

	// FlagChecksums marks page digests enabled at creation.
	FlagChecksums = 1 << 0
	// FlagLeakPending marks a leak signal standing: a lenient drop
	// left units to the leak-reclaim sweep, and no sweep has settled
	// them yet — an open with the mark standing arms the sweep
	// (REQ-reclaim-drop-lenient).
	FlagLeakPending = 1 << 1
)

var magic = [8]byte{'p', 'a', 'n', 'd', 'o', 0, 'd', 'b'}

// ErrNoValidMeta reports a file with no recoverable meta slot.
var ErrNoValidMeta = errors.New("file: no valid meta slot")

// EncodeMeta writes m into dst (at least SlotSize bytes).
func EncodeMeta(dst []byte, m Meta) {
	copy(dst[0:8], magic[:])
	le := binary.LittleEndian
	le.PutUint32(dst[8:], m.Version)
	le.PutUint32(dst[12:], m.UnitSize)
	le.PutUint64(dst[16:], m.Seq)
	le.PutUint64(dst[24:], m.HighWater)
	le.PutUint64(dst[32:], m.Root)
	le.PutUint64(dst[40:], m.RPLHead)
	le.PutUint64(dst[48:], m.RPLTail)
	le.PutUint32(dst[56:], m.RPLHeadSkip)
	le.PutUint32(dst[60:], 0)
	le.PutUint64(dst[64:], m.Flags)
	le.PutUint64(dst[72:], xxh3.Hash(dst[0:72]))
}

// ClassifyMeta reads the magic and version fields ALONE — no digest
// verification. A prior-version file classifies here even though its
// slot digest family may differ from the current one; requiring the
// current family to verify a prior-family slot would misdiagnose every
// old file as torn (REQ-format-version-gate). Version 0 means "not a
// meta slot" (short input, or the magic is absent): format versions
// start at 1, so slot-ness needs no second return — a magic-bearing
// slot whose version field is zero diagnoses as damage, not as a
// version.
func ClassifyMeta(src []byte) (version uint32) {
	if len(src) < 12 || [8]byte(src[0:8]) != magic {
		return 0
	}
	return binary.LittleEndian.Uint32(src[8:])
}

// HasMagic reports whether src opens with the store's magic — the
// one fact that separates bytes that were never a slot from a slot
// whose version field is damaged (ClassifyMeta answers 0 for both).
func HasMagic(src []byte) bool {
	return len(src) >= 8 && [8]byte(src[0:8]) == magic
}

// DecodeMeta parses one CURRENT-version slot; ok is false for a
// missing, foreign, torn, or other-version slot. Verification is
// dispatched by version — one family per version, XXH3-64 for v1.
func DecodeMeta(src []byte) (Meta, bool) {
	if ClassifyMeta(src) != FormatVersion || len(src) < SlotSize {
		return Meta{}, false
	}
	le := binary.LittleEndian
	if xxh3.Hash(src[0:72]) != le.Uint64(src[72:]) {
		return Meta{}, false
	}
	return Meta{
		Version:     le.Uint32(src[8:]),
		UnitSize:    le.Uint32(src[12:]),
		Seq:         le.Uint64(src[16:]),
		HighWater:   le.Uint64(src[24:]),
		Root:        le.Uint64(src[32:]),
		RPLHead:     le.Uint64(src[40:]),
		RPLTail:     le.Uint64(src[48:]),
		RPLHeadSkip: le.Uint32(src[56:]),
		Flags:       le.Uint64(src[64:]),
	}, true
}

// Recover picks the newest valid slot of the two: the most recent
// durable commit. A slot qualifies by verifying whole — magic,
// version, and digest (DecodeMeta's gate; "classify" is the weaker,
// digest-free read ClassifyMeta owns).
// The second result is the index (0 or 1) of the selected slot — the
// last-written one; the next slot write targets the other.
func Recover(slotA, slotB []byte) (Meta, int, error) {
	a, okA := DecodeMeta(slotA)
	b, okB := DecodeMeta(slotB)
	switch {
	case okA && okB:
		if b.Seq > a.Seq {
			return b, 1, nil
		}
		return a, 0, nil
	case okA:
		return a, 0, nil
	case okB:
		return b, 1, nil
	}
	return Meta{}, 0, ErrNoValidMeta
}
