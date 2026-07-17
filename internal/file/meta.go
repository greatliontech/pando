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
// state. Two slots alternate at the file's head (pages 0 and 1); a
// commit writes seq's parity slot, so a torn meta write can only damage
// the slot being replaced, never the one recovery falls back to.
//
// Slot layout (little-endian):
//
//	[0:8]   Magic     "pando\0db"
//	[8:12]  Version   u32 format version
//	[12:16] PageSize  u32
//	[16:24] Seq       u64 commit sequence, monotone
//	[24:32] HighWater u64 first unallocated page id
//	[32:40] Root      u64 root page of the tree (0 = empty database)
//	[40:48] Registry  u64 reserved: the multi-tree registry root
//	[48:56] Anchor    u64 reserved: the anchored durable epoch
//	[56:64] Flags     u64 (bit 0: checksums enabled)
//	[64:72] Digest    u64 XXH3-64 over [0:64]
//
// The trailing digest makes a torn slot self-evident: recovery requires
// it to match, and a slot torn mid-write fails the check. One digest
// family serves the whole file: XXH3-64 here and in the page digests.
type Meta struct {
	Version   uint32
	PageSize  uint32
	Seq       uint64
	HighWater uint64
	Root      uint64
	Registry  uint64
	Anchor    uint64
	Flags     uint64
}

const (
	// SlotSize is one encoded meta slot.
	SlotSize = 72

	// FormatVersion is the current file format.
	FormatVersion = 1

	// FlagChecksums marks page digests enabled at creation.
	FlagChecksums = 1 << 0
)

var magic = [8]byte{'p', 'a', 'n', 'd', 'o', 0, 'd', 'b'}

// ErrNoValidMeta reports a file with no recoverable meta slot.
var ErrNoValidMeta = errors.New("file: no valid meta slot")

// EncodeMeta writes m into dst (at least SlotSize bytes).
func EncodeMeta(dst []byte, m Meta) {
	copy(dst[0:8], magic[:])
	le := binary.LittleEndian
	le.PutUint32(dst[8:], m.Version)
	le.PutUint32(dst[12:], m.PageSize)
	le.PutUint64(dst[16:], m.Seq)
	le.PutUint64(dst[24:], m.HighWater)
	le.PutUint64(dst[32:], m.Root)
	le.PutUint64(dst[40:], m.Registry)
	le.PutUint64(dst[48:], m.Anchor)
	le.PutUint64(dst[56:], m.Flags)
	le.PutUint64(dst[64:], xxh3.Hash(dst[0:64]))
}

// ClassifyMeta reads the magic and version fields ALONE — no digest
// verification. A prior-version file classifies here even though its
// slot digest family may differ from the current one; requiring the
// current family to verify a prior-family slot would misdiagnose every
// old file as torn (REQ-format-version-gate).
func ClassifyMeta(src []byte) (isMeta bool, version uint32) {
	if len(src) < 12 || [8]byte(src[0:8]) != magic {
		return false, 0
	}
	return true, binary.LittleEndian.Uint32(src[8:])
}

// DecodeMeta parses one CURRENT-version slot; ok is false for a
// missing, foreign, torn, or other-version slot. Verification is
// dispatched by version — one family per version, XXH3-64 for v1.
func DecodeMeta(src []byte) (Meta, bool) {
	isMeta, version := ClassifyMeta(src)
	if !isMeta || version != FormatVersion || len(src) < SlotSize {
		return Meta{}, false
	}
	le := binary.LittleEndian
	if xxh3.Hash(src[0:64]) != le.Uint64(src[64:]) {
		return Meta{}, false
	}
	return Meta{
		Version:   le.Uint32(src[8:]),
		PageSize:  le.Uint32(src[12:]),
		Seq:       le.Uint64(src[16:]),
		HighWater: le.Uint64(src[24:]),
		Root:      le.Uint64(src[32:]),
		Registry:  le.Uint64(src[40:]),
		Anchor:    le.Uint64(src[48:]),
		Flags:     le.Uint64(src[56:]),
	}, true
}

// Recover picks the newest valid slot of the two: the most recent
// durable commit. Classification is by magic, version, and CRC alone.
func Recover(slotA, slotB []byte) (Meta, error) {
	a, okA := DecodeMeta(slotA)
	b, okB := DecodeMeta(slotB)
	switch {
	case okA && okB:
		if b.Seq > a.Seq {
			return b, nil
		}
		return a, nil
	case okA:
		return a, nil
	case okB:
		return b, nil
	}
	return Meta{}, ErrNoValidMeta
}
