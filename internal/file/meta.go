// Package file owns the database file's fixed structures outside node
// pages: the meta slots and recovery over them. The last durable meta
// root denotes a complete, consistent state, so recovery is root
// selection — never log replay.
package file

import (
	"encoding/binary"
	"errors"
	"fmt"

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
//	[64:72] Flags       u64 (FlagChecksums | FlagLeakPending | FlagEncrypted)
//	[72:80] Digest      u64 XXH3-64 over [0:72] (or [0:72] || [80:152] when FlagEncrypted)
//
// When FlagEncrypted is set, [16:64] holds XAES-256-GCM ciphertext over
// the 48-byte mutable state and [80:152] appends Salt[16] || KeyCheck[16] ||
// MetaNonce[24] || MetaTag[16] (EncryptedSlotSize = 152; REQ-format-encryption).
// The outer XXH3-64 digest makes a torn slot self-evident before cryptographic
// checks run: recovery requires it to match, and a slot torn mid-write fails
// the outer envelope check.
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
	// SlotSize is one encoded unencrypted meta slot (encrypted slots span EncryptedSlotSize).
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
	// FlagEncrypted marks store-level XAES-256-GCM encryption enabled
	// at creation (REQ-format-encryption).
	FlagEncrypted = 1 << 2
)

var magic = [8]byte{'p', 'a', 'n', 'd', 'o', 0, 'd', 'b'}

// ErrNoValidMeta reports a file with no recoverable meta slot.
var ErrNoValidMeta = errors.New("file: no valid meta slot")

// ErrMetaStructure reports a digest- and (when encrypted) AEAD-verified
// meta slot whose structural invariants (reserved field or flags mask)
// are malformed.
var ErrMetaStructure = errors.New("file: malformed meta slot")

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

// SlotEncodedSize returns the wire byte length of one meta slot for c
// (SlotSize when c == nil, EncryptedSlotSize when c != nil).
func SlotEncodedSize(c *Cipher) int {
	if c != nil {
		return EncryptedSlotSize
	}
	return SlotSize
}

func encryptedMetaDigest(src []byte) uint64 {
	var span [72 + (EncryptedSlotSize - 80)]byte
	copy(span[0:72], src[0:72])
	copy(span[72:], src[80:EncryptedSlotSize])
	return xxh3.Hash(span[:])
}

// EncodeMetaSlot encodes m into dst for slot index slotIdx (0 for slot A,
// 1 for slot B). When c is nil, dst must be at least SlotSize bytes; when
// c is non-nil, dst must be at least EncryptedSlotSize bytes and m's
// mutable state [16:64] is encrypted and authenticated with XAES-256-GCM.
func EncodeMetaSlot(dst []byte, slotIdx int, m Meta, c *Cipher) error {
	if c == nil {
		EncodeMeta(dst, m)
		return nil
	}
	if len(dst) < EncryptedSlotSize {
		panic("file: short encrypted meta slot buffer")
	}
	m.Flags |= FlagEncrypted
	m.Flags &^= FlagChecksums

	sc := getAEADScratch()
	gcm, err := c.nextSealNonceInto(&sc.nonce)
	if err != nil {
		putAEADScratch(sc)
		return err
	}

	le := binary.LittleEndian
	le.PutUint64(sc.plain[0:8], m.Seq)
	le.PutUint64(sc.plain[8:16], m.HighWater)
	le.PutUint64(sc.plain[16:24], m.Root)
	le.PutUint64(sc.plain[24:32], m.RPLHead)
	le.PutUint64(sc.plain[32:40], m.RPLTail)
	le.PutUint32(sc.plain[40:44], m.RPLHeadSkip)
	le.PutUint32(sc.plain[44:48], 0)

	aad := c.putMetaAAD(&sc.aad, byte(slotIdx), m.Flags, m.UnitSize, m.Version)
	gcm.Seal(sc.sealed[:0], sc.nonce[12:24], sc.plain[:], aad)

	copy(dst[0:8], magic[:])
	le.PutUint32(dst[8:12], m.Version)
	le.PutUint32(dst[12:16], m.UnitSize)
	copy(dst[16:64], sc.sealed[0:48])
	le.PutUint64(dst[64:72], m.Flags)
	copy(dst[80:96], c.salt[:])
	copy(dst[96:112], c.keyCheck[:])
	copy(dst[112:136], sc.nonce[:])
	copy(dst[136:152], sc.sealed[48:64])
	clear(sc.plain[:])
	putAEADScratch(sc)
	le.PutUint64(dst[72:80], encryptedMetaDigest(dst))
	return nil
}

func checkSlotEnvelope(src []byte) (valid, encrypted bool) {
	if ClassifyMeta(src) != FormatVersion || len(src) < SlotSize {
		return false, false
	}
	le := binary.LittleEndian
	flags := le.Uint64(src[64:72])
	if flags&FlagEncrypted == 0 {
		if xxh3.Hash(src[0:72]) != le.Uint64(src[72:80]) {
			return false, false
		}
		return true, false
	}
	if len(src) < EncryptedSlotSize {
		return false, false
	}
	if encryptedMetaDigest(src) != le.Uint64(src[72:80]) {
		return false, false
	}
	return true, true
}

func (c *Cipher) openMeta(slotIdx byte, src []byte) (Meta, error) {
	le := binary.LittleEndian
	version := le.Uint32(src[8:12])
	unitSize := le.Uint32(src[12:16])
	flags := le.Uint64(src[64:72])
	sc := getAEADScratch()
	aad := c.putMetaAAD(&sc.aad, slotIdx, flags, unitSize, version)
	copy(sc.sealed[0:48], src[16:64])
	copy(sc.sealed[48:64], src[136:152])
	if _, err := c.xaesOpen(sc.plain[:0], src[112:136], sc.sealed[:], aad); err != nil {
		clear(sc.plain[:])
		putAEADScratch(sc)
		return Meta{}, ErrTamperedMeta
	}
	if le.Uint32(sc.plain[44:48]) != 0 || flags&^(FlagEncrypted|FlagLeakPending) != 0 {
		clear(sc.plain[:])
		putAEADScratch(sc)
		return Meta{}, ErrMetaStructure
	}
	m := Meta{
		Version:     version,
		UnitSize:    unitSize,
		Seq:         le.Uint64(sc.plain[0:8]),
		HighWater:   le.Uint64(sc.plain[8:16]),
		Root:        le.Uint64(sc.plain[16:24]),
		RPLHead:     le.Uint64(sc.plain[24:32]),
		RPLTail:     le.Uint64(sc.plain[32:40]),
		RPLHeadSkip: le.Uint32(sc.plain[40:44]),
		Flags:       flags,
	}
	clear(sc.plain[:])
	putAEADScratch(sc)
	return m, nil
}

// RecoverStore recovers the newest valid meta slot across unencrypted and
// encrypted stores, partitioning outer media tears/damage (ErrNoValidMeta),
// key configuration mismatches (ErrInvalidKey), post-key-commitment
// tampering or slot transplants (ErrTamperedMeta), and structural field
// violations inside a verified slot (ErrMetaStructure).
func RecoverStore(slotA, slotB, key []byte) (Meta, int, *Cipher, error) {
	if err := ValidateKeyLength(key); err != nil {
		return Meta{}, 0, nil, err
	}
	okA, encA := checkSlotEnvelope(slotA)
	okB, encB := checkSlotEnvelope(slotB)
	if !okA && !okB {
		return Meta{}, 0, nil, ErrNoValidMeta
	}
	if okA && okB && encA != encB {
		return Meta{}, 0, nil, ErrTamperedMeta
	}
	encrypted := (okA && encA) || (okB && encB)
	if !encrypted {
		if len(key) != 0 {
			return Meta{}, 0, nil, fmt.Errorf("%w: store is not encrypted", ErrInvalidKey)
		}
		le := binary.LittleEndian
		if okA && (le.Uint32(slotA[60:64]) != 0 || le.Uint64(slotA[64:72])&^(FlagChecksums|FlagLeakPending) != 0) {
			return Meta{}, 0, nil, ErrMetaStructure
		}
		if okB && (le.Uint32(slotB[60:64]) != 0 || le.Uint64(slotB[64:72])&^(FlagChecksums|FlagLeakPending) != 0) {
			return Meta{}, 0, nil, ErrMetaStructure
		}
		m, slot, err := Recover(slotA, slotB)
		return m, slot, nil, err
	}

	var salt [SaltSize]byte
	if okA && okB {
		saltA := [SaltSize]byte(slotA[80:96])
		saltB := [SaltSize]byte(slotB[80:96])
		if saltA != saltB {
			return Meta{}, 0, nil, ErrTamperedMeta
		}
		salt = saltA
	} else if okA {
		salt = [SaltSize]byte(slotA[80:96])
	} else {
		salt = [SaltSize]byte(slotB[80:96])
	}

	if len(key) == 0 {
		return Meta{}, 0, nil, fmt.Errorf("%w: store is encrypted", ErrInvalidKey)
	}
	c, err := NewCipher(key, salt)
	if err != nil {
		return Meta{}, 0, nil, err
	}

	kcA := okA && c.VerifyKeyCheck(slotA[96:112])
	kcB := okB && c.VerifyKeyCheck(slotB[96:112])
	if !kcA && !kcB {
		return Meta{}, 0, nil, fmt.Errorf("%w: key commitment mismatch", ErrInvalidKey)
	}
	if (okA && !kcA) || (okB && !kcB) {
		return Meta{}, 0, nil, ErrTamperedMeta
	}

	var a, b Meta
	if okA {
		if a, err = c.openMeta(0, slotA); err != nil {
			return Meta{}, 0, nil, err
		}
	}
	if okB {
		if b, err = c.openMeta(1, slotB); err != nil {
			return Meta{}, 0, nil, err
		}
	}
	switch {
	case okA && okB:
		if b.Seq > a.Seq {
			return b, 1, c, nil
		}
		return a, 0, c, nil
	case okA:
		return a, 0, c, nil
	default:
		return b, 1, c, nil
	}
}
