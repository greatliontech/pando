// Package file owns the database file's fixed structures outside node
// pages: the meta slots and recovery over them. The last durable meta
// root denotes a complete, consistent state, so recovery is root
// selection — never log replay.
package file

import (
	"crypto/rand"
	"encoding/binary"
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
//	[72:88] StoreID     [16]u8 per-store CSPRNG identity (also serves as XAES Salt when FlagEncrypted)
//	[88:96] Digest      u64 XXH3-64 over [0:88] (or [0:88] || [96:152] when FlagEncrypted)
//
// When FlagEncrypted is set, [16:64] holds XAES-256-GCM ciphertext over
// the 48-byte mutable state and [96:152] appends KeyCheck[16] ||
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
	StoreID     [StoreIDSize]byte
}

const (
	// StoreIDSize is the byte length of the per-store random identity in every meta slot.
	StoreIDSize = 16

	// SlotSize is one encoded unencrypted meta slot (encrypted slots span EncryptedSlotSize).
	SlotSize = 96

	// SlotBOffset is slot B's fixed byte offset: one 4 KiB block past
	// slot A regardless of the unit size, keeping the two slots
	// block-disjoint (the dual-slot torn-write guarantee rests on it).
	SlotBOffset = 4096

	// FormatVersion is the current file format.
	FormatVersion = 3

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

// magicLE is "pando\x00db" encoded as a little-endian uint64.
const magicLE uint64 = 0x6264006f646e6170

// ErrNoValidMeta reports a file with no recoverable meta slot.
const ErrNoValidMeta SentinelError = "file: no valid meta slot"

// ErrMetaStructure reports a digest- and (when encrypted) AEAD-verified
// meta slot whose structural invariants (reserved field or flags mask)
// are malformed.
const ErrMetaStructure SentinelError = "file: malformed meta slot"

// NewStoreID mints a fresh 16-byte CSPRNG store identity.
func NewStoreID() ([StoreIDSize]byte, error) {
	var id [StoreIDSize]byte
	if _, err := rand.Read(id[:]); err != nil {
		return [StoreIDSize]byte{}, fmt.Errorf("file: generate store id: %w", err)
	}
	return id, nil
}

// EncodeMeta writes m into dst (at least SlotSize bytes).
func EncodeMeta(dst []byte, m Meta) {
	le := binary.LittleEndian
	le.PutUint64(dst[0:8], magicLE)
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
	copy(dst[72:88], m.StoreID[:])
	le.PutUint64(dst[88:], xxh3.Hash(dst[0:88]))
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
	if len(src) < 12 || binary.LittleEndian.Uint64(src[0:8]) != magicLE {
		return 0
	}
	return binary.LittleEndian.Uint32(src[8:])
}

// HasMagic reports whether src opens with the store's magic — the
// one fact that separates bytes that were never a slot from a slot
// whose version field is damaged (ClassifyMeta answers 0 for both).
func HasMagic(src []byte) bool {
	return len(src) >= 8 && binary.LittleEndian.Uint64(src[0:8]) == magicLE
}

func decodeMetaFields(src []byte) Meta {
	_ = src[87]
	le := binary.LittleEndian
	return Meta{
		Version:     le.Uint32(src[8:12]),
		UnitSize:    le.Uint32(src[12:16]),
		Seq:         le.Uint64(src[16:24]),
		HighWater:   le.Uint64(src[24:32]),
		Root:        le.Uint64(src[32:40]),
		RPLHead:     le.Uint64(src[40:48]),
		RPLTail:     le.Uint64(src[48:56]),
		RPLHeadSkip: le.Uint32(src[56:60]),
		Flags:       le.Uint64(src[64:72]),
		StoreID:     [StoreIDSize]byte(src[72:88]),
	}
}

func pickSlotB(seqA, seqB uint64, okA, okB bool) bool {
	return okB && (!okA || seqB > seqA)
}

func validUnencryptedSlot(src []byte) bool {
	return ClassifyMeta(src) == FormatVersion && len(src) >= SlotSize &&
		xxh3.Hash(src[0:88]) == binary.LittleEndian.Uint64(src[88:96])
}

// DecodeMeta parses one CURRENT-version slot; ok is false for a
// missing, foreign, torn, or other-version slot. Verification is
// dispatched by version — one family per version, XXH3-64 for v3.
func DecodeMeta(src []byte) (Meta, bool) {
	if !validUnencryptedSlot(src) {
		return Meta{}, false
	}
	return decodeMetaFields(src), true
}

// Recover picks the newest valid slot of the two: the most recent
// durable commit. A slot qualifies by verifying whole — magic,
// version, and digest (DecodeMeta's gate; "classify" is the weaker,
// digest-free read ClassifyMeta owns).
// The second result is the index (0 or 1) of the selected slot — the
// last-written one; the next slot write targets the other.
func Recover(slotA, slotB []byte) (Meta, int, error) {
	okA := validUnencryptedSlot(slotA)
	okB := validUnencryptedSlot(slotB)
	if !okA && !okB {
		return Meta{}, 0, ErrNoValidMeta
	}
	var seqA, seqB uint64
	if okA {
		seqA = binary.LittleEndian.Uint64(slotA[16:24])
	}
	if okB {
		seqB = binary.LittleEndian.Uint64(slotB[16:24])
	}
	if pickSlotB(seqA, seqB, okA, okB) {
		return decodeMetaFields(slotB), 1, nil
	}
	return decodeMetaFields(slotA), 0, nil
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
	var span [88 + (EncryptedSlotSize - 96)]byte
	copy(span[0:88], src[0:88])
	copy(span[88:], src[96:EncryptedSlotSize])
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
	if m.StoreID != ([StoreIDSize]byte{}) && m.StoreID != c.salt {
		panic("file: Meta.StoreID disagrees with Cipher.Salt")
	}
	m.Flags |= FlagEncrypted
	m.Flags &^= FlagChecksums

	sc := c.getScratch()
	gcm, err := c.aead.NextNonce(&sc.nonce)
	if err != nil {
		c.putScratch(sc)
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

	le.PutUint64(dst[0:8], magicLE)
	le.PutUint32(dst[8:12], m.Version)
	le.PutUint32(dst[12:16], m.UnitSize)
	copy(dst[16:64], sc.sealed[0:48])
	le.PutUint64(dst[64:72], m.Flags)
	copy(dst[72:88], c.salt[:])
	copy(dst[96:112], c.keyCheck[:])
	copy(dst[112:136], sc.nonce[:])
	copy(dst[136:152], sc.sealed[48:64])
	clear(sc.plain[:])
	c.putScratch(sc)
	le.PutUint64(dst[88:96], encryptedMetaDigest(dst))
	return nil
}

// SlotEnvelopeValid reports whether src carries a format-version-3 meta slot
// with a valid outer XXH3-64 envelope digest.
func SlotEnvelopeValid(src []byte) bool {
	ok, _ := checkSlotEnvelope(src)
	return ok
}

func checkSlotEnvelope(src []byte) (valid, encrypted bool) {
	if ClassifyMeta(src) != FormatVersion || len(src) < SlotSize {
		return false, false
	}
	le := binary.LittleEndian
	flags := le.Uint64(src[64:72])
	if flags&FlagEncrypted == 0 {
		if xxh3.Hash(src[0:88]) != le.Uint64(src[88:96]) {
			return false, false
		}
		return true, false
	}
	if len(src) < EncryptedSlotSize {
		return false, false
	}
	if encryptedMetaDigest(src) != le.Uint64(src[88:96]) {
		return false, false
	}
	return true, true
}

func (c *Cipher) openMeta(slotIdx byte, src []byte) (Meta, error) {
	le := binary.LittleEndian
	version := le.Uint32(src[8:12])
	unitSize := le.Uint32(src[12:16])
	flags := le.Uint64(src[64:72])
	sc := c.getScratch()
	aad := c.putMetaAAD(&sc.aad, slotIdx, flags, unitSize, version)
	copy(sc.nonce[:], src[112:136])
	copy(sc.sealed[0:48], src[16:64])
	copy(sc.sealed[48:64], src[136:152])
	if _, err := c.aead.Open(sc.plain[:0], sc.nonce[:], sc.sealed[:], aad); err != nil {
		clear(sc.plain[:])
		c.putScratch(sc)
		return Meta{}, ErrTamperedMeta
	}
	if le.Uint32(sc.plain[44:48]) != 0 || flags&^(FlagEncrypted|FlagLeakPending) != 0 {
		clear(sc.plain[:])
		c.putScratch(sc)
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
		StoreID:     c.salt,
	}
	clear(sc.plain[:])
	c.putScratch(sc)
	return m, nil
}

// RecoverStore recovers the newest valid meta slot across unencrypted and
// encrypted stores, partitioning outer media tears/damage (ErrNoValidMeta),
// key configuration mismatches (ErrInvalidKey), post-key-commitment
// tampering or slot transplants (ErrTamperedMeta), and structural field
// violations inside a verified slot (ErrMetaStructure).
func RecoverStore(slotA, slotB, key []byte) (Meta, int, *Cipher, error) {
	m, slot, c, _, err := RecoverStoreSlots(slotA, slotB, key)
	return m, slot, c, err
}

// RecoverStoreSlots recovers the newest valid meta slot across unencrypted and
// encrypted stores without mutating or copying slotA or slotB, and reports
// bothValid when both slots passed outer envelope and structural/cipher
// validation.
func RecoverStoreSlots(slotA, slotB, key []byte) (Meta, int, *Cipher, bool, error) {
	if err := ValidateKeyLength(key); err != nil {
		return Meta{}, 0, nil, false, err
	}
	okA, encA := checkSlotEnvelope(slotA)
	okB, encB := checkSlotEnvelope(slotB)
	if !okA && !okB {
		return Meta{}, 0, nil, false, ErrNoValidMeta
	}
	if okA && okB && encA != encB {
		return Meta{}, 0, nil, false, ErrTamperedMeta
	}
	encrypted := (okA && encA) || (okB && encB)
	if !encrypted {
		if len(key) != 0 {
			return Meta{}, 0, nil, false, fmt.Errorf("%w: store is not encrypted", ErrInvalidKey)
		}
		m, slot, err := recoverUnencryptedChecked(slotA, slotB, okA, okB)
		if err != nil {
			return Meta{}, 0, nil, false, err
		}
		return m, slot, nil, okA && okB, nil
	}

	if len(key) == 0 {
		return Meta{}, 0, nil, false, fmt.Errorf("%w: store is encrypted", ErrInvalidKey)
	}
	var storeID [StoreIDSize]byte
	if okA && okB {
		idA := [StoreIDSize]byte(slotA[72:88])
		idB := [StoreIDSize]byte(slotB[72:88])
		if idA != idB {
			cA, err := NewCipher(key, idA)
			if err != nil {
				return Meta{}, 0, nil, false, err
			}
			cB, err := NewCipher(key, idB)
			if err != nil {
				return Meta{}, 0, nil, false, err
			}
			if !cA.VerifyKeyCheck(slotA[96:112]) && !cB.VerifyKeyCheck(slotB[96:112]) {
				return Meta{}, 0, nil, false, fmt.Errorf("%w: key commitment mismatch", ErrInvalidKey)
			}
			return Meta{}, 0, nil, false, ErrTamperedMeta
		}
		storeID = idA
	} else if okA {
		storeID = [StoreIDSize]byte(slotA[72:88])
	} else {
		storeID = [StoreIDSize]byte(slotB[72:88])
	}
	c, err := NewCipher(key, storeID)
	if err != nil {
		return Meta{}, 0, nil, false, err
	}

	m, slot, c, err := decodeRecoveredSlots(slotA, slotB, okA, okB, c)
	if err != nil {
		return Meta{}, 0, nil, false, err
	}
	return m, slot, c, okA && okB, nil
}

// RecoverSlots recovers the newest valid meta slot using an already
// initialized store Cipher (nil for unencrypted stores) without mutating or
// copying slotA or slotB, and reports bothValid when both slots passed outer
// envelope and structural/cipher validation.
func RecoverSlots(slotA, slotB []byte, cipher *Cipher) (m Meta, activeSlot int, bothValid bool, err error) {
	okA, encA := checkSlotEnvelope(slotA)
	okB, encB := checkSlotEnvelope(slotB)
	if !okA && !okB {
		return Meta{}, 0, false, ErrNoValidMeta
	}
	if okA && okB && encA != encB {
		return Meta{}, 0, false, ErrTamperedMeta
	}
	encrypted := (okA && encA) || (okB && encB)
	if !encrypted {
		if cipher != nil {
			return Meta{}, 0, false, fmt.Errorf("%w: store is not encrypted", ErrInvalidKey)
		}
		m, activeSlot, err = recoverUnencryptedChecked(slotA, slotB, okA, okB)
		if err != nil {
			return Meta{}, 0, false, err
		}
		return m, activeSlot, okA && okB, nil
	}
	if cipher == nil {
		return Meta{}, 0, false, fmt.Errorf("%w: store is encrypted", ErrInvalidKey)
	}
	if (okA && [StoreIDSize]byte(slotA[72:88]) != cipher.salt) || (okB && [StoreIDSize]byte(slotB[72:88]) != cipher.salt) {
		return Meta{}, 0, false, ErrTamperedMeta
	}
	m, activeSlot, _, err = decodeRecoveredSlots(slotA, slotB, okA, okB, cipher)
	if err != nil {
		return Meta{}, 0, false, err
	}
	return m, activeSlot, okA && okB, nil
}

// RecoverWithCipher recovers the newest valid meta slot using an already
// initialized store Cipher (nil for unencrypted stores), avoiding per-read
// key derivation and master-key retention on open handles.
func RecoverWithCipher(slotA, slotB []byte, c *Cipher) (Meta, int, error) {
	m, slot, _, err := RecoverSlots(slotA, slotB, c)
	return m, slot, err
}

func recoverUnencryptedChecked(slotA, slotB []byte, okA, okB bool) (Meta, int, error) {
	if okA && okB && [StoreIDSize]byte(slotA[72:88]) != [StoreIDSize]byte(slotB[72:88]) {
		return Meta{}, 0, ErrTamperedMeta
	}
	le := binary.LittleEndian
	var seqA, seqB uint64
	if okA {
		if le.Uint32(slotA[60:64]) != 0 || le.Uint64(slotA[64:72])&^(FlagChecksums|FlagLeakPending) != 0 {
			return Meta{}, 0, ErrMetaStructure
		}
		seqA = le.Uint64(slotA[16:24])
	}
	if okB {
		if le.Uint32(slotB[60:64]) != 0 || le.Uint64(slotB[64:72])&^(FlagChecksums|FlagLeakPending) != 0 {
			return Meta{}, 0, ErrMetaStructure
		}
		seqB = le.Uint64(slotB[16:24])
	}
	if pickSlotB(seqA, seqB, okA, okB) {
		return decodeMetaFields(slotB), 1, nil
	}
	return decodeMetaFields(slotA), 0, nil
}

func decodeRecoveredSlots(slotA, slotB []byte, okA, okB bool, c *Cipher) (Meta, int, *Cipher, error) {
	kcA := okA && c.VerifyKeyCheck(slotA[96:112])
	kcB := okB && c.VerifyKeyCheck(slotB[96:112])
	if !kcA && !kcB {
		return Meta{}, 0, nil, fmt.Errorf("%w: key commitment mismatch", ErrInvalidKey)
	}
	if (okA && !kcA) || (okB && !kcB) {
		return Meta{}, 0, nil, ErrTamperedMeta
	}

	var (
		a, b Meta
		err  error
	)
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
	if pickSlotB(a.Seq, b.Seq, okA, okB) {
		return b, 1, c, nil
	}
	return a, 0, c, nil
}
