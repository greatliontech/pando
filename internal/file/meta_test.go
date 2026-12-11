package file

import (
	"bytes"
	"encoding/binary"
	"errors"
	"testing"

	"github.com/zeebo/xxh3"
)

// TestMetaRoundTrip pins the slot wire form and its self-check.
func TestMetaRoundTrip(t *testing.T) {
	m := Meta{
		Version: FormatVersion, UnitSize: 8192, Seq: 42, HighWater: 7,
		Root: 5, RPLHead: 9, RPLTail: 11, RPLHeadSkip: 3, Flags: FlagChecksums,
		StoreID: [StoreIDSize]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16},
	}
	buf := make([]byte, SlotSize)
	EncodeMeta(buf, m)
	got, ok := DecodeMeta(buf)
	if !ok || got != m {
		t.Fatalf("roundtrip: %+v ok=%v", got, ok)
	}
	// Pre-v3 format versions (1 and 2) are rejected by DecodeMeta.
	for _, oldVer := range []uint32{1, 2} {
		old := m
		old.Version = oldVer
		oldBuf := make([]byte, SlotSize)
		EncodeMeta(oldBuf, old)
		if _, ok := DecodeMeta(oldBuf); ok {
			t.Fatalf("v%d meta slot decoded under v%d FormatVersion", oldVer, FormatVersion)
		}
	}
	// Torn at every byte: any single-byte damage fails the check.
	for i := 0; i < SlotSize; i++ {
		torn := bytes.Clone(buf)
		torn[i] ^= 0xff
		if _, ok := DecodeMeta(torn); ok {
			t.Fatalf("byte %d damage went undetected", i)
		}
	}
	// Truncated slots and foreign bytes decode invalid.
	if _, ok := DecodeMeta(buf[:SlotSize-1]); ok {
		t.Fatal("short slot decoded")
	}
	if _, ok := DecodeMeta(make([]byte, SlotSize)); ok {
		t.Fatal("zero slot decoded")
	}
}

// TestRecoverSelection: newest valid slot wins and its index is
// reported (the last-written slot — the next write targets the other);
// single-valid falls through; none is ErrNoValidMeta.
func TestRecoverSelection(t *testing.T) {
	mk := func(seq uint64) []byte {
		return mkSlot(Meta{Version: FormatVersion, UnitSize: 4096, Seq: seq})
	}
	if m, slot, err := Recover(mk(3), mk(4)); err != nil || m.Seq != 4 || slot != 1 {
		t.Fatalf("got %v slot=%d %v", m.Seq, slot, err)
	}
	if m, slot, err := Recover(mk(5), mk(4)); err != nil || m.Seq != 5 || slot != 0 {
		t.Fatalf("got %v slot=%d %v", m.Seq, slot, err)
	}
	// Equal seqs: slot A wins the tie (the next write targets B).
	if m, slot, err := Recover(mk(6), mk(6)); err != nil || m.Seq != 6 || slot != 0 {
		t.Fatalf("tie: got %v slot=%d %v, want slot 0", m.Seq, slot, err)
	}
	torn := mk(9)
	torn[20] ^= 1
	if m, slot, err := Recover(torn, mk(4)); err != nil || m.Seq != 4 || slot != 1 {
		t.Fatalf("torn A: got %v slot=%d %v", m.Seq, slot, err)
	}
	if m, slot, err := Recover(mk(8), torn); err != nil || m.Seq != 8 || slot != 0 {
		t.Fatalf("torn B: got %v slot=%d %v", m.Seq, slot, err)
	}
	if _, _, err := Recover(torn, make([]byte, SlotSize)); err == nil {
		t.Fatal("no valid slot must error")
	}
	// The fresh-file recovery edge: both slots carry seq 0, slot A is
	// torn — the valid B must be returned WITH ITS FIELDS, never a
	// zero Meta smuggled through a seq tie against an invalid slot.
	tornFresh := mk(0)
	tornFresh[20] ^= 1
	if m, slot, err := Recover(tornFresh, mk(0)); err != nil || slot != 1 || m.UnitSize != 4096 {
		t.Fatalf("fresh torn-A recovery = (unit %d, slot %d, %v), want the valid B slot", m.UnitSize, slot, err)
	}
}

// mkSlot encodes m into a fresh slot buffer.
func mkSlot(m Meta) []byte {
	b := make([]byte, SlotSize)
	EncodeMeta(b, m)
	return b
}

// TestClassifyMetaBoundaries pins the classifier's exact gate: the
// 12-byte minimum (magic plus version), the magic comparison, and the
// version passthrough — with no digest involvement, so a torn slot
// still classifies (REQ-format-version-gate).
func TestClassifyMetaBoundaries(t *testing.T) {
	good := mkSlot(Meta{Version: 7, UnitSize: 4096, Seq: 1})
	if v := ClassifyMeta(good[:11]); v != 0 {
		t.Fatalf("11 bytes classified as version %d", v)
	}
	if v := ClassifyMeta(good[:12]); v != 7 {
		t.Fatalf("exactly 12 bytes = version %d, want 7", v)
	}
	bad := bytes.Clone(good)
	bad[0] ^= 0xff
	if v := ClassifyMeta(bad); v != 0 {
		t.Fatalf("wrong magic classified as version %d", v)
	}
	torn := bytes.Clone(good)
	torn[70] ^= 0xff // damage inside the digest span, not the gate's fields
	if v := ClassifyMeta(torn); v != 7 {
		t.Fatalf("torn slot declassified (%d) — the classifier must not verify digests", v)
	}
	// A magic-bearing slot with a zeroed version field lands on the
	// sentinel: format versions start at 1, so the reading is damage
	// (torn diagnosis downstream), never "format version 0".
	zeroed := bytes.Clone(good)
	binary.LittleEndian.PutUint32(zeroed[8:], 0)
	if v := ClassifyMeta(zeroed); v != 0 {
		t.Fatalf("zeroed version classified as %d", v)
	}
}

// TestDecodeMetaGate pins DecodeMeta's three-part gate one reason at a
// time: a slot whose ONLY fault is a foreign magic — digest freshly
// computed over the corrupt bytes — must refuse on classification, a
// prior-version slot must refuse on version, and a truncated
// current-version slot must refuse on length.
func TestDecodeMetaGate(t *testing.T) {
	good := mkSlot(Meta{Version: FormatVersion, UnitSize: 4096, Seq: 9})
	// Every magic byte gates alone: a slot whose ONLY fault is one
	// foreign magic byte — digest freshly resealed over the corrupt
	// bytes — refuses on classification.
	for i := 0; i < 8; i++ {
		forged := bytes.Clone(good)
		forged[i] ^= 0xff
		reseal(forged)
		if _, ok := DecodeMeta(forged); ok {
			t.Fatalf("foreign magic byte %d with a matching digest decoded", i)
		}
	}
	// Zeroed, prior (v1, v2), and future format versions must all be
	// refused by DecodeMeta. Encode seals over the version field, so no
	// reseal is needed.
	for _, v := range []uint32{0, 1, FormatVersion - 1, FormatVersion + 1} {
		if _, ok := DecodeMeta(mkSlot(Meta{Version: v, UnitSize: 4096, Seq: 9})); ok {
			t.Fatalf("version %d slot decoded", v)
		}
	}
	if _, ok := DecodeMeta(good[:SlotSize-8]); ok {
		t.Fatal("truncated slot decoded")
	}
	if _, ok := DecodeMeta(good); !ok {
		t.Fatal("the control slot refused")
	}
}

// TestEncodeMetaFieldOffsets pins every field's wire offset with
// distinct byte values (an offset shift lands visibly), the reserved
// pad's zeros, and the digest's exact span and home.
func TestEncodeMetaFieldOffsets(t *testing.T) {
	m := Meta{
		Version: 0x01020304, UnitSize: 0x11121314,
		Seq: 0x2122232425262728, HighWater: 0x3132333435363738,
		Root: 0x4142434445464748, RPLHead: 0x5152535455565758,
		RPLTail: 0x6162636465666768, RPLHeadSkip: 0x71727374,
		Flags:   0x8182838485868788,
		StoreID: [StoreIDSize]byte{0x91, 0x92, 0x93, 0x94, 0x95, 0x96, 0x97, 0x98, 0x99, 0x9a, 0x9b, 0x9c, 0x9d, 0x9e, 0x9f, 0xa0},
	}
	buf := mkSlot(m)
	le := binary.LittleEndian
	if !bytes.Equal(buf[0:8], []byte{'p', 'a', 'n', 'd', 'o', 0, 'd', 'b'}) || le.Uint64(buf[0:8]) != magicLE {
		t.Fatal("the magic did not land at [0:8]")
	}
	if le.Uint32(buf[8:]) != m.Version || le.Uint32(buf[12:]) != m.UnitSize ||
		le.Uint64(buf[16:]) != m.Seq || le.Uint64(buf[24:]) != m.HighWater ||
		le.Uint64(buf[32:]) != m.Root || le.Uint64(buf[40:]) != m.RPLHead ||
		le.Uint64(buf[48:]) != m.RPLTail || le.Uint32(buf[56:]) != m.RPLHeadSkip ||
		le.Uint64(buf[64:]) != m.Flags || !bytes.Equal(buf[72:88], m.StoreID[:]) {
		t.Fatal("a field landed off its wire offset")
	}
	for i := 60; i < 64; i++ {
		if buf[i] != 0 {
			t.Fatalf("reserved pad byte %d = %#x, want 0", i, buf[i])
		}
	}
	// Buffer independence covers the pad's dirty half: encode into
	// 0xAA garbage must yield the identical slot.
	dirty := bytes.Repeat([]byte{0xAA}, SlotSize)
	EncodeMeta(dirty, m)
	if !bytes.Equal(dirty, buf) {
		t.Fatal("encode is not buffer-independent")
	}
	if le.Uint64(buf[88:]) != xxh3.Hash(buf[0:88]) {
		t.Fatal("digest span or home moved")
	}
}

// reseal recomputes a slot's digest over its current bytes, so a test
// can isolate exactly one refusal reason.
func reseal(b []byte) {
	binary.LittleEndian.PutUint64(b[88:], xxh3.Hash(b[0:88]))
}

func TestRecoverWithCipher(t *testing.T) {
	id1, err := NewStoreID()
	if err != nil {
		t.Fatal(err)
	}
	id2, err := NewStoreID()
	if err != nil {
		t.Fatal(err)
	}

	// 1. Unencrypted slots with nil Cipher.
	var uA, uB [EncryptedSlotSize]byte
	mA := Meta{Version: FormatVersion, UnitSize: 4096, Seq: 4, HighWater: 10, Root: 3, Flags: FlagChecksums, StoreID: id1}
	mB := Meta{Version: FormatVersion, UnitSize: 4096, Seq: 5, HighWater: 12, Root: 7, Flags: FlagChecksums, StoreID: id1}
	EncodeMeta(uA[:SlotSize], mA)
	EncodeMeta(uB[:SlotSize], mB)

	got, slot, err := RecoverWithCipher(uA[:], uB[:], nil)
	if err != nil || slot != 1 || got != mB {
		t.Fatalf("RecoverWithCipher(unencrypted) = (%+v, %d, %v), want (%+v, 1, nil)", got, slot, err, mB)
	}

	var key [KeySize]byte
	for i := range key {
		key[i] = byte(i + 1)
	}
	c1, err := NewCipher(key[:], id1)
	if err != nil {
		t.Fatal(err)
	}
	c2, err := NewCipher(key[:], id2)
	if err != nil {
		t.Fatal(err)
	}

	// Encrypted cipher against unencrypted store -> ErrInvalidKey.
	if _, _, err := RecoverWithCipher(uA[:], uB[:], c1); !errors.Is(err, ErrInvalidKey) {
		t.Fatalf("RecoverWithCipher(c1 on unencrypted) = %v, want ErrInvalidKey", err)
	}

	// 2. Encrypted slots with matching Cipher (zero allocations on steady path).
	var eA, eB [EncryptedSlotSize]byte
	emA := Meta{Version: FormatVersion, UnitSize: 4096, Seq: 8, HighWater: 20, Root: 9, Flags: FlagEncrypted, StoreID: id1}
	emB := Meta{Version: FormatVersion, UnitSize: 4096, Seq: 9, HighWater: 24, Root: 11, Flags: FlagEncrypted, StoreID: id1}
	if err := EncodeMetaSlot(eA[:], 0, emA, c1); err != nil {
		t.Fatal(err)
	}
	if err := EncodeMetaSlot(eB[:], 1, emB, c1); err != nil {
		t.Fatal(err)
	}
	gotEnc, slotEnc, err := RecoverWithCipher(eA[:], eB[:], c1)
	if err != nil || slotEnc != 1 || gotEnc != emB {
		t.Fatalf("RecoverWithCipher(encrypted) = (%+v, %d, %v), want (%+v, 1, nil)", gotEnc, slotEnc, err, emB)
	}
	if _, _, err := RecoverWithCipher(eA[:], eB[:], nil); !errors.Is(err, ErrInvalidKey) {
		t.Fatalf("RecoverWithCipher(nil on encrypted) = %v, want ErrInvalidKey", err)
	}
	if _, _, err := RecoverWithCipher(eA[:], eB[:], c2); !errors.Is(err, ErrTamperedMeta) {
		t.Fatalf("RecoverWithCipher(mismatched salt) = %v, want ErrTamperedMeta", err)
	}
}

func TestSlotEncodedSizeAndEnvelopeValidMatrix(t *testing.T) {
	key := bytes.Repeat([]byte{0x3c}, KeySize)
	c, err := NewRandomCipher(key)
	if err != nil {
		t.Fatal(err)
	}
	if got := SlotEncodedSize(nil); got != SlotSize {
		t.Fatalf("SlotEncodedSize(nil) = %d, want %d", got, SlotSize)
	}
	if got := SlotEncodedSize(c); got != EncryptedSlotSize {
		t.Fatalf("SlotEncodedSize(cipher) = %d, want %d", got, EncryptedSlotSize)
	}

	sid, err := NewStoreID()
	if err != nil {
		t.Fatal(err)
	}
	plainMeta := Meta{
		Version:   FormatVersion,
		UnitSize:  4096,
		Seq:       7,
		HighWater: 16,
		Root:      3,
		Flags:     FlagChecksums,
		StoreID:   sid,
	}
	var plainSlot [EncryptedSlotSize]byte
	if err := EncodeMetaSlot(plainSlot[:SlotSize], 0, plainMeta, nil); err != nil {
		t.Fatal(err)
	}
	if !SlotEnvelopeValid(plainSlot[:SlotSize]) {
		t.Fatal("SlotEnvelopeValid(valid plain slot) = false, want true")
	}
	if !SlotEnvelopeValid(plainSlot[:]) {
		t.Fatal("SlotEnvelopeValid(valid plain slot in 152B buffer) = false, want true")
	}
	if SlotEnvelopeValid(plainSlot[:SlotSize-1]) {
		t.Fatal("SlotEnvelopeValid(truncated plain slot) = true, want false")
	}

	for _, off := range []int{0, 8, 20, 95} {
		corrupt := plainSlot
		corrupt[off] ^= 0x01
		if SlotEnvelopeValid(corrupt[:SlotSize]) {
			t.Fatalf("SlotEnvelopeValid(plain corrupted at %d) = true, want false", off)
		}
	}

	encMeta := Meta{
		Version:   FormatVersion,
		UnitSize:  4096,
		Seq:       11,
		HighWater: 32,
		Root:      9,
		StoreID:   c.Salt(),
	}
	var encSlot [EncryptedSlotSize]byte
	if err := EncodeMetaSlot(encSlot[:], 1, encMeta, c); err != nil {
		t.Fatal(err)
	}
	if !SlotEnvelopeValid(encSlot[:]) {
		t.Fatal("SlotEnvelopeValid(valid encrypted slot) = false, want true")
	}
	if SlotEnvelopeValid(encSlot[:EncryptedSlotSize-1]) {
		t.Fatal("SlotEnvelopeValid(truncated encrypted slot) = true, want false")
	}
	for _, off := range []int{0, 16, 88, 96, 120, 151} {
		corrupt := encSlot
		corrupt[off] ^= 0x80
		if SlotEnvelopeValid(corrupt[:]) {
			t.Fatalf("SlotEnvelopeValid(encrypted corrupted at %d) = true, want false", off)
		}
	}
}
