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

	got, slot, both, err := RecoverSlots(uA[:], uB[:], nil)
	if err != nil || !both || slot != 1 || got != mB {
		t.Fatalf("RecoverSlots(unencrypted) = (%+v, %d, %v, %v), want (%+v, 1, true, nil)", got, slot, both, err, mB)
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
	if _, _, _, err := RecoverSlots(uA[:], uB[:], c1); !errors.Is(err, ErrInvalidKey) {
		t.Fatalf("RecoverSlots(c1 on unencrypted) = %v, want ErrInvalidKey", err)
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
	gotEnc, slotEnc, bothEnc, err := RecoverSlots(eA[:], eB[:], c1)
	if err != nil || !bothEnc || slotEnc != 1 || gotEnc != emB {
		t.Fatalf("RecoverSlots(encrypted) = (%+v, %d, %v, %v), want (%+v, 1, true, nil)", gotEnc, slotEnc, bothEnc, err, emB)
	}
	if _, _, _, err := RecoverSlots(eA[:], eB[:], nil); !errors.Is(err, ErrInvalidKey) {
		t.Fatalf("RecoverSlots(nil on encrypted) = %v, want ErrInvalidKey", err)
	}
	if _, _, _, err := RecoverSlots(eA[:], eB[:], c2); !errors.Is(err, ErrTamperedMeta) {
		t.Fatalf("RecoverSlots(mismatched salt) = %v, want ErrTamperedMeta", err)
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
	if ok, enc := checkSlotEnvelope(plainSlot[:SlotSize]); !ok || enc {
		t.Fatalf("checkSlotEnvelope(valid plain slot) = (%v, %v), want (true, false)", ok, enc)
	}
	if ok, enc := checkSlotEnvelope(plainSlot[:]); !ok || enc {
		t.Fatalf("checkSlotEnvelope(valid plain slot in 152B buffer) = (%v, %v), want (true, false)", ok, enc)
	}
	if ok, enc := checkSlotEnvelope(plainSlot[:SlotSize-1]); ok || enc {
		t.Fatalf("checkSlotEnvelope(truncated plain slot) = (%v, %v), want (false, false)", ok, enc)
	}

	for _, off := range []int{0, 8, 20, 95} {
		corrupt := plainSlot
		corrupt[off] ^= 0x01
		if ok, enc := checkSlotEnvelope(corrupt[:SlotSize]); ok || enc {
			t.Fatalf("checkSlotEnvelope(plain corrupted at %d) = (%v, %v), want (false, false)", off, ok, enc)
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
	if ok, enc := checkSlotEnvelope(encSlot[:]); !ok || !enc {
		t.Fatalf("checkSlotEnvelope(valid encrypted slot) = (%v, %v), want (true, true)", ok, enc)
	}
	if ok, enc := checkSlotEnvelope(encSlot[:EncryptedSlotSize-1]); ok || enc {
		t.Fatalf("checkSlotEnvelope(truncated encrypted slot) = (%v, %v), want (false, false)", ok, enc)
	}
	for _, off := range []int{0, 16, 88, 96, 120, 151} {
		corrupt := encSlot
		corrupt[off] ^= 0x80
		if ok, enc := checkSlotEnvelope(corrupt[:]); ok || enc {
			t.Fatalf("checkSlotEnvelope(encrypted corrupted at %d) = (%v, %v), want (false, false)", off, ok, enc)
		}
	}
}

func resealEncrypted(b []byte) {
	binary.LittleEndian.PutUint64(b[88:96], encryptedMetaDigest(b))
}

func TestRecoverSlotsAndRecoverStoreSlotsMatrix(t *testing.T) {
	id1, err := NewStoreID()
	if err != nil {
		t.Fatal(err)
	}
	id2, err := NewStoreID()
	if err != nil {
		t.Fatal(err)
	}
	key1 := bytes.Repeat([]byte{0x41}, KeySize)
	key2 := bytes.Repeat([]byte{0x82}, KeySize)
	c1, err := NewCipher(key1, id1)
	if err != nil {
		t.Fatal(err)
	}
	c2, err := NewCipher(key1, id2)
	if err != nil {
		t.Fatal(err)
	}
	cWrong, err := NewCipher(key2, id1)
	if err != nil {
		t.Fatal(err)
	}

	mkPlain := func(seq uint64, id [StoreIDSize]byte) [EncryptedSlotSize]byte {
		var buf [EncryptedSlotSize]byte
		EncodeMeta(buf[:SlotSize], Meta{
			Version: FormatVersion, UnitSize: 4096, Seq: seq, HighWater: 8 + seq,
			Root: 2 + seq, Flags: FlagChecksums, StoreID: id,
		})
		return buf
	}
	mkEnc := func(slotIdx int, seq uint64, c *Cipher) [EncryptedSlotSize]byte {
		var buf [EncryptedSlotSize]byte
		if err := EncodeMetaSlot(buf[:], slotIdx, Meta{
			Version: FormatVersion, UnitSize: 4096, Seq: seq, HighWater: 8 + seq,
			Root: 2 + seq, Flags: FlagEncrypted | FlagLeakPending, StoreID: c.Salt(),
		}, c); err != nil {
			t.Fatal(err)
		}
		return buf
	}

	var zeroSlot [EncryptedSlotSize]byte
	pA4 := mkPlain(4, id1)
	pB5 := mkPlain(5, id1)
	pA6 := mkPlain(6, id1)
	pB6 := mkPlain(6, id1)
	pTorn := pB5
	pTorn[88] ^= 0x01
	pOtherB := mkPlain(5, id2)

	pBadRes := mkPlain(3, id1)
	pBadRes[60] = 1
	reseal(pBadRes[:SlotSize])

	pBadFlag := mkPlain(3, id1)
	binary.LittleEndian.PutUint64(pBadFlag[64:72], FlagChecksums|(1<<9))
	reseal(pBadFlag[:SlotSize])

	eA4 := mkEnc(0, 4, c1)
	eB5 := mkEnc(1, 5, c1)
	eA6 := mkEnc(0, 6, c1)
	eB6 := mkEnc(1, 6, c1)
	eTorn := eB5
	eTorn[88] ^= 0x01
	eOtherB := mkEnc(1, 5, c2)

	eBadKC := eB5
	eBadKC[96] ^= 0xFF
	resealEncrypted(eBadKC[:])

	eBadTag := eB5
	eBadTag[140] ^= 0xFF
	resealEncrypted(eBadTag[:])

	// Craft AEAD-authenticated encrypted slot with non-zero reserved [44:48].
	var eBadRes [EncryptedSlotSize]byte
	{
		sc := c1.getScratch()
		gcm, gerr := c1.aead.NextNonce(&sc.nonce)
		if gerr != nil {
			t.Fatal(gerr)
		}
		flags := uint64(FlagEncrypted)
		binary.LittleEndian.PutUint64(sc.plain[0:8], 7)
		binary.LittleEndian.PutUint64(sc.plain[8:16], 16)
		binary.LittleEndian.PutUint32(sc.plain[44:48], 1) // non-zero reserved
		aad := c1.putMetaAAD(&sc.aad, 0, flags, 4096, FormatVersion)
		gcm.Seal(sc.sealed[:0], sc.nonce[12:24], sc.plain[:], aad)
		binary.LittleEndian.PutUint64(eBadRes[0:8], magicLE)
		binary.LittleEndian.PutUint32(eBadRes[8:12], FormatVersion)
		binary.LittleEndian.PutUint32(eBadRes[12:16], 4096)
		copy(eBadRes[16:64], sc.sealed[0:48])
		binary.LittleEndian.PutUint64(eBadRes[64:72], flags)
		copy(eBadRes[72:88], c1.salt[:])
		copy(eBadRes[96:112], c1.keyCheck[:])
		copy(eBadRes[112:136], sc.nonce[:])
		copy(eBadRes[136:152], sc.sealed[48:64])
		clear(sc.plain[:])
		c1.putScratch(sc)
		resealEncrypted(eBadRes[:])
	}

	// Craft AEAD-authenticated encrypted slot carrying disallowed flag bits.
	var eBadFlags [EncryptedSlotSize]byte
	{
		sc := c1.getScratch()
		gcm, gerr := c1.aead.NextNonce(&sc.nonce)
		if gerr != nil {
			t.Fatal(gerr)
		}
		flags := uint64(FlagEncrypted | FlagChecksums)
		binary.LittleEndian.PutUint64(sc.plain[0:8], 7)
		binary.LittleEndian.PutUint64(sc.plain[8:16], 16)
		aad := c1.putMetaAAD(&sc.aad, 0, flags, 4096, FormatVersion)
		gcm.Seal(sc.sealed[:0], sc.nonce[12:24], sc.plain[:], aad)
		binary.LittleEndian.PutUint64(eBadFlags[0:8], magicLE)
		binary.LittleEndian.PutUint32(eBadFlags[8:12], FormatVersion)
		binary.LittleEndian.PutUint32(eBadFlags[12:16], 4096)
		copy(eBadFlags[16:64], sc.sealed[0:48])
		binary.LittleEndian.PutUint64(eBadFlags[64:72], flags)
		copy(eBadFlags[72:88], c1.salt[:])
		copy(eBadFlags[96:112], c1.keyCheck[:])
		copy(eBadFlags[112:136], sc.nonce[:])
		copy(eBadFlags[136:152], sc.sealed[48:64])
		clear(sc.plain[:])
		c1.putScratch(sc)
		resealEncrypted(eBadFlags[:])
	}

	type tc struct {
		name      string
		a, b      [EncryptedSlotSize]byte
		cipher    *Cipher
		key       []byte
		skipStore bool
		wantSeq   uint64
		wantSlot  int
		wantBoth  bool
		wantErr   error
	}
	cases := []tc{
		{name: "plain-single-A", a: pA4, b: zeroSlot, wantSeq: 4, wantSlot: 0, wantBoth: false},
		{name: "plain-single-B-torn-A", a: pTorn, b: pB5, wantSeq: 5, wantSlot: 1, wantBoth: false},
		{name: "plain-both-B-newer", a: pA4, b: pB5, wantSeq: 5, wantSlot: 1, wantBoth: true},
		{name: "plain-both-A-newer", a: pA6, b: pB5, wantSeq: 6, wantSlot: 0, wantBoth: true},
		{name: "plain-tie-picks-A", a: pA6, b: pB6, wantSeq: 6, wantSlot: 0, wantBoth: true},
		{name: "plain-neither-valid", a: pTorn, b: zeroSlot, wantErr: ErrNoValidMeta},
		{name: "plain-reserved-nonzero-sibling", a: pBadRes, b: pB5, wantErr: ErrMetaStructure},
		{name: "plain-bad-flags-sibling", a: pBadFlag, b: pB5, wantErr: ErrMetaStructure},
		{name: "plain-storeid-mismatch", a: pA4, b: pOtherB, wantErr: ErrTamperedMeta},
		{name: "plain-unexpected-cipher-or-key", a: pA4, b: pB5, cipher: c1, key: key1, wantErr: ErrInvalidKey},

		{name: "enc-single-A", a: eA4, b: zeroSlot, cipher: c1, key: key1, wantSeq: 4, wantSlot: 0, wantBoth: false},
		{name: "enc-single-B-torn-A", a: eTorn, b: eB5, cipher: c1, key: key1, wantSeq: 5, wantSlot: 1, wantBoth: false},
		{name: "enc-both-B-newer", a: eA4, b: eB5, cipher: c1, key: key1, wantSeq: 5, wantSlot: 1, wantBoth: true},
		{name: "enc-both-A-newer", a: eA6, b: eB5, cipher: c1, key: key1, wantSeq: 6, wantSlot: 0, wantBoth: true},
		{name: "enc-tie-picks-A", a: eA6, b: eB6, cipher: c1, key: key1, wantSeq: 6, wantSlot: 0, wantBoth: true},
		{name: "enc-missing-cipher-or-key", a: eA4, b: eB5, cipher: nil, key: nil, wantErr: ErrInvalidKey},
		{name: "enc-wrong-key", a: eA4, b: eB5, cipher: cWrong, key: key2, wantErr: ErrInvalidKey},
		{name: "enc-storeid-mismatch-right-key", a: eA4, b: eOtherB, cipher: c1, key: key1, wantErr: ErrTamperedMeta},
		{name: "enc-storeid-mismatch-wrong-key", a: eA4, b: eOtherB, key: key2, skipStore: false, cipher: nil, wantErr: ErrInvalidKey},
		{name: "enc-tampered-sibling-keycheck", a: eA4, b: eBadKC, cipher: c1, key: key1, wantErr: ErrTamperedMeta},
		{name: "enc-tampered-aead-tag", a: eA4, b: eBadTag, cipher: c1, key: key1, wantErr: ErrTamperedMeta},
		{name: "enc-reserved-nonzero-inside-aead", a: eBadRes, b: eB5, cipher: c1, key: key1, wantErr: ErrMetaStructure},
		{name: "enc-bad-flags-inside-aead", a: eBadFlags, b: eB5, cipher: c1, key: key1, wantErr: ErrMetaStructure},
		{name: "mixed-plain-and-enc", a: pA4, b: eB5, cipher: c1, key: key1, wantErr: ErrTamperedMeta},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if !(c.name == "enc-storeid-mismatch-wrong-key") {
				aCopy, bCopy := c.a, c.b
				m, slot, both, err := RecoverSlots(aCopy[:], bCopy[:], c.cipher)
				if aCopy != c.a || bCopy != c.b {
					t.Fatal("RecoverSlots mutated caller slot slices")
				}
				if c.wantErr != nil {
					if !errors.Is(err, c.wantErr) || both {
						t.Fatalf("RecoverSlots = (seq=%d, slot=%d, both=%v, err=%v), want err=%v both=false", m.Seq, slot, both, err, c.wantErr)
					}
				} else if err != nil || m.Seq != c.wantSeq || slot != c.wantSlot || both != c.wantBoth {
					t.Fatalf("RecoverSlots = (seq=%d, slot=%d, both=%v, err=%v), want (seq=%d, slot=%d, both=%v, nil)",
						m.Seq, slot, both, err, c.wantSeq, c.wantSlot, c.wantBoth)
				}
			}
			if !c.skipStore {
				aCopy, bCopy := c.a, c.b
				m, slot, _, both, err := RecoverStoreSlots(aCopy[:], bCopy[:], c.key)
				if aCopy != c.a || bCopy != c.b {
					t.Fatal("RecoverStoreSlots mutated caller slot slices")
				}
				if c.wantErr != nil {
					if !errors.Is(err, c.wantErr) || both {
						t.Fatalf("RecoverStoreSlots = (seq=%d, slot=%d, both=%v, err=%v), want err=%v both=false", m.Seq, slot, both, err, c.wantErr)
					}
				} else if err != nil || m.Seq != c.wantSeq || slot != c.wantSlot || both != c.wantBoth {
					t.Fatalf("RecoverStoreSlots = (seq=%d, slot=%d, both=%v, err=%v), want (seq=%d, slot=%d, both=%v, nil)",
						m.Seq, slot, both, err, c.wantSeq, c.wantSlot, c.wantBoth)
				}
			}
		})
	}

	if _, _, _, both, err := RecoverStoreSlots(eA4[:], eB5[:], []byte{1, 2, 3}); !errors.Is(err, ErrInvalidKey) || both {
		t.Fatalf("RecoverStoreSlots(short key) = (both=%v, err=%v), want (false, ErrInvalidKey)", both, err)
	}
}
