package file

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"testing"

	"github.com/greatliontech/xaes"
	"pgregory.net/rapid"
)

func mustHex(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// TestXAES256GCMOfficialC2SPVectors verifies exact byte-for-byte conformance
// against both official C2SP XAES-256-GCM test vectors (https://c2sp.org/XAES-256-GCM),
// covering both MSB(L)==0 (key 0x01*32) and MSB(L)==1 GF(2^128) 0x87 reduction
// (key 0x03*32) as well as empty and non-empty AAD.
func TestXAES256GCMOfficialC2SPVectors(t *testing.T) {
	// Vector 1: K = 01*32, N = "ABCDEFGHIJKLMNOPQRSTUVWX", P = "XAES-256-GCM", AAD = ""
	k1Key := bytes.Repeat([]byte{0x01}, KeySize)
	c1, err := NewCipher(k1Key, [SaltSize]byte{})
	if err != nil {
		t.Fatal(err)
	}
	nonce1 := []byte("ABCDEFGHIJKLMNOPQRSTUVWX")
	plain1 := []byte("XAES-256-GCM")
	wantCT1 := mustHex(t, "ce546ef63c9cc60765923609b33a9a1974e96e52daf2fcf7075e2271")
	gotCT1 := c1.aead.SealWithNonce(nil, nonce1, plain1, nil)
	if !bytes.Equal(gotCT1, wantCT1) {
		t.Fatalf("vector 1 ciphertext = %x, want %x", gotCT1, wantCT1)
	}
	dec1, err := c1.aead.Open(nil, nonce1, gotCT1, nil)
	if err != nil || !bytes.Equal(dec1, plain1) {
		t.Fatalf("vector 1 open = (%q, %v), want %q", dec1, err, plain1)
	}

	// Vector 2: K = 03*32 (exercises MSB(L)==1 -> 0x87 reduction), AAD = "c2sp.org/XAES-256-GCM"
	k2Key := bytes.Repeat([]byte{0x03}, KeySize)
	c2, err := NewCipher(k2Key, [SaltSize]byte{})
	if err != nil {
		t.Fatal(err)
	}
	aad2 := []byte("c2sp.org/XAES-256-GCM")
	wantCT2 := mustHex(t, "986ec1832593df5443a179437fd083bf3fdb41abd740a21f71eb769d")
	gotCT2 := c2.aead.SealWithNonce(nil, nonce1, plain1, aad2)
	if !bytes.Equal(gotCT2, wantCT2) {
		t.Fatalf("vector 2 ciphertext = %x, want %x", gotCT2, wantCT2)
	}
	dec2, err := c2.aead.Open(nil, nonce1, gotCT2, aad2)
	if err != nil || !bytes.Equal(dec2, plain1) {
		t.Fatalf("vector 2 open = (%q, %v), want %q", dec2, err, plain1)
	}
	if _, err := c2.aead.Open(nil, nonce1, gotCT2, []byte("wrong-aad")); !errors.Is(err, xaes.ErrOpen) {
		t.Fatalf("wrong AAD err = %v, want xaes.ErrOpen", err)
	}
}

// TestKeyValidationBoundaryTable pins key-length validation and caller key-zeroing isolation.
func TestKeyValidationBoundaryTable(t *testing.T) {
	for _, tc := range []struct {
		len       int
		validOpt  bool
		validCiph bool
	}{
		{0, true, false},
		{1, false, false},
		{15, false, false},
		{16, false, false},
		{31, false, false},
		{32, true, true},
		{33, false, false},
		{64, false, false},
	} {
		k := bytes.Repeat([]byte{0x42}, tc.len)
		err := ValidateKeyLength(k)
		if (err == nil) != tc.validOpt {
			t.Fatalf("len=%d: ValidateKeyLength err=%v, wantValid=%v", tc.len, err, tc.validOpt)
		}
		if err != nil && !errors.Is(err, ErrInvalidKey) {
			t.Fatalf("len=%d: err=%v does not wrap ErrInvalidKey", tc.len, err)
		}
		_, cerr := NewCipher(k, [SaltSize]byte{1, 2, 3})
		if (cerr == nil) != tc.validCiph {
			t.Fatalf("len=%d: NewCipher err=%v, wantValid=%v", tc.len, cerr, tc.validCiph)
		}
		_, rerr := NewRandomCipher(k)
		if (rerr == nil) != tc.validCiph {
			t.Fatalf("len=%d: NewRandomCipher err=%v, wantValid=%v", tc.len, rerr, tc.validCiph)
		}
	}

	// Zeroing the caller's key slice after NewCipher must not disturb the Cipher.
	callerKey := bytes.Repeat([]byte{0x7a}, KeySize)
	c, err := NewRandomCipher(callerKey)
	if err != nil {
		t.Fatal(err)
	}
	savedKey := bytes.Clone(callerKey)
	clear(callerKey)

	var slot [EncryptedSlotSize]byte
	want := Meta{Version: FormatVersion, UnitSize: 4096, Seq: 9, HighWater: 42, Root: 7, Flags: FlagEncrypted | FlagLeakPending, StoreID: c.Salt()}
	if err := EncodeMetaSlot(slot[:], 0, want, c); err != nil {
		t.Fatal(err)
	}
	got, idx, _, err := RecoverStore(slot[:], make([]byte, EncryptedSlotSize), savedKey)
	if err != nil || idx != 0 || got != want {
		t.Fatalf("RecoverStore after caller key zeroing = (%+v, %d, %v), want (%+v, 0, nil)", got, idx, err, want)
	}

	// Pin wire-level domain strings ("pando-v1-keycheck", "pnd1-meta", "pnd1")
	// against an independent HMAC-SHA256 + xaes.New oracle.
	salt := c.Salt()
	mac := hmac.New(sha256.New, savedKey)
	mac.Write([]byte("pando-v1-keycheck"))
	mac.Write(salt[:])
	wantKC := mac.Sum(nil)[:KeyCheckSize]
	if gotKC := c.KeyCheck(); !bytes.Equal(gotKC[:], wantKC) || !bytes.Equal(slot[96:112], wantKC) {
		t.Fatalf("keyCheck = %x / slot %x, want independent HMAC %x", gotKC, slot[96:112], wantKC)
	}

	rawAEAD, err := xaes.New(savedKey)
	if err != nil {
		t.Fatal(err)
	}
	var metaAAD [42]byte
	copy(metaAAD[0:9], "pnd1-meta")
	copy(metaAAD[9:25], salt[:])
	metaAAD[25] = 0
	binary.LittleEndian.PutUint64(metaAAD[26:34], want.Flags)
	binary.LittleEndian.PutUint32(metaAAD[34:38], want.UnitSize)
	binary.LittleEndian.PutUint32(metaAAD[38:42], want.Version)
	metaCT := append(bytes.Clone(slot[16:64]), slot[136:152]...)
	metaPlain, err := rawAEAD.Open(nil, slot[112:136], metaCT, metaAAD[:])
	if err != nil || len(metaPlain) != 48 || binary.LittleEndian.Uint64(metaPlain[0:8]) != want.Seq {
		t.Fatalf("independent literal pnd1-meta AAD open = (%x, %v)", metaPlain, err)
	}

	framePlain := bytes.Repeat([]byte{0x5c}, 4096)
	frameCT := make([]byte, 4096)
	if err := c.SealFrame(frameCT, framePlain, 13, 1); err != nil {
		t.Fatal(err)
	}
	var dataAAD [33]byte
	copy(dataAAD[0:4], "pnd1")
	copy(dataAAD[4:20], salt[:])
	dataAAD[20] = 0x01
	binary.LittleEndian.PutUint64(dataAAD[21:29], 13)
	binary.LittleEndian.PutUint32(dataAAD[29:33], 1)
	bodyLen := 4096 - AEADOverhead
	decFrame, err := rawAEAD.Open(nil, frameCT[bodyLen+TagSize:4096], frameCT[:bodyLen+TagSize], dataAAD[:])
	if err != nil || !bytes.Equal(decFrame, framePlain[:bodyLen]) {
		t.Fatalf("independent literal pnd1 frame AAD open failed: %v", err)
	}
}

// TestPropEncryptedMetaAndDomainAAD quantifies encrypted meta-slot arbitration,
// failure partitioning (ErrNoValidMeta vs ErrInvalidKey vs ErrTamperedMeta),
// and frame/overflow-body domain-separated AAD authentication.
func TestPropEncryptedMetaAndDomainAAD(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		key1 := rapid.SliceOfN(rapid.Byte(), KeySize, KeySize).Draw(t, "key1")
		key2 := bytes.Clone(key1)
		key2[0] ^= 0x01

		c1, err := NewRandomCipher(key1)
		if err != nil {
			t.Fatal(err)
		}
		cOtherStore, err := NewRandomCipher(key1)
		if err != nil {
			t.Fatal(err)
		}

		// 1. Encrypted meta round-trip, dual-slot arbitration, and tamper/key checks.
		mA := genMeta(t)
		mA.Flags = FlagEncrypted
		mA.StoreID = c1.Salt()
		if rapid.Bool().Draw(t, "leakA") {
			mA.Flags |= FlagLeakPending
		}
		mB := genMeta(t)
		mB.Flags = FlagEncrypted
		mB.StoreID = c1.Salt()
		if rapid.Bool().Draw(t, "leakB") {
			mB.Flags |= FlagLeakPending
		}
		if rapid.Bool().Draw(t, "forceTie") {
			mB.Seq = mA.Seq
		}

		var sA, sB [EncryptedSlotSize]byte
		if err := EncodeMetaSlot(sA[:], 0, mA, c1); err != nil {
			t.Fatal(err)
		}
		if err := EncodeMetaSlot(sB[:], 1, mB, c1); err != nil {
			t.Fatal(err)
		}
		if !HasMagic(sA[:]) || ClassifyMeta(sA[:]) != FormatVersion {
			t.Fatal("encrypted slot lost cleartext magic/version gate")
		}

		got, slot, recC, err := RecoverStore(sA[:], sB[:], key1)
		if err != nil || recC == nil || recC.Salt() != c1.Salt() {
			t.Fatalf("RecoverStore valid = (%+v, %d, %v)", got, slot, err)
		}
		wantSlot, wantMeta := 0, mA
		if mB.Seq > mA.Seq {
			wantSlot, wantMeta = 1, mB
		}
		if slot != wantSlot || got != wantMeta {
			t.Fatalf("RecoverStore got (%+v, %d), want (%+v, %d)", got, slot, wantMeta, wantSlot)
		}

		// Missing key -> ErrInvalidKey; wrong key -> ErrInvalidKey.
		if _, _, _, err := RecoverStore(sA[:], sB[:], nil); !errors.Is(err, ErrInvalidKey) {
			t.Fatalf("missing key err = %v, want ErrInvalidKey", err)
		}
		if _, _, _, err := RecoverStore(sA[:], sB[:], key2); !errors.Is(err, ErrInvalidKey) {
			t.Fatalf("wrong key err = %v, want ErrInvalidKey", err)
		}

		// Single-slot outer damage (including in StoreID [72:88] or KeyCheck [96:112])
		// fails outer XXH3 and recovers cleanly from the healthy sibling!
		tornPos := rapid.IntRange(12, EncryptedSlotSize-1).Draw(t, "tornPos")
		tornA := sA
		tornA[tornPos] ^= rapid.ByteMin(1).Draw(t, "tornDelta")
		if gotB, idx, _, err := RecoverStore(tornA[:], sB[:], key1); err != nil || idx != 1 || gotB != mB {
			t.Fatalf("tornA recovery = (%+v, %d, %v), want (%+v, 1, nil)", gotB, idx, err, mB)
		}

		// Both slots outer-damaged -> ErrNoValidMeta (never falsely ErrInvalidKey!).
		tornB := sB
		tornB[tornPos] ^= 0x80
		if _, _, _, err := RecoverStore(tornA[:], tornB[:], key2); !errors.Is(err, ErrNoValidMeta) {
			t.Fatalf("dual torn slots with wrong key = %v, want ErrNoValidMeta", err)
		}

		// Slot B transplanted into Slot A (outer XXH3 already valid!) fails slotIdx AAD -> ErrTamperedMeta!
		if _, _, _, err := RecoverStore(sB[:], sB[:], key1); !errors.Is(err, ErrTamperedMeta) {
			t.Fatalf("slot B->A transplant = %v, want ErrTamperedMeta", err)
		}

		// Ciphertext byte tampered + outer XXH3 resealed -> passes KeyCheck, fails GCM -> ErrTamperedMeta!
		forgedA := sA
		forgedA[24] ^= 0x01
		binary.LittleEndian.PutUint64(forgedA[88:96], encryptedMetaDigest(forgedA[:]))
		if _, _, _, err := RecoverStore(forgedA[:], sB[:], key1); !errors.Is(err, ErrTamperedMeta) {
			t.Fatalf("resealed ciphertext tamper = %v, want ErrTamperedMeta", err)
		}

		// Cross-store slot transplant (different StoreID/Salt, same key1) -> ErrTamperedMeta!
		// Missing key or wrong key2 on cross-store slots must still return ErrInvalidKey (never ErrTamperedMeta).
		var otherB [EncryptedSlotSize]byte
		mOtherB := mB
		mOtherB.StoreID = cOtherStore.Salt()
		if err := EncodeMetaSlot(otherB[:], 1, mOtherB, cOtherStore); err != nil {
			t.Fatal(err)
		}
		if _, _, _, err := RecoverStore(sA[:], otherB[:], key1); !errors.Is(err, ErrTamperedMeta) {
			t.Fatalf("cross-store slot transplant = %v, want ErrTamperedMeta", err)
		}
		if _, _, _, err := RecoverStore(sA[:], otherB[:], nil); !errors.Is(err, ErrInvalidKey) {
			t.Fatalf("cross-store encrypted slots without key = %v, want ErrInvalidKey", err)
		}
		if _, _, _, err := RecoverStore(sA[:], otherB[:], key2); !errors.Is(err, ErrInvalidKey) {
			t.Fatalf("cross-store encrypted slots with wrong key = %v, want ErrInvalidKey", err)
		}

		// EncodeMetaSlot must panic when non-zero Meta.StoreID disagrees with Cipher.Salt.
		func() {
			defer func() {
				if recover() == nil {
					t.Fatal("EncodeMetaSlot with mismatched non-zero Meta.StoreID did not panic")
				}
			}()
			_ = EncodeMetaSlot(otherB[:], 1, mB, cOtherStore)
		}()

		// Unencrypted slot opened with key -> ErrInvalidKey; mixed plain+encrypted -> ErrTamperedMeta;
		// unencrypted cross-store slot transplant (different StoreID) -> ErrTamperedMeta (or ErrInvalidKey if key supplied)!
		plainMetaA := Meta{Version: FormatVersion, UnitSize: 4096, Seq: 3, HighWater: 2, Flags: FlagChecksums, StoreID: c1.Salt()}
		plainSlot := mkSlot(plainMetaA)
		plainOtherB := mkSlot(Meta{Version: FormatVersion, UnitSize: 4096, Seq: 4, HighWater: 2, Flags: FlagChecksums, StoreID: cOtherStore.Salt()})
		if _, _, _, err := RecoverStore(plainSlot, make([]byte, SlotSize), key1); !errors.Is(err, ErrInvalidKey) {
			t.Fatalf("plain store with key = %v, want ErrInvalidKey", err)
		}
		if _, _, _, err := RecoverStore(plainSlot, plainOtherB, key1); !errors.Is(err, ErrInvalidKey) {
			t.Fatalf("plain StoreID-mismatch store with key = %v, want ErrInvalidKey", err)
		}
		if _, _, _, err := RecoverStore(plainSlot, sB[:], key1); !errors.Is(err, ErrTamperedMeta) {
			t.Fatalf("mixed plain+encrypted slots = %v, want ErrTamperedMeta", err)
		}
		if _, _, _, err := RecoverStore(plainSlot, plainOtherB, nil); !errors.Is(err, ErrTamperedMeta) {
			t.Fatalf("unencrypted cross-store StoreID mismatch = %v, want ErrTamperedMeta", err)
		}
		if gotPlain, plainIdx, plainC, err := RecoverStore(plainSlot, make([]byte, SlotSize), nil); err != nil || plainIdx != 0 || plainC != nil || gotPlain != plainMetaA {
			t.Fatalf("unencrypted RecoverStore single-slot = (%+v, %d, %v, %v)", gotPlain, plainIdx, plainC, err)
		}

		// 2. Frame & OverflowBody AAD binding (domain, firstUnit, unitCount, store salt).
		units := uint32(rapid.SampledFrom([]int{1, 2, 4}).Draw(t, "units"))
		firstUnit := rapid.Uint64Range(2, 1<<20).Draw(t, "firstUnit")
		fLen := int(units) * 4096
		plain := bytes.Repeat([]byte{rapid.Byte().Draw(t, "fill")}, fLen)
		origPlain := bytes.Clone(plain)
		ct := make([]byte, fLen)
		if err := c1.SealFrame(ct, plain, firstUnit, units); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(plain, origPlain) {
			t.Fatal("SealFrame mutated input plaintext")
		}
		out := bytes.Repeat([]byte{0xff}, fLen)
		if err := c1.OpenFrame(out, ct, firstUnit, units); err != nil {
			t.Fatalf("OpenFrame valid: %v", err)
		}
		if !bytes.Equal(out[:fLen-AEADOverhead], plain[:fLen-AEADOverhead]) {
			t.Fatal("OpenFrame payload mismatch")
		}
		for i := fLen - AEADOverhead; i < fLen; i++ {
			if out[i] != 0 {
				t.Fatalf("OpenFrame trailing byte %d = %#x, want 0", i, out[i])
			}
		}
		// Wrong unit ID, wrong unit count, wrong store salt, or flipped bit must fail.
		if err := c1.OpenFrame(out, ct, firstUnit+1, units); !errors.Is(err, ErrAuthFailed) {
			t.Fatalf("wrong firstUnit accepted: %v", err)
		}
		if units > 1 {
			if err := c1.OpenFrame(out[:4096], ct[:4096], firstUnit, 1); !errors.Is(err, ErrAuthFailed) {
				t.Fatalf("truncated unitCount accepted: %v", err)
			}
		}
		if err := cOtherStore.OpenFrame(out, ct, firstUnit, units); !errors.Is(err, ErrAuthFailed) {
			t.Fatalf("cross-store frame transplant accepted: %v", err)
		}

		// OverflowBody round-trip and domain separation against Frame.
		var auth [AEADOverhead]byte
		bodyCT := make([]byte, fLen, fLen+TagSize)
		if err := c1.SealOverflowBody(bodyCT, plain, auth[:], firstUnit, units); err != nil {
			t.Fatal(err)
		}
		bodyOut := make([]byte, fLen)
		if err := c1.OpenOverflowBody(bodyOut, bodyCT, auth[:], firstUnit, units); err != nil || !bytes.Equal(bodyOut, plain) {
			t.Fatalf("OpenOverflowBody valid: %v", err)
		}
		if err := c1.OpenOverflowBody(bodyOut, bodyCT, auth[:], firstUnit+1, units); !errors.Is(err, ErrAuthFailed) {
			t.Fatalf("OpenOverflowBody wrong unit accepted: %v", err)
		}

		// Cross-domain splice: repack a sealed Frame (Tag[16] || Nonce[24]) as
		// an OverflowBody (Nonce[24] || Tag[16]) at the same (firstUnit, units),
		// and vice versa; domain byte (0x01 vs 0x02) in AAD must reject both.
		bodyLen := fLen - AEADOverhead
		var splicedAuth [AEADOverhead]byte
		copy(splicedAuth[0:NonceSize], ct[bodyLen+TagSize:bodyLen+AEADOverhead])
		copy(splicedAuth[NonceSize:AEADOverhead], ct[bodyLen:bodyLen+TagSize])
		if err := c1.OpenOverflowBody(make([]byte, bodyLen), ct[:bodyLen], splicedAuth[:], firstUnit, units); !errors.Is(err, ErrAuthFailed) {
			t.Fatalf("Frame->OverflowBody domain splice accepted: %v", err)
		}
		var shortAuth [AEADOverhead]byte
		shortCT := make([]byte, bodyLen, bodyLen+TagSize)
		if err := c1.SealOverflowBody(shortCT, plain[:bodyLen], shortAuth[:], firstUnit, units); err != nil {
			t.Fatal(err)
		}
		forgedFrame := make([]byte, fLen)
		copy(forgedFrame[:bodyLen], shortCT)
		copy(forgedFrame[bodyLen:bodyLen+TagSize], shortAuth[NonceSize:AEADOverhead])
		copy(forgedFrame[bodyLen+TagSize:fLen], shortAuth[0:NonceSize])
		if err := c1.OpenFrame(out, forgedFrame, firstUnit, units); !errors.Is(err, ErrAuthFailed) {
			t.Fatalf("OverflowBody->Frame domain splice accepted: %v", err)
		}
	})
}

// FuzzRecoverStoreUntrustedBytes feeds untrusted byte slices into RecoverStore
// across key-present, key-absent, and malformed-key configurations.
func FuzzRecoverStoreUntrustedBytes(f *testing.F) {
	key := bytes.Repeat([]byte{0x11}, KeySize)
	c, err := NewCipher(key, [SaltSize]byte{1, 2, 3, 4})
	if err != nil {
		f.Fatal(err)
	}
	var encSlot [EncryptedSlotSize]byte
	if err := EncodeMetaSlot(encSlot[:], 0, Meta{Version: FormatVersion, UnitSize: 4096, Seq: 1, HighWater: 2, Flags: FlagEncrypted}, c); err != nil {
		f.Fatal(err)
	}
	plainSlot := mkSlot(Meta{Version: FormatVersion, UnitSize: 4096, Seq: 1, HighWater: 2, Flags: FlagChecksums})
	f.Add(encSlot[:], make([]byte, EncryptedSlotSize), byte(1))
	f.Add(plainSlot, make([]byte, SlotSize), byte(0))
	f.Add([]byte{}, []byte{}, byte(2))

	f.Fuzz(func(t *testing.T, slotA, slotB []byte, keyMode byte) {
		var k []byte
		switch keyMode % 4 {
		case 0:
			k = nil
		case 1:
			k = key
		case 2:
			k = bytes.Repeat([]byte{0x22}, KeySize)
		case 3:
			k = []byte("short-key")
		}
		_, slot, ciph, err := RecoverStore(slotA, slotB, k)
		if keyMode%4 == 3 {
			if !errors.Is(err, ErrInvalidKey) {
				t.Fatalf("short key returned %v, want ErrInvalidKey", err)
			}
			return
		}
		if err == nil {
			if slot != 0 && slot != 1 {
				t.Fatalf("invalid slot index %d", slot)
			}
			if (ciph != nil) != (len(k) == KeySize) {
				t.Fatalf("cipher presence %v disagrees with key len %d", ciph != nil, len(k))
			}
		} else if !errors.Is(err, ErrNoValidMeta) && !errors.Is(err, ErrInvalidKey) && !errors.Is(err, ErrTamperedMeta) && !errors.Is(err, ErrMetaStructure) {
			t.Fatalf("unexpected error class: %v", err)
		}
	})
}

// FuzzCipherRecoverAndOpenUntrustedBytes feeds untrusted byte slices, unit IDs,
// unit counts (1..16), follower counts (0..20), and destination capacities into
// RecoverWithCipher, Cipher.OpenFrame, and Cipher.OpenOverflowBody.
func FuzzCipherRecoverAndOpenUntrustedBytes(f *testing.F) {
	key := bytes.Repeat([]byte{0x55}, KeySize)
	salt := [SaltSize]byte{9, 8, 7, 6, 5, 4, 3, 2, 1, 0, 11, 12, 13, 14, 15, 16}
	c, err := NewCipher(key, salt)
	if err != nil {
		f.Fatal(err)
	}

	var encSlotPair [2 * EncryptedSlotSize]byte
	if err := EncodeMetaSlot(encSlotPair[:EncryptedSlotSize], 0, Meta{
		Version:   FormatVersion,
		UnitSize:  4096,
		Seq:       3,
		HighWater: 8,
		Root:      2,
		Flags:     FlagEncrypted,
		StoreID:   salt,
	}, c); err != nil {
		f.Fatal(err)
	}
	if err := EncodeMetaSlot(encSlotPair[EncryptedSlotSize:], 1, Meta{
		Version:   FormatVersion,
		UnitSize:  4096,
		Seq:       4,
		HighWater: 9,
		Root:      3,
		Flags:     FlagEncrypted,
		StoreID:   salt,
	}, c); err != nil {
		f.Fatal(err)
	}
	sealedFrame := make([]byte, 4096)
	if err := c.SealFrame(sealedFrame, make([]byte, 4096), 2, 1); err != nil {
		f.Fatal(err)
	}
	var validAuth [AEADOverhead]byte
	sealedBody := make([]byte, 4096, 4096+TagSize)
	if err := c.SealOverflowBody(sealedBody, bytes.Repeat([]byte{'B'}, 4096), validAuth[:], 4, 1); err != nil {
		f.Fatal(err)
	}

	// Seed 0: authenticated success on RecoverWithCipher (304B pair) and OpenFrame (units=1, firstUnit=2).
	f.Add(encSlotPair[:], []byte{}, validAuth[:], uint64(2), byte(0x00))
	// Seed 1: authenticated success on OpenOverflowBody (followers=1, firstUnit=4, validAuth).
	f.Add(encSlotPair[:], []byte{}, validAuth[:], uint64(4), byte(0x01))
	// Seed 2: 1-byte tamper on sealedFrame / sealedBody.
	f.Add(encSlotPair[:], []byte{0xff}, validAuth[:], uint64(4), byte(0x01))
	// Seed 3: empty/raw untrusted slices.
	f.Add([]byte{}, []byte{}, []byte{}, uint64(0), byte(0xff))

	f.Fuzz(func(t *testing.T, slotBytes, payload, auth []byte, firstUnit uint64, mode byte) {
		// 1. RecoverWithCipher with both valid Cipher and nil Cipher.
		half := len(slotBytes) / 2
		sA, sB := slotBytes[:half], slotBytes[half:]
		for _, ciph := range []*Cipher{c, nil} {
			_, slot, rerr := RecoverWithCipher(sA, sB, ciph)
			if rerr == nil {
				if slot != 0 && slot != 1 {
					t.Fatalf("RecoverWithCipher invalid slot %d", slot)
				}
			} else if !errors.Is(rerr, ErrNoValidMeta) &&
				!errors.Is(rerr, ErrInvalidKey) &&
				!errors.Is(rerr, ErrTamperedMeta) &&
				!errors.Is(rerr, ErrMetaStructure) {
				t.Fatalf("RecoverWithCipher unexpected error: %v", rerr)
			}
		}

		// 2. OpenFrame across 1..16 units, short/mismatched slices, and in-place vs separate dst.
		units := uint32(1 + (mode & 0x0f))
		var frameSrc []byte
		if mode&0x10 != 0 {
			frameSrc = payload
		} else {
			frameSrc = make([]byte, int(units)*4096)
			copy(frameSrc, sealedFrame)
			copy(frameSrc, payload)
		}
		dstLen := len(frameSrc)
		if mode&0x20 != 0 && dstLen > 0 {
			dstLen-- // mismatched dst/src length
		}
		frameDst := make([]byte, dstLen)
		if ferr := c.OpenFrame(frameDst, frameSrc, firstUnit, units); ferr != nil && !errors.Is(ferr, ErrAuthFailed) {
			t.Fatalf("OpenFrame unexpected error: %v", ferr)
		}
		if len(frameSrc) == dstLen && len(frameSrc) > 0 {
			inPlace := bytes.Clone(frameSrc)
			if ferr := c.OpenFrame(inPlace, inPlace, firstUnit, units); ferr != nil && !errors.Is(ferr, ErrAuthFailed) {
				t.Fatalf("OpenFrame(inPlace) unexpected error: %v", ferr)
			}
		}

		// 3. OpenOverflowBody across 0..20 followers and both cap(dst) branches (exact vs +TagSize).
		followers := uint32(mode % 21)
		var bodySrc []byte
		if followers > 0 {
			if mode&0x40 != 0 {
				bodySrc = payload
			} else {
				bodySrc = make([]byte, int(followers)*4096)
				copy(bodySrc, sealedBody)
				copy(bodySrc, payload)
			}
		}
		// Exact-cap dst (heap-combined path) and TagSize-headroom dst (zero-alloc path).
		exactDst := make([]byte, len(bodySrc), len(bodySrc))
		if berr := c.OpenOverflowBody(exactDst, bodySrc, auth, firstUnit, followers); berr != nil && !errors.Is(berr, ErrAuthFailed) {
			t.Fatalf("OpenOverflowBody(exactDst) unexpected error: %v", berr)
		}
		headroomBuf := make([]byte, len(bodySrc), len(bodySrc)+TagSize)
		if berr := c.OpenOverflowBody(headroomBuf, bodySrc, auth, firstUnit, followers); berr != nil && !errors.Is(berr, ErrAuthFailed) {
			t.Fatalf("OpenOverflowBody(headroomDst) unexpected error: %v", berr)
		}
	})
}

func TestSealAndOpenOverflowBodyEdgeMatrix(t *testing.T) {
	key := bytes.Repeat([]byte{0x7a}, KeySize)
	c, err := NewRandomCipher(key)
	if err != nil {
		t.Fatal(err)
	}

	// 1. Empty payload round-trip and non-zero auth rejection.
	auth := make([]byte, AEADOverhead)
	for i := range auth {
		auth[i] = 0xFF
	}
	if err := c.SealOverflowBody(nil, nil, auth, 10, 0); err != nil {
		t.Fatalf("SealOverflowBody(empty): %v", err)
	}
	for i, b := range auth {
		if b != 0 {
			t.Fatalf("auth[%d] = %#x after empty SealOverflowBody, want 0", i, b)
		}
	}
	if err := c.OpenOverflowBody(nil, nil, auth, 10, 0); err != nil {
		t.Fatalf("OpenOverflowBody(empty, zero auth): %v", err)
	}
	auth[AEADOverhead-1] = 1
	if err := c.OpenOverflowBody(nil, nil, auth, 10, 0); !errors.Is(err, ErrAuthFailed) {
		t.Fatalf("OpenOverflowBody(empty, nonzero auth) = %v, want ErrAuthFailed", err)
	}

	// 2. Exact-capacity dst (cap(dst) < len(plain)+TagSize fallback) and
	// roomy-capacity dst (in-place zero-alloc path).
	plain := bytes.Repeat([]byte("overflow-segment-"), 300)
	for _, roomy := range []bool{false, true} {
		var dst []byte
		if roomy {
			dst = make([]byte, len(plain), len(plain)+TagSize)
		} else {
			dst = make([]byte, len(plain), len(plain))
		}
		var bodyAuth [AEADOverhead]byte
		if err := c.SealOverflowBody(dst, plain, bodyAuth[:], 42, 2); err != nil {
			t.Fatalf("SealOverflowBody(roomy=%v): %v", roomy, err)
		}
		if bytes.Equal(dst, plain) {
			t.Fatalf("SealOverflowBody(roomy=%v) left plaintext unencrypted", roomy)
		}

		var out []byte
		if roomy {
			out = make([]byte, len(plain), len(plain)+TagSize)
		} else {
			out = make([]byte, len(plain), len(plain))
		}
		if err := c.OpenOverflowBody(out, dst, bodyAuth[:], 42, 2); err != nil {
			t.Fatalf("OpenOverflowBody(roomy=%v): %v", roomy, err)
		}
		if !bytes.Equal(out, plain) {
			t.Fatalf("OpenOverflowBody(roomy=%v) mismatch", roomy)
		}

		if err := c.OpenOverflowBody(out, dst, bodyAuth[:], 43, 2); !errors.Is(err, ErrAuthFailed) {
			t.Fatalf("OpenOverflowBody wrong unit = %v, want ErrAuthFailed", err)
		}
		if err := c.OpenOverflowBody(out, dst, bodyAuth[:], 42, 3); !errors.Is(err, ErrAuthFailed) {
			t.Fatalf("OpenOverflowBody wrong unit count = %v, want ErrAuthFailed", err)
		}
		if err := c.OpenOverflowBody(out, dst, bodyAuth[:AEADOverhead-1], 42, 2); !errors.Is(err, ErrAuthFailed) {
			t.Fatalf("OpenOverflowBody short auth = %v, want ErrAuthFailed", err)
		}
		if err := c.OpenOverflowBody(out[:len(out)-1], dst, bodyAuth[:], 42, 2); !errors.Is(err, ErrAuthFailed) {
			t.Fatalf("OpenOverflowBody short dst = %v, want ErrAuthFailed", err)
		}
		tampered := append([]byte(nil), dst...)
		tampered[len(tampered)/2] ^= 0x01
		if err := c.OpenOverflowBody(out, tampered, bodyAuth[:], 42, 2); !errors.Is(err, ErrAuthFailed) {
			t.Fatalf("OpenOverflowBody tampered ciphertext = %v, want ErrAuthFailed", err)
		}
	}

	// 3. Panic guards on invalid caller buffer geometry.
	assertPanics := func(name string, fn func()) {
		t.Helper()
		defer func() {
			if recover() == nil {
				t.Fatalf("%s did not panic", name)
			}
		}()
		fn()
	}
	assertPanics("short authDst", func() {
		_ = c.SealOverflowBody(make([]byte, 16), make([]byte, 16), make([]byte, AEADOverhead-1), 2, 1)
	})
	assertPanics("short dst", func() {
		_ = c.SealOverflowBody(make([]byte, 8), make([]byte, 16), make([]byte, AEADOverhead), 2, 1)
	})
}
