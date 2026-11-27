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
