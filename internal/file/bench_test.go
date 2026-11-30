package file

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"runtime"
	"sync/atomic"
	"testing"
)

//gofresh:pure
func BenchmarkEncodeMeta(b *testing.B) {
	var buf [SlotSize]byte
	m := Meta{
		Version:     FormatVersion,
		UnitSize:    4096,
		Seq:         42_000,
		HighWater:   1_048_576,
		Root:        512,
		RPLHead:     256,
		RPLTail:     1024,
		RPLHeadSkip: 17,
		Flags:       FlagChecksums,
	}
	b.ReportAllocs()
	b.SetBytes(SlotSize)
	b.ResetTimer()
	for b.Loop() {
		EncodeMeta(buf[:], m)
	}
}

//gofresh:pure
func BenchmarkDecodeMeta(b *testing.B) {
	var buf [SlotSize]byte
	EncodeMeta(buf[:], Meta{
		Version:     FormatVersion,
		UnitSize:    4096,
		Seq:         42_000,
		HighWater:   1_048_576,
		Root:        512,
		RPLHead:     256,
		RPLTail:     1024,
		RPLHeadSkip: 17,
		Flags:       FlagChecksums,
	})
	b.ReportAllocs()
	b.SetBytes(SlotSize)
	b.ResetTimer()
	for b.Loop() {
		m, ok := DecodeMeta(buf[:])
		if !ok || m.Seq != 42_000 {
			b.Fatalf("DecodeMeta: ok=%v seq=%d", ok, m.Seq)
		}
	}
}

//gofresh:pure
func BenchmarkRecover(b *testing.B) {
	var slotA, slotB [SlotSize]byte
	EncodeMeta(slotA[:], Meta{
		Version:   FormatVersion,
		UnitSize:  4096,
		Seq:       100,
		HighWater: 4096,
		Root:      12,
		Flags:     FlagChecksums,
	})
	EncodeMeta(slotB[:], Meta{
		Version:   FormatVersion,
		UnitSize:  4096,
		Seq:       101,
		HighWater: 4128,
		Root:      18,
		Flags:     FlagChecksums,
	})
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		m, idx, err := Recover(slotA[:], slotB[:])
		if err != nil || idx != 1 || m.Seq != 101 {
			b.Fatalf("Recover: err=%v idx=%d seq=%d", err, idx, m.Seq)
		}
	}
}

//gofresh:pure
func BenchmarkEncodeMetaEncrypted(b *testing.B) {
	key := bytes.Repeat([]byte{0x33}, KeySize)
	var salt [SaltSize]byte
	for i := range salt {
		salt[i] = byte(i + 1)
	}
	c, err := NewCipher(key, salt)
	if err != nil {
		b.Fatal(err)
	}
	var buf [EncryptedSlotSize]byte
	m := Meta{
		Version:     FormatVersion,
		UnitSize:    4096,
		Seq:         42_000,
		HighWater:   1_048_576,
		Root:        512,
		RPLHead:     256,
		RPLTail:     1024,
		RPLHeadSkip: 17,
		Flags:       FlagEncrypted,
	}
	b.ReportAllocs()
	b.SetBytes(EncryptedSlotSize)
	b.ResetTimer()
	for b.Loop() {
		if err := EncodeMetaSlot(buf[:], 0, m, c); err != nil {
			b.Fatal(err)
		}
	}
}

//gofresh:pure
func BenchmarkRecoverEncrypted(b *testing.B) {
	key := bytes.Repeat([]byte{0x33}, KeySize)
	var salt [SaltSize]byte
	for i := range salt {
		salt[i] = byte(i + 1)
	}
	c, err := NewCipher(key, salt)
	if err != nil {
		b.Fatal(err)
	}
	var slotA, slotB [EncryptedSlotSize]byte
	if err := EncodeMetaSlot(slotA[:], 0, Meta{
		Version:   FormatVersion,
		UnitSize:  4096,
		Seq:       100,
		HighWater: 4096,
		Root:      12,
		Flags:     FlagEncrypted,
	}, c); err != nil {
		b.Fatal(err)
	}
	if err := EncodeMetaSlot(slotB[:], 1, Meta{
		Version:   FormatVersion,
		UnitSize:  4096,
		Seq:       101,
		HighWater: 4128,
		Root:      18,
		Flags:     FlagEncrypted,
	}, c); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		m, idx, _, err := RecoverStore(slotA[:], slotB[:], key)
		if err != nil || idx != 1 || m.Seq != 101 {
			b.Fatalf("RecoverStore: err=%v idx=%d seq=%d", err, idx, m.Seq)
		}
	}
}

//gofresh:pure
func BenchmarkSealOpenFrame4K(b *testing.B) {
	key := bytes.Repeat([]byte{0x44}, KeySize)
	var salt [SaltSize]byte
	for i := range salt {
		salt[i] = byte(0xa0 + i)
	}
	c, err := NewCipher(key, salt)
	if err != nil {
		b.Fatal(err)
	}
	plain := bytes.Repeat([]byte{0xab}, 4096)
	ct := make([]byte, 4096)
	out := make([]byte, 4096)
	if err := c.SealFrame(ct, plain, 17, 1); err != nil {
		b.Fatal(err)
	}
	b.Run("seal", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(4096)
		b.ResetTimer()
		for b.Loop() {
			if err := c.SealFrame(ct, plain, 17, 1); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("open", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(4096)
		b.ResetTimer()
		for b.Loop() {
			if err := c.OpenFrame(out, ct, 17, 1); err != nil {
				b.Fatal(err)
			}
		}
	})
}

//gofresh:pure
func BenchmarkSealOpenFrame64K(b *testing.B) {
	key := bytes.Repeat([]byte{0x45}, KeySize)
	var salt [SaltSize]byte
	for i := range salt {
		salt[i] = byte(0xb0 + i)
	}
	c, err := NewCipher(key, salt)
	if err != nil {
		b.Fatal(err)
	}
	const sz = 65536
	plain := bytes.Repeat([]byte{0xcd}, sz)
	ct := make([]byte, sz)
	out := make([]byte, sz)
	if err := c.SealFrame(ct, plain, 32, 16); err != nil {
		b.Fatal(err)
	}
	b.Run("seal", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(sz)
		b.ResetTimer()
		for b.Loop() {
			if err := c.SealFrame(ct, plain, 32, 16); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("open", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(sz)
		b.ResetTimer()
		for b.Loop() {
			if err := c.OpenFrame(out, ct, 32, 16); err != nil {
				b.Fatal(err)
			}
		}
	})
}

//gofresh:pure
func BenchmarkSealOpenOverflowBody(b *testing.B) {
	key := bytes.Repeat([]byte{0x46}, KeySize)
	var salt [SaltSize]byte
	for i := range salt {
		salt[i] = byte(0xc0 + i)
	}
	c, err := NewCipher(key, salt)
	if err != nil {
		b.Fatal(err)
	}
	for _, units := range []uint32{4, 64} {
		sz := int(units) * 4096
		b.Run(fmt.Sprintf("%dK", sz>>10), func(b *testing.B) {
			plain := bytes.Repeat([]byte{0xef}, sz)
			ct := make([]byte, sz, sz+TagSize)
			out := make([]byte, sz, sz+TagSize)
			var auth [AEADOverhead]byte
			if err := c.SealOverflowBody(ct, plain, auth[:], 100, units); err != nil {
				b.Fatal(err)
			}
			b.Run("seal", func(b *testing.B) {
				b.ReportAllocs()
				b.SetBytes(int64(sz))
				b.ResetTimer()
				for b.Loop() {
					if err := c.SealOverflowBody(ct, plain, auth[:], 100, units); err != nil {
						b.Fatal(err)
					}
				}
			})
			b.Run("open", func(b *testing.B) {
				b.ReportAllocs()
				b.SetBytes(int64(sz))
				b.ResetTimer()
				for b.Loop() {
					if err := c.OpenOverflowBody(out, ct, auth[:], 100, units); err != nil {
						b.Fatal(err)
					}
				}
			})
		})
	}
}

//gofresh:pure
func BenchmarkRecoverWithCipher(b *testing.B) {
	b.Run("plain", func(b *testing.B) {
		var storeID [StoreIDSize]byte
		for i := range storeID {
			storeID[i] = byte(0x10 + i)
		}
		var slotA, slotB [SlotSize]byte
		if err := EncodeMetaSlot(slotA[:], 0, Meta{
			Version:   FormatVersion,
			UnitSize:  4096,
			Seq:       100,
			HighWater: 4096,
			Root:      12,
			Flags:     FlagChecksums,
			StoreID:   storeID,
		}, nil); err != nil {
			b.Fatal(err)
		}
		if err := EncodeMetaSlot(slotB[:], 1, Meta{
			Version:   FormatVersion,
			UnitSize:  4096,
			Seq:       101,
			HighWater: 4128,
			Root:      18,
			Flags:     FlagChecksums,
			StoreID:   storeID,
		}, nil); err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			if !SlotEnvelopeValid(slotA[:]) || !SlotEnvelopeValid(slotB[:]) {
				b.Fatal("SlotEnvelopeValid failed")
			}
			m, idx, err := RecoverWithCipher(slotA[:], slotB[:], nil)
			if err != nil || idx != 1 || m.Seq != 101 {
				b.Fatalf("RecoverWithCipher: err=%v idx=%d seq=%d", err, idx, m.Seq)
			}
		}
	})
	b.Run("encrypted", func(b *testing.B) {
		key := bytes.Repeat([]byte{0x33}, KeySize)
		var salt [SaltSize]byte
		for i := range salt {
			salt[i] = byte(i + 1)
		}
		c, err := NewCipher(key, salt)
		if err != nil {
			b.Fatal(err)
		}
		var slotA, slotB [EncryptedSlotSize]byte
		if err := EncodeMetaSlot(slotA[:], 0, Meta{
			Version:   FormatVersion,
			UnitSize:  4096,
			Seq:       100,
			HighWater: 4096,
			Root:      12,
			Flags:     FlagEncrypted,
		}, c); err != nil {
			b.Fatal(err)
		}
		if err := EncodeMetaSlot(slotB[:], 1, Meta{
			Version:   FormatVersion,
			UnitSize:  4096,
			Seq:       101,
			HighWater: 4128,
			Root:      18,
			Flags:     FlagEncrypted,
		}, c); err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			if !SlotEnvelopeValid(slotA[:]) || !SlotEnvelopeValid(slotB[:]) {
				b.Fatal("SlotEnvelopeValid failed")
			}
			m, idx, err := RecoverWithCipher(slotA[:], slotB[:], c)
			if err != nil || idx != 1 || m.Seq != 101 {
				b.Fatalf("RecoverWithCipher: err=%v idx=%d seq=%d", err, idx, m.Seq)
			}
		}
	})
}

//gofresh:pure
func BenchmarkCipherKeyCheck(b *testing.B) {
	key := bytes.Repeat([]byte{0x57}, KeySize)
	var salt [SaltSize]byte
	for i := range salt {
		salt[i] = byte(0xd0 + i)
	}
	c, err := NewCipher(key, salt)
	if err != nil {
		b.Fatal(err)
	}
	good := c.KeyCheck()
	bad := good
	bad[0] ^= 0xff
	b.Run("valid", func(b *testing.B) {
		var sink byte
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			kc := c.KeyCheck()
			sink ^= kc[0]
			if !c.VerifyKeyCheck(good[:]) {
				b.Fatal("VerifyKeyCheck rejected valid tag")
			}
		}
		runtime.KeepAlive(sink)
	})
	b.Run("mismatch", func(b *testing.B) {
		var sink byte
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			kc := c.KeyCheck()
			sink ^= kc[0]
			if c.VerifyKeyCheck(bad[:]) {
				b.Fatal("VerifyKeyCheck accepted invalid tag")
			}
		}
		runtime.KeepAlive(sink)
	})
}

//gofresh:pure
func BenchmarkSealOpenFrameParallel(b *testing.B) {
	key := bytes.Repeat([]byte{0x68}, KeySize)
	var salt [SaltSize]byte
	for i := range salt {
		salt[i] = byte(0xe0 + i)
	}
	c, err := NewCipher(key, salt)
	if err != nil {
		b.Fatal(err)
	}
	const sz = 4096
	plain := bytes.Repeat([]byte{0x9a}, sz)
	singleCT := make([]byte, sz)
	if err := c.SealFrame(singleCT, plain, 17, 1); err != nil {
		b.Fatal(err)
	}

	// Build 512 frames across distinct 96-bit N1 prefixes (> 256 openCache
	// slots) and distinct unit IDs to exercise subkey-cache churn under
	// concurrent OpenFrame calls.
	const churnN = 512
	churnCTs := make([][]byte, churnN)
	bodyLen := sz - AEADOverhead
	for i := 0; i < churnN; i++ {
		frame := make([]byte, sz)
		var nonce [NonceSize]byte
		binary.LittleEndian.PutUint64(nonce[0:8], uint64(i+1))
		binary.LittleEndian.PutUint32(nonce[8:12], 0x55aa55aa)
		binary.LittleEndian.PutUint64(nonce[16:24], 1)
		var aadBuf [48]byte
		aad := c.putDataAAD(&aadBuf, domainFrame, uint64(100+i), 1)
		c.aead.SealWithNonce(frame[:0], nonce[:], plain[:bodyLen], aad)
		copy(frame[bodyLen+TagSize:sz], nonce[:])
		churnCTs[i] = frame
	}

	b.Run("seal-same-unit", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(sz)
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			ct := make([]byte, sz)
			for pb.Next() {
				if err := c.SealFrame(ct, plain, 17, 1); err != nil {
					b.Fatal(err)
				}
			}
		})
	})
	b.Run("open-same-unit", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(sz)
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			out := make([]byte, sz)
			for pb.Next() {
				if err := c.OpenFrame(out, singleCT, 17, 1); err != nil {
					b.Fatal(err)
				}
			}
		})
	})
	b.Run("open-rotating-churn", func(b *testing.B) {
		var seq atomic.Uint64
		b.ReportAllocs()
		b.SetBytes(sz)
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			out := make([]byte, sz)
			for pb.Next() {
				idx := int(seq.Add(1) & (churnN - 1))
				if err := c.OpenFrame(out, churnCTs[idx], uint64(100+idx), 1); err != nil {
					b.Fatal(err)
				}
			}
		})
	})
}
