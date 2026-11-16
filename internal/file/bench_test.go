package file

import "testing"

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
	for b.Loop() {
		EncodeMeta(buf[:], m)
	}
}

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
	for b.Loop() {
		m, ok := DecodeMeta(buf[:])
		if !ok || m.Seq != 42_000 {
			b.Fatalf("DecodeMeta: ok=%v seq=%d", ok, m.Seq)
		}
	}
}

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
	for b.Loop() {
		m, idx, err := Recover(slotA[:], slotB[:])
		if err != nil || idx != 1 || m.Seq != 101 {
			b.Fatalf("Recover: err=%v idx=%d seq=%d", err, idx, m.Seq)
		}
	}
}
