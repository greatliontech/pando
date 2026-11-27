package file

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"testing"

	"pgregory.net/rapid"
)

func genMeta(t *rapid.T) Meta {
	seqGen := rapid.OneOf(
		rapid.Just(uint64(0)),
		rapid.Just(uint64(1)),
		rapid.Just(uint64(math.MaxUint64)),
		rapid.Uint64(),
	)
	idBytes := rapid.SliceOfN(rapid.Byte(), StoreIDSize, StoreIDSize).Draw(t, "storeID")
	return Meta{
		Version:     FormatVersion,
		UnitSize:    rapid.OneOf(rapid.Just(uint32(4096)), rapid.Uint32()).Draw(t, "unitSize"),
		Seq:         seqGen.Draw(t, "seq"),
		HighWater:   rapid.Uint64().Draw(t, "highWater"),
		Root:        rapid.Uint64().Draw(t, "root"),
		RPLHead:     rapid.Uint64().Draw(t, "rplHead"),
		RPLTail:     rapid.Uint64().Draw(t, "rplTail"),
		RPLHeadSkip: rapid.Uint32().Draw(t, "rplHeadSkip"),
		Flags:       rapid.Uint64().Draw(t, "flags"),
		StoreID:     [StoreIDSize]byte(idBytes),
	}
}

// TestPropMetaCodecBijectionAndDamageDetection quantifies Meta wire round-trip
// bijectivity, buffer independence, non-clobbering past SlotSize, and
// single/multi-byte corruption rejection across the full Meta field space.
func TestPropMetaCodecBijectionAndDamageDetection(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		m := genMeta(t)
		extra := rapid.IntRange(0, 64).Draw(t, "extra")
		sentinel := rapid.Byte().Draw(t, "sentinel")
		buf := bytes.Repeat([]byte{sentinel}, SlotSize+extra)

		EncodeMeta(buf, m)

		// Bytes past SlotSize must never be touched.
		for i := SlotSize; i < len(buf); i++ {
			if buf[i] != sentinel {
				t.Fatalf("EncodeMeta clobbered byte %d past SlotSize (got %#x, want %#x)", i, buf[i], sentinel)
			}
		}
		// Reserved [60:64] must always encode as zero regardless of prior buffer bytes.
		for i := 60; i < 64; i++ {
			if buf[i] != 0 {
				t.Fatalf("reserved byte %d = %#x, want 0", i, buf[i])
			}
		}
		if !HasMagic(buf) {
			t.Fatal("HasMagic false on encoded slot")
		}
		if gotVer := ClassifyMeta(buf); gotVer != FormatVersion {
			t.Fatalf("ClassifyMeta = %d, want %d", gotVer, FormatVersion)
		}
		got, ok := DecodeMeta(buf)
		if !ok || got != m {
			t.Fatalf("DecodeMeta = (%+v, %v), want (%+v, true)", got, ok, m)
		}

		// Multi-byte non-zero XOR damage anywhere in [0, SlotSize) must fail DecodeMeta.
		damaged := bytes.Clone(buf[:SlotSize])
		nFlips := rapid.IntRange(1, 4).Draw(t, "nFlips")
		positions := rapid.SliceOfNDistinct(rapid.IntRange(0, SlotSize-1), nFlips, nFlips, func(p int) int { return p }).Draw(t, "positions")
		for _, pos := range positions {
			delta := rapid.ByteMin(1).Draw(t, "delta")
			damaged[pos] ^= delta
		}
		if _, ok := DecodeMeta(damaged); ok {
			t.Fatalf("damaged slot at positions %v decoded valid", positions)
		}
	})
}

type slotCondition int

const (
	condValid slotCondition = iota
	condTornDigest
	condBadMagicResealed
	condZeroVersionResealed
	condFutureVersionResealed
	condTruncated
	condZeroBytes
)

func renderSlotCondition(t *rapid.T, m Meta, cond slotCondition) []byte {
	raw := mkSlot(m)
	switch cond {
	case condValid:
		return raw
	case condTornDigest:
		pos := rapid.IntRange(12, SlotSize-1).Draw(t, "tearPos")
		raw[pos] ^= rapid.ByteMin(1).Draw(t, "tearDelta")
		return raw
	case condBadMagicResealed:
		pos := rapid.IntRange(0, 7).Draw(t, "magicPos")
		raw[pos] ^= rapid.ByteMin(1).Draw(t, "magicDelta")
		reseal(raw)
		return raw
	case condZeroVersionResealed:
		binary.LittleEndian.PutUint32(raw[8:], 0)
		reseal(raw)
		return raw
	case condFutureVersionResealed:
		ver := rapid.Uint32Min(FormatVersion+1).Draw(t, "futureVer")
		binary.LittleEndian.PutUint32(raw[8:], ver)
		reseal(raw)
		return raw
	case condTruncated:
		cut := rapid.IntRange(0, SlotSize-1).Draw(t, "cutLen")
		return raw[:cut]
	default:
		return make([]byte, SlotSize)
	}
}

// TestPropRecoverDualSlotAlgebra quantifies dual-slot recovery arbitration
// across all validity/damage combinations and Seq orderings (<, ==, >).
func TestPropRecoverDualSlotAlgebra(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		mA := genMeta(t)
		mB := genMeta(t)
		if rapid.Bool().Draw(t, "forceTie") {
			mB.Seq = mA.Seq
		}
		condA := slotCondition(rapid.IntRange(0, int(condZeroBytes)).Draw(t, "condA"))
		condB := slotCondition(rapid.IntRange(0, int(condZeroBytes)).Draw(t, "condB"))

		sA := renderSlotCondition(t, mA, condA)
		sB := renderSlotCondition(t, mB, condB)
		validA := condA == condValid
		validB := condB == condValid

		got, slot, err := Recover(sA, sB)
		switch {
		case validA && validB:
			if err != nil {
				t.Fatalf("both valid: err=%v", err)
			}
			if mB.Seq > mA.Seq {
				if slot != 1 || got != mB {
					t.Fatalf("mB.Seq > mA.Seq: got (%+v, %d), want (%+v, 1)", got, slot, mB)
				}
			} else {
				if slot != 0 || got != mA {
					t.Fatalf("mA.Seq >= mB.Seq: got (%+v, %d), want (%+v, 0)", got, slot, mA)
				}
			}
		case validA:
			if err != nil || slot != 0 || got != mA {
				t.Fatalf("only A valid: got (%+v, %d, %v), want (%+v, 0, nil)", got, slot, err, mA)
			}
		case validB:
			if err != nil || slot != 1 || got != mB {
				t.Fatalf("only B valid: got (%+v, %d, %v), want (%+v, 1, nil)", got, slot, err, mB)
			}
		default:
			if !errors.Is(err, ErrNoValidMeta) {
				t.Fatalf("neither valid (%d, %d): err=%v, want ErrNoValidMeta", condA, condB, err)
			}
		}
	})
}

// FuzzMetaUntrustedBytes feeds untrusted byte slices of arbitrary lengths into
// HasMagic, ClassifyMeta, DecodeMeta, and Recover, verifying zero panics and
// strict gate implication invariants.
func FuzzMetaUntrustedBytes(f *testing.F) {
	good := mkSlot(Meta{Version: FormatVersion, UnitSize: 4096, Seq: 1, HighWater: 2})
	f.Add([]byte{}, []byte{})
	f.Add(good, make([]byte, SlotSize))
	f.Add(good[:12], good[:SlotSize-1])

	f.Fuzz(func(t *testing.T, slotA, slotB []byte) {
		for _, s := range [][]byte{slotA, slotB} {
			hm := HasMagic(s)
			ver := ClassifyMeta(s)
			if ver != 0 && (!hm || len(s) < 12) {
				t.Fatalf("ClassifyMeta=%d without magic/len12 (hm=%v len=%d)", ver, hm, len(s))
			}
			m, ok := DecodeMeta(s)
			if ok {
				if !hm || ver != FormatVersion || len(s) < SlotSize {
					t.Fatalf("DecodeMeta accepted invalid gate (hm=%v ver=%d len=%d)", hm, ver, len(s))
				}
				re := mkSlot(m)
				// Bytes [0:60] and [64:88] must match verbatim; [60:64] is reserved in s.
				if !bytes.Equal(re[0:60], s[0:60]) || !bytes.Equal(re[64:88], s[64:88]) {
					t.Fatalf("re-encoded Meta diverged from decoded wire fields")
				}
			}
		}
		_, slot, err := Recover(slotA, slotB)
		_, okA := DecodeMeta(slotA)
		_, okB := DecodeMeta(slotB)
		if !okA && !okB {
			if !errors.Is(err, ErrNoValidMeta) {
				t.Fatalf("Recover on two invalid slots returned err=%v", err)
			}
		} else if err != nil || (slot != 0 && slot != 1) {
			t.Fatalf("Recover with valid slot returned slot=%d err=%v", slot, err)
		}
	})
}

// TestMetaBoundaryTable pins exact length, magic, version, and block-disjointness
// boundary cases via a deterministic truth table.
func TestMetaBoundaryTable(t *testing.T) {
	if SlotBOffset < SlotSize || SlotBOffset != 4096 {
		t.Fatalf("SlotBOffset=%d SlotSize=%d violates 4 KiB block disjointness", SlotBOffset, SlotSize)
	}
	valid := mkSlot(Meta{Version: FormatVersion, UnitSize: 4096, Seq: 7, HighWater: 2})
	future := mkSlot(Meta{Version: FormatVersion + 1, UnitSize: 4096, Seq: 7, HighWater: 2})
	zeroVer := bytes.Clone(valid)
	binary.LittleEndian.PutUint32(zeroVer[8:], 0)
	reseal(zeroVer)

	badMagicLast := bytes.Clone(valid)
	badMagicLast[7] ^= 0x01
	reseal(badMagicLast)

	cases := []struct {
		name    string
		in      []byte
		wantMag bool
		wantVer uint32
		wantDec bool
	}{
		{"nil", nil, false, 0, false},
		{"empty", []byte{}, false, 0, false},
		{"7-bytes-magic-prefix", valid[:7], false, 0, false},
		{"8-bytes-exact-magic", valid[:8], true, 0, false},
		{"11-bytes-short-version", valid[:11], true, 0, false},
		{"12-bytes-magic-and-version", valid[:12], true, FormatVersion, false},
		{"72-bytes-missing-storeid", valid[:72], true, FormatVersion, false},
		{"88-bytes-missing-digest", valid[:88], true, FormatVersion, false},
		{"95-bytes-one-short", valid[:95], true, FormatVersion, false},
		{"96-bytes-exact-valid", valid[:96], true, FormatVersion, true},
		{"trailing-bytes-after-slot", append(bytes.Clone(valid), 0xff, 0xee), true, FormatVersion, true},
		{"zero-version-resealed", zeroVer, true, 0, false},
		{"future-version-resealed", future, true, FormatVersion + 1, false},
		{"bad-magic-byte-7-resealed", badMagicLast, false, 0, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := HasMagic(tc.in); got != tc.wantMag {
				t.Fatalf("HasMagic = %v, want %v", got, tc.wantMag)
			}
			if got := ClassifyMeta(tc.in); got != tc.wantVer {
				t.Fatalf("ClassifyMeta = %d, want %d", got, tc.wantVer)
			}
			if _, ok := DecodeMeta(tc.in); ok != tc.wantDec {
				t.Fatalf("DecodeMeta ok = %v, want %v", ok, tc.wantDec)
			}
		})
	}
}
