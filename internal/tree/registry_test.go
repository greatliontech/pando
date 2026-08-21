package tree

import (
	"errors"
	"testing"
)

// TestRegRecordRoundTrip: every field — the flush-policy byte
// included — survives the 16-byte wire form.
func TestRegRecordRoundTrip(t *testing.T) {
	for _, pol := range []byte{0, PolicyFence, PolicyDrainFullest,
		PolicyFence | PolicyDrainFullest} {
		for _, depth := range []uint8{0, 1, 4, 255} {
			r := RegRecord{Root: 42, SuffixWidth: 12, GroupTarget: 16,
				LeafType: 0x02, BranchType: 0x05, Policy: pol, SpillDepth: depth}
			got, err := DecodeRegRecord(EncodeRegRecord(r))
			if err != nil {
				t.Fatalf("policy %#x depth %d: %v", pol, depth, err)
			}
			if got != r {
				t.Fatalf("round trip: %+v != %+v", got, r)
			}
		}
	}
}

// TestRegRecordRejectsUnknownBits: unknown policy bits and non-zero
// reserved bytes are foreign or future state, refused loudly.
func TestRegRecordRejectsUnknownBits(t *testing.T) {
	base := EncodeRegRecord(RegRecord{Root: 1, GroupTarget: 16, LeafType: 2, BranchType: 3})
	for _, mut := range []struct {
		name string
		off  int
		val  byte
	}{
		{"unknown policy bit", 13, 0x08},
		{"retired sidecar bit", 13, 0x02},
		{"high policy bit", 13, 0x80},
		{"spill depth on non-buffered branch", 14, 1},
		{"reserved 15", 15, 0xff},
		{"policy on non-buffered branch", 13, 0x01},
	} {
		b := append([]byte(nil), base...)
		b[mut.off] = mut.val
		if _, err := DecodeRegRecord(b); !errors.Is(err, ErrCorrupt) {
			t.Errorf("%s: err=%v, want ErrCorrupt", mut.name, err)
		}
	}
}
