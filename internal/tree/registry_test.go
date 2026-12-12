package tree

import (
	"errors"
	"testing"

	"github.com/greatliontech/pando/internal/node"
)

// TestRegRecordRoundTrip: every field — the flush-policy byte
// included — survives the 16-byte wire form.
func TestRegRecordRoundTrip(t *testing.T) {
	for _, pol := range []byte{0, PolicyFence, PolicyDrainFullest,
		PolicyFence | PolicyDrainFullest} {
		for _, depth := range []uint8{0, 1, 4, 255} {
			for _, exp := range []uint8{0, 1, MaxNodeSizeExp} {
				r := RegRecord{Root: 42, SuffixWidth: 12, GroupTarget: 16,
					LeafType: 0x02, BranchType: 0x05, Policy: pol, SpillDepth: depth,
					NodeSizeExp: exp}
				got, err := DecodeRegRecord(EncodeRegRecord(r))
				if err != nil {
					t.Fatalf("policy %#x depth %d exp %d: %v", pol, depth, exp, err)
				}
				if got != r {
					t.Fatalf("round trip: %+v != %+v", got, r)
				}
			}
		}
	}
}

// TestRegRecordRejectsUnknownBits: unknown policy bits and a
// node-size exponent beyond the 64 KiB domain are foreign or future
// state, refused loudly; byte 15 is the exponent, capped, not a
// reserved-zero byte.
func TestRegRecordRejectsUnknownBits(t *testing.T) {
	base := EncodeRegRecord(RegRecord{Root: 1, GroupTarget: 16, LeafType: 2, BranchType: 3})
	for _, mut := range []struct {
		name string
		off  int
		val  byte
	}{
		{"5 percent reserve on plain branch", 13, 0x04},
		{"10 percent reserve on plain branch", 13, 0x08},
		{"high policy bit", 13, 0x80},
		{"spill depth on non-buffered branch", 14, 1},
		{"exponent beyond the 64 KiB domain", 15, 5},
		{"policy on non-buffered branch", 13, 0x01},
	} {
		b := append([]byte(nil), base...)
		b[mut.off] = mut.val
		if _, err := DecodeRegRecord(b); !errors.Is(err, ErrCorrupt) {
			t.Errorf("%s: err=%v, want ErrCorrupt", mut.name, err)
		}
	}
}

// TestRegRecordExponentDomain pins byte 15's exact domain: exponents
// 0..4 (4..64 KiB over the fixed 4 KiB unit) round-trip, wire byte 5
// is rejected as ErrCorrupt, and a zero byte 15 decodes as exponent 0.
func TestRegRecordExponentDomain(t *testing.T) {
	if node.UnitSize<<MaxNodeSizeExp != node.MaxPageSize || MaxNodeSizeExp != 4 {
		t.Fatalf("MaxNodeSizeExp = %d, want 4 (64 KiB / 4 KiB)", MaxNodeSizeExp)
	}
	for exp := uint8(0); exp <= 4; exp++ {
		r := RegRecord{Root: 9, GroupTarget: 16, LeafType: 2, BranchType: 3, NodeSizeExp: exp}
		got, err := DecodeRegRecord(EncodeRegRecord(r))
		if err != nil || got.NodeSizeExp != exp {
			t.Fatalf("exponent %d: (%+v, %v)", exp, got, err)
		}
	}
	tooBig := EncodeRegRecord(RegRecord{Root: 9, GroupTarget: 16, LeafType: 2, BranchType: 3})
	tooBig[15] = 5
	if _, err := DecodeRegRecord(tooBig); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("wire exponent 5: err=%v, want ErrCorrupt", err)
	}
	old := EncodeRegRecord(RegRecord{Root: 9, GroupTarget: 16, LeafType: 2, BranchType: 3})
	if old[15] != 0 {
		t.Fatal("a geometry-free record wrote a nonzero byte 15")
	}
	got, err := DecodeRegRecord(old)
	if err != nil || got.NodeSizeExp != 0 {
		t.Fatalf("zero-exponent record: (%+v, %v), want exponent 0", got, err)
	}
}

// TestEncodeRegRecordRefusesOversizedExponent pins the writer's half
// of the exponent domain: an exponent the decoder must refuse never
// reaches the wire — encoding it is a caller bug and panics.
func TestEncodeRegRecordRefusesOversizedExponent(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("encode accepted an exponent beyond the structural cap")
		}
	}()
	EncodeRegRecord(RegRecord{GroupTarget: 16, LeafType: 2, BranchType: 3, NodeSizeExp: 5})
}

// TestEncodeRegRecordWireOffsets pins REQ-format-registry-record's
// wire table field by field at its offsets, with every field value
// distinct so a swap or an endianness flip cannot cancel: a round
// trip alone is symmetric and would pass with any two fields swapped
// in both directions.
func TestEncodeRegRecordWireOffsets(t *testing.T) {
	r := RegRecord{Root: 0x0102030405060708, SuffixWidth: 0x1112,
		GroupTarget: 0x21, LeafType: 0x31, BranchType: node.PageBranchSegBuffer,
		Policy: PolicyFence, SpillDepth: 0x51, NodeSizeExp: MaxNodeSizeExp}
	b := EncodeRegRecord(r)
	if len(b) != RegRecordSize {
		t.Fatalf("record is %d bytes, want %d", len(b), RegRecordSize)
	}
	if le.Uint64(b[0:]) != uint64(r.Root) || le.Uint16(b[8:]) != r.SuffixWidth ||
		b[10] != r.GroupTarget || b[11] != r.LeafType || b[12] != r.BranchType ||
		b[13] != r.Policy || b[14] != r.SpillDepth || b[15] != r.NodeSizeExp {
		t.Fatalf("a field landed off its wire offset: % x", b)
	}
}
