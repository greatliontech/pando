package tree

import (
	"fmt"
	"slices"

	"github.com/greatliontech/pando/internal/node"
)

// The registry is the tree of trees: one named entry per tree, holding
// its root and its per-tree configuration, published through the same
// single root swap as every data page — which is exactly what makes a
// multi-tree commit atomic. It is itself an ordinary tree with a fixed
// configuration, so opening, creating, and committing a tree are
// O(log n) in the tree count: tens of thousands of trees stay cheap by
// construction (no registry scans, no per-transaction costs linear in
// the tree count).
//
// Record wire layout (16 bytes, little-endian):
//
//	[0:8]   Root u64        the tree's root page (0 = empty tree)
//	[8:10]  SuffixWidth u16 declared version-suffix width (0 = none)
//	[10]    GroupTarget u8  restart-group size target
//	[11]    LeafType u8     leaf layout's page type byte
//	[12]    BranchType u8   branch layout's page type byte
//	[13]    Policy u8       buffer flags and reserve code
//	[14]    SpillDepth u8   sidecar chain bound (0 = no sidecar)
//	[15]    NodeSizeExp u8  node-size exponent (node = unit x 2^exp)
//
// RegRecordSize is the fixed 16-byte wire length of a registry record.
const RegRecordSize = 16

// MaxNodeSizeExp is the structural exponent cap: node size is bounded
// by the u16 in-node offset domain (64 KiB) over the fixed 4 KiB unit
// size, so valid exponents are 0..4 (REQ-format-node-geometry).
const MaxNodeSizeExp = 4

// RegRecord is one registry entry: a tree's root and configuration.
type RegRecord struct {
	Root        node.UnitID
	SuffixWidth uint16
	GroupTarget uint8
	LeafType    byte
	BranchType  byte
	Policy      byte  // buffer flags and reserve code
	SpillDepth  uint8 // sidecar chain bound: 0 = no sidecar
	NodeSizeExp uint8 // node-size exponent: node = unit x 2^exp (REQ-format-node-geometry)
}

// Zero selects unfenced buffers, full drains and dense packing.
const (
	PolicyFence        byte = 0x01 // buffered pages carry the key-prefix fence band
	PolicyDrainFullest byte = 0x02 // enqueue tries the fullest child band first when unlinked
	reserveShift            = 2
	reserveStep             = 5
	maxReserveCode          = 100/reserveStep - 1
)

// ReservePolicy encodes the percentage in the high six policy bits.
func ReservePolicy(percent uint8) (byte, error) {
	if percent%reserveStep != 0 || percent/reserveStep > maxReserveCode {
		return 0, fmt.Errorf("pando: buffer reserve %d must be a multiple of 5 in [0, 95]", percent)
	}
	return (percent / reserveStep) << reserveShift, nil
}

// BufferReservePercent returns the validated record's branch packing target.
func (r RegRecord) BufferReservePercent() uint8 {
	return (r.Policy >> reserveShift) * reserveStep
}

// EncodeRegRecordInto writes r into dst and returns dst[:]. An exponent
// beyond the structural cap is a caller bug and panics.
func EncodeRegRecordInto(dst *[RegRecordSize]byte, r RegRecord) []byte {
	if r.NodeSizeExp > MaxNodeSizeExp {
		panic(fmt.Sprintf("tree: registry record with node-size exponent %d beyond the structural cap %d", r.NodeSizeExp, MaxNodeSizeExp))
	}
	le.PutUint64(dst[0:], uint64(r.Root))
	le.PutUint16(dst[8:], r.SuffixWidth)
	dst[10] = r.GroupTarget
	dst[11] = r.LeafType
	dst[12] = r.BranchType
	dst[13] = r.Policy
	dst[14] = r.SpillDepth
	dst[15] = r.NodeSizeExp
	return dst[:]
}

// EncodeRegRecord renders r into its 16-byte wire form. An exponent
// beyond the structural cap is a caller bug and panics: the engine
// validates geometry before any record reaches the wire, and a
// silently written record the decoder must refuse would strand the
// tree.
func EncodeRegRecord(r RegRecord) []byte {
	var b [RegRecordSize]byte
	return append([]byte(nil), EncodeRegRecordInto(&b, r)...)
}

// DecodeRegRecord parses a registry entry.
func DecodeRegRecord(b []byte) (RegRecord, error) {
	if len(b) != RegRecordSize {
		return RegRecord{}, fmt.Errorf("%w: registry record of %d bytes, want %d", ErrCorrupt, len(b), RegRecordSize)
	}
	if b[10] == 0 {
		return RegRecord{}, fmt.Errorf("%w: registry record carries zero group target", ErrCorrupt)
	}
	leaves := node.LeafTypes()
	if !slices.Contains(leaves[:], b[11]) {
		return RegRecord{}, fmt.Errorf("%w: registry record carries unknown leaf layout %#x", ErrCorrupt, b[11])
	}
	branches := node.BranchTypes()
	if !slices.Contains(branches[:], b[12]) {
		return RegRecord{}, fmt.Errorf("%w: registry record carries unknown branch layout %#x", ErrCorrupt, b[12])
	}
	if b[13]>>reserveShift > maxReserveCode {
		return RegRecord{}, fmt.Errorf("%w: registry record carries unknown reserve code %d", ErrCorrupt, b[13]>>reserveShift)
	}
	if b[15] > MaxNodeSizeExp {
		return RegRecord{}, fmt.Errorf("%w: registry record carries node-size exponent %d beyond the 64 KiB domain", ErrCorrupt, b[15])
	}
	if b[14] != 0 && b[12] != node.PageBranchSegBuffer {
		return RegRecord{}, fmt.Errorf("%w: registry record carries spill depth %d on non-buffered branch type %#x", ErrCorrupt, b[14], b[12])
	}
	if b[13] != 0 && b[12] != node.PageBranchSegBuffer {
		// The writer refuses this shape; a record carrying it is
		// foreign or corrupt — same posture as unknown bits.
		return RegRecord{}, fmt.Errorf("%w: registry record carries flush policy %#x on non-buffered branch type %#x", ErrCorrupt, b[13], b[12])
	}
	return RegRecord{
		Root:        node.UnitID(le.Uint64(b[0:])),
		SuffixWidth: le.Uint16(b[8:]),
		GroupTarget: b[10],
		LeafType:    b[11],
		BranchType:  b[12],
		Policy:      b[13],
		SpillDepth:  b[14],
		NodeSizeExp: b[15],
	}, nil
}

// RegistryConfig is the registry tree's own fixed configuration:
// interleaved leaves and plain branches (small hot tree, full keys),
// no version suffix, single-unit 4 KiB frames.
func RegistryConfig(checksums, encrypted bool) node.Config {
	cfg := node.Config{
		PageSize:    node.UnitSize,
		GroupTarget: 16,
		LeafType:    node.PageLeafInterleaved,
		BranchType:  node.PageBranchPlain,
		Checksums:   checksums,
		Encrypted:   encrypted,
	}
	cfg.InlineT = node.DeriveInlineT(&cfg)
	return cfg
}

// RegistryLayouts are the registry tree's bound layouts.
func RegistryLayouts() (Leaf, Branch) {
	return node.LeafInterleaved{}, node.BranchPlain{}
}
