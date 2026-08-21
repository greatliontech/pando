package tree

import (
	"fmt"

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
//	[13]    Policy u8       flush-policy bits
//	[14]    SpillDepth u8   sidecar chain bound (0 = no sidecar)
//	[15]    reserved        zero
const regRecordSize = 16

// RegRecord is one registry entry: a tree's root and configuration.
type RegRecord struct {
	Root        node.PageID
	SuffixWidth uint16
	GroupTarget uint8
	LeafType    byte
	BranchType  byte
	Policy      byte  // flush-policy bits (PolicyFence, PolicyDrainFullest)
	SpillDepth  uint8 // sidecar chain bound: 0 = no sidecar
}

// Flush-policy bits of a registry record's Policy byte. Zero means the
// original behavior: unfenced buffers, no sidecar, full drains.
const (
	PolicyFence        byte = 0x01 // buffered pages carry the key-prefix fence band
	PolicyDrainFullest byte = 0x04 // drains deliver only the fullest child band
	policyKnown             = PolicyFence | PolicyDrainFullest
	// Bit 0x02 once carried the single-sidecar toggle; the SpillDepth
	// byte is its sole successor (one field, no agreement to
	// maintain), and readers reject the bit as unknown.
)

// EncodeRegRecord renders r into its 16-byte wire form.
func EncodeRegRecord(r RegRecord) []byte {
	b := make([]byte, regRecordSize)
	le.PutUint64(b[0:], uint64(r.Root))
	le.PutUint16(b[8:], r.SuffixWidth)
	b[10] = r.GroupTarget
	b[11] = r.LeafType
	b[12] = r.BranchType
	b[13] = r.Policy
	b[14] = r.SpillDepth
	return b
}

// DecodeRegRecord parses a registry entry.
func DecodeRegRecord(b []byte) (RegRecord, error) {
	if len(b) != regRecordSize {
		return RegRecord{}, fmt.Errorf("%w: registry record of %d bytes, want %d", ErrCorrupt, len(b), regRecordSize)
	}
	if b[13]&^policyKnown != 0 || b[15] != 0 {
		return RegRecord{}, fmt.Errorf("%w: registry record carries unknown policy/reserved bits %x", ErrCorrupt, b[13:16])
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
		Root:        node.PageID(le.Uint64(b[0:])),
		SuffixWidth: le.Uint16(b[8:]),
		GroupTarget: b[10],
		LeafType:    b[11],
		BranchType:  b[12],
		Policy:      b[13],
		SpillDepth:  b[14],
	}, nil
}

// RegistryConfig is the registry tree's own fixed configuration:
// interleaved leaves and plain branches (small hot tree, full keys),
// no version suffix.
func RegistryConfig(pageSize int, checksums bool) node.Config {
	return node.Config{PageSize: pageSize, GroupTarget: 16, Checksums: checksums}
}

// RegistryLayouts are the registry tree's bound layouts.
func RegistryLayouts() (Leaf, Branch) {
	return node.LeafInterleaved{}, node.BranchPlain{}
}
