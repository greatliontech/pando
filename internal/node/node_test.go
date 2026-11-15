package node

import "testing"

// TestConfigValidateSpillDepth pins the single bound: Validate refuses
// a spill depth outside [0, MaxSpillDepth] — the internal tier's only
// guard (the public TreeConfig type is a byte, unrepresentable there).
func TestConfigValidateSpillDepth(t *testing.T) {
	base := Config{PageSize: 4096, GroupTarget: 16}
	for _, d := range []int{-1, MaxSpillDepth + 1} {
		c := base
		c.SpillDepth = d
		if err := c.Validate(); err == nil {
			t.Fatalf("Validate accepted spill depth %d", d)
		}
	}
	for _, d := range []int{0, 1, MaxSpillDepth} {
		c := base
		c.SpillDepth = d
		if err := c.Validate(); err != nil {
			t.Fatalf("Validate refused legal spill depth %d: %v", d, err)
		}
	}
}

// TestConfigValidatePageSize pins the geometry rule
// (REQ-format-node-geometry): PageSize is a power of two in [4 KiB,
// 64 KiB] (UnitSize x 2^NodeSizeExp for exponents 0..4), and
// FrameUnits counts 4 KiB allocation units.
func TestConfigValidatePageSize(t *testing.T) {
	ok := []Config{
		{PageSize: 4096, GroupTarget: 16},
		{PageSize: 8192, GroupTarget: 16},
		{PageSize: 16384, GroupTarget: 16},
		{PageSize: 32768, GroupTarget: 16},
		{PageSize: 65536, GroupTarget: 16},
	}
	for _, c := range ok {
		if err := c.Validate(); err != nil {
			t.Fatalf("Validate(%d): %v", c.PageSize, err)
		}
	}
	bad := []Config{
		{PageSize: 0, GroupTarget: 16},
		{PageSize: 1024, GroupTarget: 16},   // below the 4 KiB unit size
		{PageSize: 2048, GroupTarget: 16},   // below the 4 KiB unit size
		{PageSize: 6144, GroupTarget: 16},   // not a power of two
		{PageSize: 131072, GroupTarget: 16}, // above the 64 KiB cap
	}
	for _, c := range bad {
		if err := c.Validate(); err == nil {
			t.Fatalf("Validate accepted page size %d", c.PageSize)
		}
	}
	if got := (&Config{PageSize: 4096}).FrameUnits(); got != 1 {
		t.Fatalf("4 KiB FrameUnits = %d, want 1", got)
	}
	if got := (&Config{PageSize: 8192}).FrameUnits(); got != 2 {
		t.Fatalf("8 KiB FrameUnits = %d, want 2", got)
	}
	if got := (&Config{PageSize: 65536}).FrameUnits(); got != 16 {
		t.Fatalf("64 KiB FrameUnits = %d, want 16", got)
	}
}
