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

// TestConfigValidateUnitSize pins the geometry rule
// (REQ-format-node-geometry): UnitSize, when set, is a power of two in
// [1 KiB, 4 KiB] dividing PageSize — the exponent encoding's
// arithmetic restated as the config's precondition — and zero means
// single-unit frames.
func TestConfigValidateUnitSize(t *testing.T) {
	ok := []Config{
		{PageSize: 4096, GroupTarget: 16},
		{PageSize: 4096, UnitSize: 4096, GroupTarget: 16},
		{PageSize: 8192, UnitSize: 4096, GroupTarget: 16},
		{PageSize: 65536, UnitSize: 1024, GroupTarget: 16},
		{PageSize: 4096, UnitSize: 1024, GroupTarget: 16},
	}
	for _, c := range ok {
		if err := c.Validate(); err != nil {
			t.Fatalf("Validate(%d/%d): %v", c.PageSize, c.UnitSize, err)
		}
	}
	bad := []Config{
		{PageSize: 4096, UnitSize: 512, GroupTarget: 16},  // below the unit range
		{PageSize: 4096, UnitSize: 8192, GroupTarget: 16}, // above the unit range
		{PageSize: 4096, UnitSize: 3072, GroupTarget: 16}, // not a power of two
		{PageSize: 8192, UnitSize: 4096 - 8, GroupTarget: 16},
	}
	for _, c := range bad {
		if err := c.Validate(); err == nil {
			t.Fatalf("Validate accepted unit size %d under page size %d", c.UnitSize, c.PageSize)
		}
	}
	if got := (&Config{PageSize: 8192, UnitSize: 4096}).FrameUnits(); got != 2 {
		t.Fatalf("FrameUnits = %d, want 2", got)
	}
	if got := (&Config{PageSize: 8192}).FrameUnits(); got != 1 {
		t.Fatalf("zero-unit FrameUnits = %d, want 1", got)
	}
}

// TestConfigValidateNodeCap: a node size above the 64 KiB structural
// cap is refused whatever the unit size.
func TestConfigValidateNodeCap(t *testing.T) {
	c := Config{PageSize: 131072, UnitSize: 1024, GroupTarget: 16}
	if err := c.Validate(); err == nil {
		t.Fatalf("Validate accepted page size %d above the 64 KiB cap", c.PageSize)
	}
}
