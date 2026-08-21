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
