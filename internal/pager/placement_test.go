package pager

import "github.com/greatliontech/pando/internal/node"

// setStepExclusion installs a ranged exclusion [lo, hi) as the step's
// placement, best-fit off — the servable model's direct-test form of
// a bar with an interior edge, which production composes from a
// compaction bound (open to the top) or the circuit's windows alone.
func (p *Pager) setStepExclusion(lo, hi node.UnitID) {
	p.step = stepPlacement{excl: node.UnitRange{Lo: lo, Hi: hi}}
}
