package tree

import (
	"bytes"
	"fmt"

	"github.com/greatliontech/pando/internal/node"
)

// EstimateSpan returns an estimated fraction in [0, 1] of the tree's
// keyspace covered by half-open [lo, hi) (nil lo unbounded below, nil hi
// unbounded above) from interior branch fanout divergence and leaf
// restart-group positions without decoding leaf entries
// (REQ-core-estimate-span).
func (t *Tree) EstimateSpan(lo, hi []byte) (float64, error) {
	if err := t.gate(); err != nil {
		return 0, err
	}
	if t.root == 0 {
		return 0, nil
	}
	if hi != nil && bytes.Compare(lo, hi) >= 0 {
		return 0, nil
	}
	if lo == nil && hi == nil {
		b, isLeaf, err := t.nodePage(t.root)
		if err != nil {
			return 0, err
		}
		if !isLeaf && t.branch.Ptr0(&t.cfg, b) == 0 {
			return 0, fmt.Errorf("%w: root branch %d has null child 0", ErrCorrupt, t.root)
		}
		return 1, nil
	}
	if lo == nil {
		phi, err := t.boundPos(t.root, 0, 0, 1, hi, true)
		if err != nil {
			return 0, err
		}
		return clampUnit(phi), nil
	}
	if hi == nil {
		plo, err := t.boundPos(t.root, 0, 0, 1, lo, false)
		if err != nil {
			return 0, err
		}
		return clampUnit(1 - plo), nil
	}

	// Both bounds finite with lo < hi: walk their shared ancestor prefix
	// once so common upper branches are verified and binary-searched once,
	// then finish each bound down its diverging child subtree.
	id := t.root
	L, R := 0.0, 1.0
	for depth := 0; ; depth++ {
		if depth > maxDepth {
			return 0, fmt.Errorf("%w: span estimate exceeded depth %d", ErrCorrupt, maxDepth)
		}
		b, isLeaf, err := t.nodePage(id)
		if err != nil {
			return 0, err
		}
		if isLeaf {
			glo, err := t.leaf.SeekGroup(&t.cfg, b, lo, t.tcFn)
			if err != nil {
				return 0, t.verdict(id, err)
			}
			if err := t.checkTC(); err != nil {
				return 0, err
			}
			ghi, err := t.leaf.SeekGroup(&t.cfg, b, hi, t.tcFn)
			if err != nil {
				return 0, t.verdict(id, err)
			}
			if err := t.checkTC(); err != nil {
				return 0, err
			}
			if glo > ghi {
				return 0, fmt.Errorf("%w: leaf %d restart order inverted (%d > %d)", ErrCorrupt, id, glo, ghi)
			}
			nGrps := node.Groups(b)
			plo := spanGrid(L, R, max(glo, 0), nGrps)
			phi := spanGrid(L, R, ghi+1, nGrps)
			return clampUnit(phi - plo), nil
		}
		nsep := t.branch.SepCount(&t.cfg, b)
		n := nsep + 1
		idxLo, childLo, err := t.branch.DescendIdx(&t.cfg, b, lo, t.tcFn)
		if err != nil {
			return 0, t.verdict(id, err)
		}
		if err := t.checkTC(); err != nil {
			return 0, err
		}
		idxHi, childHi, err := t.branch.DescendIdx(&t.cfg, b, hi, t.tcFn)
		if err != nil {
			return 0, t.verdict(id, err)
		}
		if err := t.checkTC(); err != nil {
			return 0, err
		}
		if childLo == 0 || childHi == 0 {
			return 0, fmt.Errorf("%w: branch %d chose null child", ErrCorrupt, id)
		}
		ciLo, ciHi := idxLo+1, idxHi+1
		if ciLo > ciHi {
			return 0, fmt.Errorf("%w: branch %d separator order inverted (%d > %d)", ErrCorrupt, id, ciLo, ciHi)
		}
		if ciLo == ciHi {
			L, R = spanGrid(L, R, ciLo, n), spanGrid(L, R, ciLo+1, n)
			id = childLo
			continue
		}
		plo, err := t.boundPos(childLo, depth+1, spanGrid(L, R, ciLo, n), spanGrid(L, R, ciLo+1, n), lo, false)
		if err != nil {
			return 0, err
		}
		phi, err := t.boundPos(childHi, depth+1, spanGrid(L, R, ciHi, n), spanGrid(L, R, ciHi+1, n), hi, true)
		if err != nil {
			return 0, err
		}
		return clampUnit(phi - plo), nil
	}
}

func (t *Tree) boundPos(id node.UnitID, depth int, L, R float64, bound []byte, upper bool) (float64, error) {
	for ; ; depth++ {
		if depth > maxDepth {
			return 0, fmt.Errorf("%w: span estimate exceeded depth %d", ErrCorrupt, maxDepth)
		}
		b, isLeaf, err := t.nodePage(id)
		if err != nil {
			return 0, err
		}
		if isLeaf {
			g, err := t.leaf.SeekGroup(&t.cfg, b, bound, t.tcFn)
			if err != nil {
				return 0, t.verdict(id, err)
			}
			if err := t.checkTC(); err != nil {
				return 0, err
			}
			nGrps := node.Groups(b)
			if upper {
				return spanGrid(L, R, g+1, nGrps), nil
			}
			return spanGrid(L, R, max(g, 0), nGrps), nil
		}
		n := t.branch.SepCount(&t.cfg, b) + 1
		idx, child, err := t.branch.DescendIdx(&t.cfg, b, bound, t.tcFn)
		if err != nil {
			return 0, t.verdict(id, err)
		}
		if err := t.checkTC(); err != nil {
			return 0, err
		}
		if child == 0 {
			return 0, fmt.Errorf("%w: branch %d chose null child", ErrCorrupt, id)
		}
		ci := idx + 1
		L, R = spanGrid(L, R, ci, n), spanGrid(L, R, ci+1, n)
		id = child
	}
}

// spanGrid subdivides [lo, hi] into n equal buckets and returns bucket
// boundary k in [0, n], preserving exact IEEE-754 endpoint continuity
// between child ci's upper edge and child ci+1's lower edge.
func spanGrid(lo, hi float64, k, n int) float64 {
	if k <= 0 || n <= 0 {
		return lo
	}
	if k >= n {
		return hi
	}
	p := lo + (hi-lo)*(float64(k)/float64(n))
	return min(hi, max(lo, p))
}

func clampUnit(v float64) float64 {
	if v <= 0 {
		return 0
	}
	if v >= 1 {
		return 1
	}
	return v
}
