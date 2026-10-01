package node

import (
	"math/rand/v2"
	"sort"
	"testing"
)

// TestOverlapsMatchesTheLinearScan pins the bisection against the
// definition: over seeded sorted, disjoint sets, a probe overlaps
// iff some range does by the half-open rule — the edges exact (a run
// ending at a range's start, or starting at its end, is outside),
// the empty set and the open-ended range (Hi at the id space's top)
// included.
func TestOverlapsMatchesTheLinearScan(t *testing.T) {
	linear := func(rs []UnitRange, lo, hi UnitID) bool {
		for _, r := range rs {
			if r.Lo < hi && r.Hi > lo {
				return true
			}
		}
		return false
	}
	// Anchor cases first: every edge named.
	rs := []UnitRange{{Lo: 10, Hi: 20}, {Lo: 30, Hi: 31}, {Lo: 40, Hi: ^UnitID(0)}}
	for _, c := range []struct {
		lo, hi UnitID
		want   bool
	}{
		{0, 10, false},              // ends at a range's start
		{0, 11, true},               // one unit in
		{19, 20, true},              // the last unit
		{20, 30, false},             // between: ends at the next start
		{20, 31, true},              // reaches the one-unit range
		{31, 40, false},             // ends at the open range's start
		{31, 41, true},              // one unit into the open range
		{5, 25, true},               // straddles whole
		{12, 15, true},              // inside
		{1 << 60, ^UnitID(0), true}, // deep in the open range
		{0, 1, false},               // below everything
	} {
		if got := Overlaps(rs, c.lo, c.hi); got != c.want {
			t.Fatalf("Overlaps([%d,%d)) = %v, want %v", c.lo, c.hi, got, c.want)
		}
	}
	if Overlaps(nil, 0, ^UnitID(0)) {
		t.Fatal("the empty set overlaps")
	}
	// Seeded sets against the scan.
	rng := rand.New(rand.NewPCG(11, 17))
	for set := 0; set < 200; set++ {
		var rs []UnitRange
		next := UnitID(rng.IntN(8))
		for n := rng.IntN(12); n > 0; n-- {
			lo := next + UnitID(rng.IntN(6))
			hi := lo + 1 + UnitID(rng.IntN(9))
			rs = append(rs, UnitRange{Lo: lo, Hi: hi})
			next = hi
		}
		if !sort.SliceIsSorted(rs, func(i, j int) bool { return rs[i].Lo < rs[j].Lo }) {
			t.Fatal("fixture not sorted")
		}
		for probe := 0; probe < 50; probe++ {
			lo := UnitID(rng.IntN(int(next) + 4))
			hi := lo + 1 + UnitID(rng.IntN(12))
			if got, want := Overlaps(rs, lo, hi), linear(rs, lo, hi); got != want {
				t.Fatalf("set %d: Overlaps(%v, [%d,%d)) = %v, scan says %v", set, rs, lo, hi, got, want)
			}
		}
	}
}
