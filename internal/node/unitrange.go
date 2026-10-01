package node

// UnitRange is a half-open [Lo, Hi) range of units — the one shape
// every window set shares: a relocation target, a defrag circuit's
// window, a packed-ledger entry, a maintenance step's exclusion.
type UnitRange struct{ Lo, Hi UnitID }

// Overlaps reports whether the run [lo, hi) overlaps any range of rs,
// a sorted, disjoint set: the last range starting before hi is the
// only candidate, and it overlaps iff it extends past lo. Membership
// is whole-run — a caller probes a frame as [head, head+units),
// never the head alone, so a straddling frame's tail units count.
// The bisection is written out: the relocation walk probes every
// frame and extent run it visits, and the generic search costs a
// call per probe plus an indirect compare per step there.
func Overlaps(rs []UnitRange, lo, hi UnitID) bool {
	i, j := 0, len(rs)
	for i < j {
		mid := int(uint(i+j) >> 1)
		if rs[mid].Lo < hi {
			i = mid + 1
		} else {
			j = mid
		}
	}
	return i > 0 && rs[i-1].Hi > lo
}
