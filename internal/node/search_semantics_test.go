package node

import "testing"

// The package deliberately holds two binary-search tie semantics, and a
// parked conservative tie (a tail comparison that cannot read its key
// extent reports equality) is what makes the difference reachable: the
// comparator may then be zero over a run of indices.
//
//   - binarySearch early-exits on an exact comparison; on a tie run it
//     lands on an unspecified member, and callers trust the result only
//     after checking the parked failure.
//   - phase1 is tie-stable: its landing never undershoots the true
//     position — the bound the merge cursor's backward walk is
//     reasoned from. A contiguous zero run resolves to its LAST
//     member; scattered zeros may land earlier, still never below.
//
// Collapsing phase1 onto binarySearch silently traded the second
// semantic for the first; these pins make that trade a test failure.

// phase1Page fabricates a page header holding only a restart count —
// all phase1 reads.
func phase1Page(restarts int) []byte {
	p := make([]byte, 16)
	le.PutUint16(p[4:], uint16(restarts))
	return p
}

// cmpAgainst orders index i against a probe by table lookup.
func cmpAgainst(table []int) func(int) int {
	return func(i int) int { return table[i] }
}

func TestPhase1TieLandingNeverUndershoots(t *testing.T) {
	for _, tc := range []struct {
		name  string
		table []int // sign of restart key i vs the probe
		want  int
	}{
		{"tie run mid-table", []int{-1, 0, 0, 0, 1, 1}, 3},
		{"tie run at start", []int{0, 0, 1}, 1},
		{"tie run at end", []int{-1, -1, 0, 0}, 3},
		{"scattered zeros never undershoot", []int{-1, 0, 1, 0, 1}, 1},
		{"whole table tied", []int{0, 0, 0, 0, 0}, 4},
		{"single exact", []int{-1, 0, 1}, 1},
		{"no tie, below-all probe", []int{1, 1, 1}, -1},
		{"no tie, above-all probe", []int{-1, -1, -1}, 2},
		{"empty table", []int{}, -1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := phase1(phase1Page(len(tc.table)), cmpAgainst(tc.table))
			if got != tc.want {
				t.Fatalf("phase1 = %d, want %d (table %v)", got, tc.want, tc.table)
			}
		})
	}
}

func TestBinarySearchBoundsAndTies(t *testing.T) {
	for _, tc := range []struct {
		name  string
		table []int
		want  int
		exact bool
	}{
		{"empty", []int{}, 0, false},
		{"all below probe", []int{-1, -1, -1}, 3, false},
		{"all above probe", []int{1, 1, 1}, 0, false},
		{"insertion mid-table", []int{-1, -1, 1, 1}, 2, false},
		{"single exact", []int{-1, 0, 1}, 1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			idx, exact := binarySearch(len(tc.table), cmpAgainst(tc.table))
			if idx != tc.want || exact != tc.exact {
				t.Fatalf("binarySearch = (%d, %v), want (%d, %v)", idx, exact, tc.want, tc.exact)
			}
		})
	}
	// On a tie run the landing index is unspecified but must BE a tie
	// member, reported exact — never an insertion point beside the run.
	table := []int{-1, 0, 0, 0, 1}
	idx, exact := binarySearch(len(table), cmpAgainst(table))
	if !exact || table[idx] != 0 {
		t.Fatalf("tie run: binarySearch = (%d, %v), want an exact landing inside the run", idx, exact)
	}
}
