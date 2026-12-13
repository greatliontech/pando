package node

import (
	"bytes"
	"testing"
)

// The package deliberately holds two binary-search tie semantics across
// its production search loops, and a parked conservative tie (a TailCompare
// callback that cannot read its key extent reports 0 and parks the failure)
// is what makes the difference reachable: the comparator may then be zero
// over a run of indices.
//
//   - Branch Descend / DescendIdx early-exits on an exact comparison; on a
//     tie run it lands on an unspecified tie member (routing to that
//     separator's right child), and callers trust the result only after
//     checking the parked failure.
//   - Leaf SeekGroup (both LeafInterleaved and LeafSegregated's segSeekTail)
//     is tie-stable: its landing never undershoots the true position — the
//     bound the merge cursor's backward walk is reasoned from. A contiguous
//     zero run resolves to its LAST member; scattered zeros may land
//     earlier, still never below.

func TestPhase1TieLandingNeverUndershoots(t *testing.T) {
	cfg := &Config{PageSize: 4096, GroupTarget: 4, InlineT: 48, Checksums: true}
	resident := bytes.Repeat([]byte{'a'}, cfg.InlineT)
	probe := bytes.Repeat([]byte{'a'}, cfg.InlineT+8)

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
			entries := make([]Entry, len(tc.table))
			refs := make([]KeyExtentRef, len(tc.table))
			for i := range tc.table {
				refs[i] = KeyExtentRef{Page: UnitID(100 + i), Len: uint32(len(probe))}
				entries[i] = Entry{Key: resident, Val: []byte("v"), KeyExt: &refs[i]}
			}
			tailCmp := func(ref KeyExtentRef, _ []byte) int {
				return tc.table[int(ref.Page-100)]
			}
			for _, lf := range []leaf{LeafInterleaved{}, LeafSegregated{}} {
				page := make([]byte, cfg.PageSize)
				if gotBuilt := lf.Build(cfg, page, entries); gotBuilt != len(entries) {
					t.Fatalf("%T Build = %d, want %d", lf, gotBuilt, len(entries))
				}
				got, err := lf.SeekGroup(cfg, page, probe, tailCmp)
				if err != nil || got != tc.want {
					t.Fatalf("%T SeekGroup = (%d, %v), want (%d, nil) (table %v)", lf, got, err, tc.want, tc.table)
				}
			}
		})
	}
}

func TestBinarySearchBoundsAndTies(t *testing.T) {
	cfg := &Config{PageSize: 4096, GroupTarget: 4, InlineT: 48, Checksums: true}
	resident := bytes.Repeat([]byte{'a'}, cfg.InlineT)
	probe := bytes.Repeat([]byte{'a'}, cfg.InlineT+8)

	buildBranch := func(t *testing.T, br branch, table []int) ([]byte, TailCompare) {
		t.Helper()
		seps := make([]Sep, len(table))
		refs := make([]KeyExtentRef, len(table))
		for i := range table {
			refs[i] = KeyExtentRef{Page: UnitID(100 + i), Len: uint32(len(probe))}
			seps[i] = Sep{Key: resident, Ptr: UnitID(i + 1), KeyExt: &refs[i]}
		}
		page := make([]byte, cfg.PageSize)
		if gotBuilt := br.Build(cfg, page, seps, 0); gotBuilt != len(seps) {
			t.Fatalf("%T Build = %d, want %d", br, gotBuilt, len(seps))
		}
		tailCmp := func(ref KeyExtentRef, _ []byte) int {
			return table[int(ref.Page-100)]
		}
		return page, tailCmp
	}

	for _, tc := range []struct {
		name      string
		table     []int
		wantChild UnitID
	}{
		{"empty", []int{}, 0},
		{"all below probe", []int{-1, -1, -1}, 3},
		{"all above probe", []int{1, 1, 1}, 0},
		{"insertion mid-table", []int{-1, -1, 1, 1}, 2},
		{"single exact", []int{-1, 0, 1}, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, br := range []branch{BranchPlain{}, BranchSegregated{}, BranchBuffered{}} {
				page, tailCmp := buildBranch(t, br, tc.table)
				idx, child, err := br.DescendIdx(cfg, page, probe, tailCmp)
				if err != nil || child != tc.wantChild || UnitID(idx+1) != tc.wantChild {
					t.Fatalf("%T DescendIdx = (%d, %d, %v), want (%d, %d, nil)", br, idx, child, err, int(tc.wantChild)-1, tc.wantChild)
				}
			}
		})
	}
	// On a tie run the landing separator index is unspecified, but must be an
	// exact tie member idx in [1..3] (routing to right child idx+1 in [2..4]).
	tieTable := []int{-1, 0, 0, 0, 1}
	for _, br := range []branch{BranchPlain{}, BranchSegregated{}, BranchBuffered{}} {
		page, tailCmp := buildBranch(t, br, tieTable)
		idx, child, err := br.DescendIdx(cfg, page, probe, tailCmp)
		if err != nil || idx < 1 || idx > 3 || tieTable[idx] != 0 || child != UnitID(idx+1) {
			t.Fatalf("%T tie run: DescendIdx = (%d, %d, %v), want tie member in [1..3] and child idx+1", br, idx, child, err)
		}
	}
}
