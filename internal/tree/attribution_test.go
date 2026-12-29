package tree

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/greatliontech/pando/internal/node"
)

// TestUnitAttributionExact pins the write-attribution counter set
// against the pager's own ground truth twice over: the kind columns'
// sum delta must EQUAL the allocation frontier's delta after every
// phase (in this tier EVERY page the pager hands out flows through a
// tree operation — no floors, no drift budget), and in the
// non-loader subtests each node column must EQUAL a by-type census
// of every page the pager ever handed out (memPager never reuses
// ids and never rewrites retired pages, so the census is exact —
// this is what pins each statically-kinded site to the RIGHT
// column, which presence checks cannot). Both oracles presuppose
// the fixture never rolls back a savepoint: the counters are
// alloc-time upper bounds, exact only rollback-free. Phases cover
// all counting sites: cross-commit shadows and fresh
// leaf/branch/root allocations, both leaf layouts, buffered
// branches with sidecars (fresh and shadowed), extent runs
// including a non-page-multiple length (the ceiling arithmetic),
// and the bulk loader over both the window path and the slab
// fallback.
func TestUnitAttributionExact(t *testing.T) {
	type baseline struct {
		next node.UnitID
		ctr  uint64
	}
	check := func(t *testing.T, m *memPager, ctr *UnitCounters, base baseline, phase string) baseline {
		t.Helper()
		handed := uint64(m.next - base.next)
		total := ctr.Snapshot().Total()
		counted := total - base.ctr
		if counted != handed {
			t.Fatalf("%s: kind columns advanced %d, pager handed out %d pages — a counting site is missing, names no kind, or over-counts", phase, counted, handed)
		}
		return baseline{m.next, total}
	}
	// kinds asserts which decomposition columns a phase produced —
	// each mask position: leaf, branch, sidecar, overflow, bulk.
	kinds := func(t *testing.T, ctr *UnitCounters, phase string, leaf, branch, sidecar, overflow, bulk bool) {
		t.Helper()
		k := ctr.Snapshot()
		for _, c := range []struct {
			name string
			want bool
			got  uint64
		}{
			{"leaf", leaf, k.Leaf},
			{"branch", branch, k.Branch},
			{"sidecar", sidecar, k.Sidecar},
			{"overflow", overflow, k.Overflow},
			{"bulk", bulk, k.Bulk},
		} {
			if c.want && c.got == 0 {
				t.Fatalf("%s: expected %s pages, counted none", phase, c.name)
			}
			if !c.want && c.got != 0 {
				t.Fatalf("%s: expected no %s pages, counted %d", phase, c.name, c.got)
			}
		}
	}

	// census counts every page the pager ever handed out by its wire
	// type byte. Extent CONTENT pages carry raw value bytes, so the
	// fixtures' fill bytes are chosen outside the type-byte range — a
	// content page can never masquerade as a node — and the
	// discipline is ENFORCED, not just documented: everything
	// unclassified must be exactly the extent content (Overflow minus
	// the counted heads), so a fixture filling with 0x01-0x07 breaks
	// the identity instead of inflating the tally. Loader-built pages
	// are typed leaf/branch but counted Bulk, so the census applies
	// only to non-loader subtests. The type switch deliberately
	// DUPLICATES the tree's own typing (nodeKind at the shadow site,
	// the sidecar and extent counting sites) rather than calling it:
	// folding them would make a classifier mutation self-consistent
	// and invisible (the same trap memPager.AllocExtent documents).
	census := func(t *testing.T, m *memPager, ctr *UnitCounters, phase string) {
		t.Helper()
		var leaf, branch, sidecar, heads, other uint64
		for id := node.UnitID(1); id < m.next; id++ {
			switch node.TypeOf(m.Unit(id)) {
			case node.PageLeafInterleaved, node.PageLeafSegregated:
				leaf++
			case node.PageBranchPlain, node.PageBranchSegBase, node.PageBranchSegBuffer:
				branch++
			case node.PageBufferSidecar:
				sidecar++
			case node.PageOverflowHead:
				heads++
			default:
				other++
			}
		}
		k := ctr.Snapshot()
		if k.Leaf != leaf || k.Branch != branch || k.Sidecar != sidecar {
			t.Fatalf("%s: columns leaf=%d branch=%d sidecar=%d, census leaf=%d branch=%d sidecar=%d — a counting site names the wrong kind",
				phase, k.Leaf, k.Branch, k.Sidecar, leaf, branch, sidecar)
		}
		if want := k.Overflow - heads; other != want {
			t.Fatalf("%s: %d unclassified pages, want %d (extent content) — a fixture byte strayed into the type range or extent accounting drifted",
				phase, other, want)
		}
	}

	t.Run("plain-shadows-and-extents", func(t *testing.T) {
		cfg := node.Config{PageSize: 4096, GroupTarget: 16, InlineT: 64}
		m := newMemPager()
		var ctr UnitCounters
		tr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchPlain{}, 0, m, &ctr)
		base := baseline{m.next, 0}
		val := bytes.Repeat([]byte{0xAB}, 300)
		// Three commits over the same keys: after the first, every
		// touched page is committed state and must be shadowed.
		for commit := range 3 {
			// Stamp outside the wire type-byte range: this byte lands
			// as extent CONTENT pages' first byte, and the census must
			// never mistake content for a node page.
			val[0] = 0xA0 + byte(commit)
			for i := range 400 {
				if err := tr.Put(fmt.Appendf(nil, "k%06d", i), val); err != nil {
					t.Fatal(err)
				}
			}
			m.commitAll()
		}
		base = check(t, m, &ctr, base, "plain overwrites")
		// Magnitude, not just presence: a shallow tree's shadows are
		// overwhelmingly leaves — a leaf/branch misclassification at
		// the shadow site inverts this.
		if k := ctr.Snapshot(); k.Leaf <= k.Branch {
			t.Fatalf("plain overwrites: leaf=%d <= branch=%d — shadow-site classification inverted", k.Leaf, k.Branch)
		}
		// Extents: an exact page multiple and a non-multiple (the
		// ceiling term), plus the head pages.
		for i, sz := range []int{64 << 10, 10_000} {
			if err := tr.Put([]byte{byte(i), 'x'}, bytes.Repeat([]byte{0xCD}, sz)); err != nil {
				t.Fatal(err)
			}
		}
		m.commitAll()
		check(t, m, &ctr, base, "extent runs")
		kinds(t, &ctr, "plain tree", true, true, false, true, false)
		census(t, m, &ctr, "plain tree")
	})

	t.Run("segregated-leaf-shadows", func(t *testing.T) {
		cfg := node.Config{PageSize: 4096, GroupTarget: 16, InlineT: 64}
		m := newMemPager()
		var ctr UnitCounters
		tr := NewWriter(cfg, node.LeafSegregated{}, node.BranchSegregated{}, 0, m, &ctr)
		base := baseline{m.next, 0}
		// Inline-sized values: this subtest pins the segregated LEAF
		// classification, so every byte stays in leaf pages.
		val := bytes.Repeat([]byte{0xAB}, 48)
		for commit := range 3 {
			val[0] = 0xA0 + byte(commit) // per-commit rewrite forces shadows
			for i := range 400 {
				if err := tr.Put(fmt.Appendf(nil, "k%06d", i), val); err != nil {
					t.Fatal(err)
				}
			}
			m.commitAll()
		}
		check(t, m, &ctr, base, "segregated overwrites")
		kinds(t, &ctr, "segregated tree", true, true, false, false, false)
		census(t, m, &ctr, "segregated tree")
	})

	t.Run("buffered-sidecars", func(t *testing.T) {
		cfg := node.Config{PageSize: 4096, GroupTarget: 16, InlineT: 64, BufferFence: true, SpillDepth: 1}
		m := newMemPager()
		var ctr UnitCounters
		tr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchBuffered{}, 0, m, &ctr)
		base := baseline{m.next, 0}
		val := bytes.Repeat([]byte{0xEE}, 48)
		for commit := range 6 {
			for i := range 900 {
				h := uint32(commit*900+i) * 2654435761
				if err := tr.Put([]byte{byte(h >> 24), byte(h >> 16), byte(h >> 8), byte(commit)}, val); err != nil {
					t.Fatal(err)
				}
			}
			m.commitAll()
		}
		check(t, m, &ctr, base, "buffered sidecars")
		kinds(t, &ctr, "buffered tree", true, true, true, false, false)
		census(t, m, &ctr, "buffered tree")
	})

	for _, windows := range []bool{true, false} {
		t.Run(fmt.Sprintf("loader-windows=%v", windows), func(t *testing.T) {
			cfg := node.Config{PageSize: 4096, GroupTarget: 16, InlineT: 64}
			m := newMemPager()
			m.noWindows = !windows
			var ctr UnitCounters
			tr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchPlain{}, 0, m, &ctr)
			base := baseline{m.next, 0}
			i := 0
			err := tr.Load(func() ([]byte, []byte, bool, error) {
				if i >= 5000 {
					return nil, nil, false, nil
				}
				i++
				return fmt.Appendf(nil, "L%08d", i), bytes.Repeat([]byte{0x11}, 64), true, nil
			})
			if err != nil {
				t.Fatal(err)
			}
			m.commitAll()
			check(t, m, &ctr, base, "bulk load")
			kinds(t, &ctr, "bulk load", false, false, false, false, true)
		})
	}
}

// TestUnitKindColumnsComplete pins the collapse's cardinality
// identity: every recording column below kindCount surfaces through
// Snapshot and folds 1-to-1 through AddKinds and Reset — a kind added
// without a Snapshot/AddKinds column, or a stale kindCount, breaks the
// sum or column equality.
func TestUnitKindColumnsComplete(t *testing.T) {
	var ctr UnitCounters
	var want uint64
	for i := 0; i < int(kindCount); i++ {
		v := uint64(1) << (4 * i) // distinct, non-overlapping digits
		ctr.cols[i].Add(v)
		want += v
	}
	snap := ctr.Snapshot()
	if got := snap.Total(); got != want {
		t.Fatalf("Snapshot().Total() = %#x, want %#x — a kind column is missing from Snapshot or kindCount is stale", got, want)
	}

	var folded UnitCounters
	folded.AddKinds(UnitKinds{})
	if got := folded.Snapshot(); got != (UnitKinds{}) {
		t.Fatalf("AddKinds(zero) = %+v, want zero", got)
	}
	folded.AddKinds(snap)
	if got := folded.Snapshot(); got != snap {
		t.Fatalf("AddKinds(snap) = %+v, want %+v", got, snap)
	}
	folded.AddKinds(snap)
	if got := folded.Snapshot().Total(); got != 2*want {
		t.Fatalf("second AddKinds(snap).Total() = %#x, want %#x", got, 2*want)
	}
	folded.Reset()
	if got := folded.Snapshot(); got != (UnitKinds{}) {
		t.Fatalf("Reset() left %+v, want zero", got)
	}

	var rebound Tree
	rebound.SetUnits(&folded)
	rebound.countUnits(3, kindLeaf)
	if got := folded.Snapshot().Leaf; got != 3 {
		t.Fatalf("SetUnits + countUnits Leaf = %d, want 3", got)
	}
}
