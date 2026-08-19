package tree

import (
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/greatliontech/pando/internal/node"
)

// TestPageAttributionExact pins the write-attribution counter against
// the pager's own allocation frontier: in this tier EVERY page the
// pager hands out flows through a tree operation, so after each phase
// the counter's delta must EQUAL the frontier's delta — no floors, no
// drift budget. Phases cover all counting sites: cross-commit shadows
// and fresh leaf/branch/root allocations, buffered branches with
// sidecars (fresh and shadowed), extent runs including a
// non-page-multiple length (the ceiling arithmetic), and the bulk
// loader over both the window path and the slab fallback.
func TestPageAttributionExact(t *testing.T) {
	type baseline struct {
		next node.PageID
		ctr  uint64
	}
	check := func(t *testing.T, m *memPager, ctr *atomic.Uint64, base baseline, phase string) baseline {
		t.Helper()
		handed := uint64(m.next - base.next)
		counted := ctr.Load() - base.ctr
		if counted != handed {
			t.Fatalf("%s: counter delta=%d, pager handed out %d pages — a counting site is missing or over-counting", phase, counted, handed)
		}
		return baseline{m.next, ctr.Load()}
	}

	t.Run("plain-shadows-and-extents", func(t *testing.T) {
		cfg := node.Config{PageSize: 4096, GroupTarget: 16, InlineT: 64}
		m := newMemPager(cfg.PageSize)
		var ctr atomic.Uint64
		tr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchPlain{}, 0, m, &ctr)
		base := baseline{m.next, 0}
		val := bytesOf(300, 0xAB)
		// Three commits over the same keys: after the first, every
		// touched page is committed state and must be shadowed.
		for commit := range 3 {
			val[0] = byte(commit)
			for i := range 400 {
				if err := tr.Put(fmt.Appendf(nil, "k%06d", i), val); err != nil {
					t.Fatal(err)
				}
			}
			m.commitAll()
		}
		base = check(t, m, &ctr, base, "plain overwrites")
		// Extents: an exact page multiple and a non-multiple (the
		// ceiling term), plus the head pages.
		for i, sz := range []int{64 << 10, 10_000} {
			if err := tr.Put([]byte{byte(i), 'x'}, bytesOf(sz, 0xCD)); err != nil {
				t.Fatal(err)
			}
		}
		m.commitAll()
		check(t, m, &ctr, base, "extent runs")
	})

	t.Run("buffered-sidecars", func(t *testing.T) {
		cfg := node.Config{PageSize: 4096, GroupTarget: 16, InlineT: 64, BufferFence: true, Sidecar: true}
		m := newMemPager(cfg.PageSize)
		var ctr atomic.Uint64
		tr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchBuffered{}, 0, m, &ctr)
		base := baseline{m.next, 0}
		val := bytesOf(48, 0xEE)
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
	})

	for _, windows := range []bool{true, false} {
		t.Run(fmt.Sprintf("loader-windows=%v", windows), func(t *testing.T) {
			cfg := node.Config{PageSize: 4096, GroupTarget: 16, InlineT: 64}
			m := newMemPager(cfg.PageSize)
			m.noWindows = !windows
			var ctr atomic.Uint64
			tr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchPlain{}, 0, m, &ctr)
			base := baseline{m.next, 0}
			i := 0
			err := tr.Load(func() ([]byte, []byte, bool, error) {
				if i >= 5000 {
					return nil, nil, false, nil
				}
				i++
				return fmt.Appendf(nil, "L%08d", i), bytesOf(64, 0x11), true, nil
			})
			if err != nil {
				t.Fatal(err)
			}
			m.commitAll()
			check(t, m, &ctr, base, "bulk load")
		})
	}
}
