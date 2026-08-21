package pando

import (
	"path/filepath"
	"testing"
)

// TestStatsTreePages pins the per-tree write-attribution surface:
// pages count under the tree that produced them, the registry's
// pages count separately, reads attribute nothing, and the counts
// conserve against the engine's total physical bytes — every
// attributed page is written at least once, so with no aborts or
// savepoint rollbacks pageSize*(sum(TreePages)+RegistryPages) never
// exceeds WrittenBytes.
func TestStatsTreePages(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "db"), Options{PageSize: 4096})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	if err := db.Update(func(tx *Tx) error {
		for _, name := range []string{"big", "small", "ext"} {
			if _, err := tx.CreateTree(name, TreeConfig{}); err != nil {
				return err
			}
		}
		// A buffered tree with sidecars exercises the buffered
		// allocation sites (fresh sidecars and sidecar shadows); the
		// ext tree's large values exercise the extent run site.
		_, err := tx.CreateTree("buf", TreeConfig{Branch: BranchBuffered, BufferFence: true, SidecarDepth: 1})
		return err
	}); err != nil {
		t.Fatal(err)
	}

	// The same 80 keys re-written across 25 batches: after the first
	// batch every touched page is committed state, so each batch's
	// writes are nearly all SHADOW copies — the dominant counting
	// site under real workloads, and the one a single-batch test
	// exercises almost never (in-batch pages stay writable in
	// place). The per-batch stamp forces real rewrites.
	val := make([]byte, 512)
	for b := range 25 {
		if err := db.Update(func(tx *Tx) error {
			big, err := tx.Tree("big")
			if err != nil {
				return err
			}
			val[0] = byte(b)
			for i := range 80 {
				if err := big.Put([]byte{byte(i >> 8), byte(i), 'b'}, val); err != nil {
					return err
				}
			}
			buf, err := tx.Tree("buf")
			if err != nil {
				return err
			}
			// Scattered appends over a wide buffered tree: the
			// buffered allocation sites (fresh sidecars, sidecar
			// shadows) run under real pressure. Their per-site drift
			// is bounded small at any tested shape (the counter is a
			// documented upper-bound approximation); the floor below
			// catches gross buffered-path drops.
			for i := range 800 {
				h := uint32(b*800+i) * 2654435761
				if err := buf.Put([]byte{byte(h >> 24), byte(h >> 16), byte(h >> 8), byte(b)}, val[:32]); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Update(func(tx *Tx) error {
		small, err := tx.Tree("small")
		if err != nil {
			return err
		}
		if err := small.Put([]byte("one"), val); err != nil {
			return err
		}
		ext, err := tx.Tree("ext")
		if err != nil {
			return err
		}
		wide := make([]byte, 64<<10)
		for i := range 8 {
			if err := ext.Put([]byte{byte(i)}, wide); err != nil {
				return err
			}
		}
		// The bulk loader's run allocation is its own counting site.
		ld, err := tx.CreateTree("loaded", TreeConfig{})
		if err != nil {
			return err
		}
		i := 0
		return ld.Load(func() ([]byte, []byte, bool, error) {
			if i >= 4000 {
				return nil, nil, false, nil
			}
			i++
			return []byte{byte(i >> 8), byte(i), 'l'}, val[:64], true, nil
		})
	}); err != nil {
		t.Fatal(err)
	}

	st := db.Stats()
	if st.TreePages["big"] == 0 || st.TreePages["small"] == 0 {
		t.Fatalf("expected both trees attributed, got %v", st.TreePages)
	}
	// The surface identity: every tree's total IS its decomposition's
	// Total() — both must come from one snapshot, and any later edit
	// re-splitting the read (or dropping the registry's columns)
	// breaks this here.
	for n, total := range st.TreePages {
		if got := st.TreePageKinds[n].Total(); got != total {
			t.Fatalf("tree %s: TreePages=%d but TreePageKinds.Total()=%d", n, total, got)
		}
	}
	if st.RegistryPageKinds.Total() == 0 || st.RegistryPages != st.RegistryPageKinds.Total() {
		t.Fatalf("registry decomposition: RegistryPages=%d, RegistryPageKinds=%+v", st.RegistryPages, st.RegistryPageKinds)
	}
	if st.TreePages["big"] <= st.TreePages["small"] {
		t.Fatalf("2000 puts attributed %d pages, 1 put %d — attribution not tracking work", st.TreePages["big"], st.TreePages["small"])
	}
	if st.RegistryPages == 0 {
		t.Fatal("registry writes (tree creation) attributed nothing")
	}
	// The ext tree wrote 8 x 64KB through extent runs: its count must
	// reflect the runs (>= 8 * 16 pages), not just the node pages.
	if st.TreePages["ext"] < 128 {
		t.Fatalf("extent writes under-attributed: ext=%d pages for 512KB of extents", st.TreePages["ext"])
	}
	if st.TreePages["buf"] < 1000 {
		t.Fatalf("buffered tree attributed %d pages for 20000 scattered puts — the buffered allocation paths are under-counted", st.TreePages["buf"])
	}
	if st.TreePages["loaded"] == 0 {
		t.Fatal("bulk-loaded tree attributed nothing")
	}
	// Column semantics at the public surface: the extent tree's
	// volume must land in Overflow and the loaded tree's in Bulk — a
	// column swap in the Stats copy preserves the sums and only these
	// per-kind expectations catch it.
	if k := st.TreePageKinds["ext"]; k.Overflow < 128 {
		t.Fatalf("ext tree kinds %+v: 512KB of extent runs not in the Overflow column", k)
	}
	if k := st.TreePageKinds["loaded"]; k.Bulk == 0 || k.Leaf != 0 {
		t.Fatalf("loaded tree kinds %+v: bulk runs not in the Bulk column", k)
	}
	if k := st.TreePageKinds["buf"]; k.Sidecar == 0 {
		t.Fatalf("buf tree kinds %+v: scattered buffered puts produced no Sidecar pages", k)
	}
	// Shadowing dominates the overwrite workload: 25 batches
	// re-writing the same 80 keys shadow the touched pages every
	// batch, while fresh allocations stop after the first. With the
	// shadow site dropped the count collapses to those first-batch
	// allocations (~a dozen); healthy it is hundreds.
	if st.TreePages["big"] < 100 {
		t.Fatalf("big=%d pages across 25 overwrite batches — shadow copies not attributed", st.TreePages["big"])
	}
	var sum uint64
	for _, p := range st.TreePages {
		sum += p
	}
	attributed := (sum + st.RegistryPages) * 4096
	if attributed > st.WrittenBytes {
		t.Fatalf("attributed bytes %d exceed physical WrittenBytes %d — attribution counts pages the engine never wrote", attributed, st.WrittenBytes)
	}
	// Tightness: with no aborts, attributed pages plus the RPL
	// column account for nearly all physical bytes (the residual is
	// meta slots + checkpoint republication; measured ~0.5% at this
	// shape). This is the integration-tier conservation net — the
	// EXACT per-site enforcement lives one tier down
	// (internal/tree TestPageAttributionExact, counter == pager
	// frontier, no floors).
	attributed += st.RPLPages * 4096
	if attributed*100 < st.WrittenBytes*95 {
		t.Fatalf("attributed bytes %d below 95%% of WrittenBytes %d — attribution and the residual identity have drifted", attributed, st.WrittenBytes)
	}

	// Parallel-apply shards attribute through the same wiring: scoped
	// batches over disjoint trees must land their pages under their
	// trees (a future scoped fast-path bypassing Tx.Tree would report
	// zero here, silently, in the workload shape the comparison
	// drives).
	beforeBig, beforeSmall := st.TreePages["big"], st.TreePages["small"]
	done := make(chan error, 2)
	go func() {
		done <- db.UpdateScoped([]string{"big"}, func(tx *Tx) error {
			tr, err := tx.Tree("big")
			if err != nil {
				return err
			}
			for i := range 200 {
				if err := tr.Put([]byte{0xF0, byte(i), 'p'}, val); err != nil {
					return err
				}
			}
			return nil
		})
	}()
	go func() {
		done <- db.UpdateScoped([]string{"small"}, func(tx *Tx) error {
			tr, err := tx.Tree("small")
			if err != nil {
				return err
			}
			for i := range 200 {
				if err := tr.Put([]byte{0xF0, byte(i), 'q'}, val); err != nil {
					return err
				}
			}
			return nil
		})
	}()
	for range 2 {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	st = db.Stats()
	if st.TreePages["big"] <= beforeBig || st.TreePages["small"] <= beforeSmall {
		t.Fatalf("scoped batches attributed nothing: big %d->%d small %d->%d",
			beforeBig, st.TreePages["big"], beforeSmall, st.TreePages["small"])
	}

	// Reads attribute nothing.
	beforeRead := st.TreePages["big"]
	if err := db.View(func(tx *Tx) error {
		tr, err := tx.Tree("big")
		if err != nil {
			return err
		}
		c := tr.Cursor()
		for ok := c.First(); ok; ok = c.Next() {
			if _, err := c.Value(); err != nil {
				return err
			}
		}
		return c.Err()
	}); err != nil {
		t.Fatal(err)
	}
	if got := db.Stats().TreePages["big"]; got != beforeRead {
		t.Fatalf("a read view moved the attribution counter: %d -> %d", beforeRead, got)
	}
}
