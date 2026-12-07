package pando

import (
	"context"
	"path/filepath"
	"testing"
)

// TestStatsTreeUnits pins the per-tree write-attribution surface:
// pages count under the tree that produced them, the registry's
// pages count separately, reads attribute nothing, and the counts
// conserve against the engine's total physical bytes — every
// attributed page is written at least once, so with no aborts or
// savepoint rollbacks pageSize*(sum(TreeUnits)+RegistryUnits) never
// exceeds WrittenBytes.
func TestStatsTreeUnits(t *testing.T) {
	db, err := openOrCreate(filepath.Join(t.TempDir(), "db"), Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	if err := db.Update(context.Background(), func(tx *Tx) error {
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
		if err := db.Update(context.Background(), func(tx *Tx) error {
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
	if err := db.Update(context.Background(), func(tx *Tx) error {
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
	if st.TreeUnits["big"] == 0 || st.TreeUnits["small"] == 0 {
		t.Fatalf("expected both trees attributed, got %v", st.TreeUnits)
	}
	// The surface identity: every tree's total IS its decomposition's
	// Total() — both must come from one snapshot, and any later edit
	// re-splitting the read (or dropping the registry's columns)
	// breaks this here.
	for n, total := range st.TreeUnits {
		if got := st.TreeUnitKinds[n].Total(); got != total {
			t.Fatalf("tree %s: TreeUnits=%d but TreeUnitKinds.Total()=%d", n, total, got)
		}
	}
	if st.RegistryUnitKinds.Total() == 0 || st.RegistryUnits != st.RegistryUnitKinds.Total() {
		t.Fatalf("registry decomposition: RegistryUnits=%d, RegistryUnitKinds=%+v", st.RegistryUnits, st.RegistryUnitKinds)
	}
	if st.TreeUnits["big"] <= st.TreeUnits["small"] {
		t.Fatalf("2000 puts attributed %d pages, 1 put %d — attribution not tracking work", st.TreeUnits["big"], st.TreeUnits["small"])
	}
	if st.RegistryUnits == 0 {
		t.Fatal("registry writes (tree creation) attributed nothing")
	}
	// The ext tree wrote 8 x 64KB through extent runs: its count must
	// reflect the runs (>= 8 * 16 pages), not just the node pages.
	if st.TreeUnits["ext"] < 128 {
		t.Fatalf("extent writes under-attributed: ext=%d pages for 512KB of extents", st.TreeUnits["ext"])
	}
	if st.TreeUnits["buf"] < 1000 {
		t.Fatalf("buffered tree attributed %d pages for 20000 scattered puts — the buffered allocation paths are under-counted", st.TreeUnits["buf"])
	}
	if st.TreeUnits["loaded"] == 0 {
		t.Fatal("bulk-loaded tree attributed nothing")
	}
	// Column semantics at the public surface: the extent tree's
	// volume must land in Overflow and the loaded tree's in Bulk — a
	// column swap in the Stats copy preserves the sums and only these
	// per-kind expectations catch it.
	if k := st.TreeUnitKinds["ext"]; k.Overflow < 128 {
		t.Fatalf("ext tree kinds %+v: 512KB of extent runs not in the Overflow column", k)
	}
	if k := st.TreeUnitKinds["loaded"]; k.Bulk == 0 || k.Leaf != 0 {
		t.Fatalf("loaded tree kinds %+v: bulk runs not in the Bulk column", k)
	}
	if k := st.TreeUnitKinds["buf"]; k.Sidecar == 0 {
		t.Fatalf("buf tree kinds %+v: scattered buffered puts produced no Sidecar pages", k)
	}
	// Shadowing dominates the overwrite workload: 25 batches
	// re-writing the same 80 keys shadow the touched pages every
	// batch, while fresh allocations stop after the first. With the
	// shadow site dropped the count collapses to those first-batch
	// allocations (~a dozen); healthy it is hundreds.
	if st.TreeUnits["big"] < 100 {
		t.Fatalf("big=%d pages across 25 overwrite batches — shadow copies not attributed", st.TreeUnits["big"])
	}
	var sum uint64
	for _, p := range st.TreeUnits {
		sum += p
	}
	attributed := (sum + st.RegistryUnits) * 4096
	if attributed > st.WrittenBytes {
		t.Fatalf("attributed bytes %d exceed physical WrittenBytes %d — attribution counts pages the engine never wrote", attributed, st.WrittenBytes)
	}
	// Tightness: with no aborts, attributed pages plus the RPL
	// column account for nearly all physical bytes (the residual is
	// meta slots + checkpoint republication; measured ~0.5% at this
	// shape). This is the integration-tier conservation net — the
	// EXACT per-site enforcement lives one tier down
	// (internal/tree TestUnitAttributionExact, counter == pager
	// frontier, no floors).
	attributed += st.RPLUnits * 4096
	if attributed*100 < st.WrittenBytes*95 {
		t.Fatalf("attributed bytes %d below 95%% of WrittenBytes %d — attribution and the residual identity have drifted", attributed, st.WrittenBytes)
	}

	// Parallel-apply shards attribute through the same wiring: scoped
	// batches over disjoint trees must land their pages under their
	// trees (a future scoped fast-path bypassing Tx.Tree would report
	// zero here, silently, in the workload shape the comparison
	// drives).
	beforeBig, beforeSmall := st.TreeUnits["big"], st.TreeUnits["small"]
	done := make(chan error, 2)
	go func() {
		done <- db.UpdateScoped(context.Background(), []string{"big"}, func(tx *Tx) error {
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
		done <- db.UpdateScoped(context.Background(), []string{"small"}, func(tx *Tx) error {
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
	if st.TreeUnits["big"] <= beforeBig || st.TreeUnits["small"] <= beforeSmall {
		t.Fatalf("scoped batches attributed nothing: big %d->%d small %d->%d",
			beforeBig, st.TreeUnits["big"], beforeSmall, st.TreeUnits["small"])
	}

	// Reads attribute nothing.
	beforeRead := st.TreeUnits["big"]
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
	if got := db.Stats().TreeUnits["big"]; got != beforeRead {
		t.Fatalf("a read view moved the attribution counter: %d -> %d", beforeRead, got)
	}
}

// TestStatsReadOnlyOpenAttributesNothing pins the attribution's
// reader side: a tree opened only through a read-only view has no
// entry in TreeUnits at all — the counter set exists for a tree once
// a writer opens it, never for a read (an entry with zero units would
// be an observable claim that the tree produced pages this open).
func TestStatsReadOnlyOpenAttributesNothing(t *testing.T) {
	path := filepath.Join(t.TempDir(), "db")
	db, err := openOrCreate(path, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.CreateTree("t", TreeConfig{})
		if err != nil {
			return err
		}
		return tr.Put([]byte("k"), []byte("v"))
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = openOrCreate(path, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.View(func(tx *Tx) error {
		tr, err := tx.Tree("t")
		if err != nil {
			return err
		}
		_, _, err = tr.Get([]byte("k"))
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if units, ok := db.Stats().TreeUnits["t"]; ok {
		t.Fatalf("a read-only open attributed %d units under %q: want no entry", units, "t")
	}
}
