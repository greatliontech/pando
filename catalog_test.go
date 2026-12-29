package pando

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"path/filepath"
	"runtime"
	"slices"
	"sync"
	"testing"

	"github.com/greatliontech/pando/internal/node"
	"github.com/greatliontech/pando/internal/tree"
	"pgregory.net/rapid"
)

type catalogTB interface {
	Helper()
	Fatal(args ...any)
	Fatalf(format string, args ...any)
}

func assertCatalogInvariants(t catalogTB, db *DB) {
	t.Helper()
	cat := db.cat.Load()
	if cat == nil {
		return
	}
	if cat.m.Len() > 0 {
		if cat.has0 || cat.name0 != "" || len(cat.entries) != 0 {
			t.Fatalf("tier-2 catalog violated exclusivity: m.Len=%d has0=%v name0=%q entries=%d",
				cat.m.Len(), cat.has0, cat.name0, len(cat.entries))
		}
	} else if cat.has0 {
		if len(cat.entries) == 0 && cat.entries != nil {
			t.Fatalf("tier-0 catalog retained non-nil empty entries slice")
		}
		if len(cat.entries) > catMaxSliceEntries {
			t.Fatalf("tier-1 catalog exceeded slice cap: entries=%d", len(cat.entries))
		}
		seen := map[string]struct{}{cat.name0: {}}
		for i, kv := range cat.entries {
			if _, dup := seen[kv.name]; dup {
				t.Fatalf("tier-1 catalog duplicate name %q at index %d", kv.name, i)
			}
			seen[kv.name] = struct{}{}
		}
	} else if cat.name0 != "" || cat.entries != nil {
		t.Fatalf("empty catalog retained state: name0=%q entries=%d (nil=%v)", cat.name0, len(cat.entries), cat.entries == nil)
	}

	if err := db.View(func(tx *Tx) error {
		c := db.cat.Load()
		if c == nil {
			return nil
		}
		if c.seq != tx.seq {
			return fmt.Errorf("catalog seq=%d != view tx.seq=%d", c.seq, tx.seq)
		}
		checkEntry := func(name string, got catEntry) error {
			raw, ok, err := tx.reg().Get([]byte(name))
			if err != nil {
				return fmt.Errorf("reg.Get(%q): %w", name, err)
			}
			if !ok {
				return fmt.Errorf("catalog at seq=%d holds absent tree %q", c.seq, name)
			}
			want, _, err := db.serveRecord(raw)
			if err != nil {
				return fmt.Errorf("serveRecord(%q): %w", name, err)
			}
			if !catEntrySpecEqual(got, want) {
				return fmt.Errorf("catalog mismatch for %q at seq=%d: got=%+v want=%+v", name, c.seq, got.rec, want.rec)
			}
			if got.units != nil {
				db.treeUnitsMu.Lock()
				wantEntry := db.treeUnits[name]
				db.treeUnitsMu.Unlock()
				if got.units != wantEntry.units || wantEntry.liveSeq == 0 {
					return fmt.Errorf("catalog units mismatch for %q at seq=%d: got=%p want=(%p, liveSeq=%d)",
						name, c.seq, got.units, wantEntry.units, wantEntry.liveSeq)
				}
			}
			return nil
		}
		if c.m.Len() > 0 {
			for name, p := range c.m.Range {
				if p == nil {
					return fmt.Errorf("catalog nil *catEntry for %q", name)
				}
				if err := checkEntry(name, *p); err != nil {
					return err
				}
			}
			return nil
		}
		if c.has0 {
			if err := checkEntry(c.name0, c.ent0); err != nil {
				return err
			}
			for _, kv := range c.entries {
				if err := checkEntry(kv.name, kv.ent); err != nil {
					return err
				}
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestCatalogTierTransitionsChurnAndMaintenance(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "cat-tiers.pando")
	db, err := Create(path, Options{Anchored: true}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()

	// Stepwise growth: 0 -> 1 (Tier 0) -> 2..32 (Tier 1) -> 33..72 (Tier 2).
	const total = 72
	names := make([]string, total)
	for i := range names {
		names[i] = fmt.Sprintf("tree-%03d", i)
		val := fmt.Appendf(nil, "v-%03d", i)
		if err := db.Update(context.Background(), func(tx *Tx) error {
			cfg := TreeConfig{
				Leaf:        LeafLayout(i % 2),
				Branch:      BranchSegregated,
				SuffixWidth: (i % 3) * 4,
			}
			tr, err := tx.CreateTree(names[i], cfg)
			if err != nil {
				return err
			}
			return tr.Put([]byte("k000000000000"), val)
		}); err != nil {
			t.Fatalf("create %d: %v", i, err)
		}
		assertCatalogInvariants(t, db)
		cat := db.cat.Load()
		if cat == nil {
			t.Fatalf("step %d: nil catalog", i)
		}
		count := i + 1
		switch {
		case count == 1:
			if !cat.has0 || len(cat.entries) != 0 || cat.m.Len() != 0 {
				t.Fatalf("count=1 wrong tier: has0=%v entries=%d m=%d", cat.has0, len(cat.entries), cat.m.Len())
			}
		case count <= 32:
			if !cat.has0 || len(cat.entries) != count-1 || cat.m.Len() != 0 {
				t.Fatalf("count=%d wrong tier: has0=%v entries=%d m=%d", count, cat.has0, len(cat.entries), cat.m.Len())
			}
		default:
			if cat.has0 || cat.entries != nil || cat.m.Len() != count {
				t.Fatalf("count=%d wrong tier: has0=%v entries=%d m=%d", count, cat.has0, len(cat.entries), cat.m.Len())
			}
		}
	}

	// Same-batch DropTree + CreateTree with altered TreeConfig, plus Drop + Create + Drop.
	if err := db.Update(context.Background(), func(tx *Tx) error {
		if err := tx.DropTree(names[0]); err != nil {
			return err
		}
		tr0, err := tx.CreateTree(names[0], TreeConfig{
			Leaf:        LeafSegregated,
			Branch:      BranchPlain,
			SuffixWidth: 8,
			NodeSize:    Node8KiB,
		})
		if err != nil {
			return err
		}
		if err := tr0.Put([]byte("recreated-00000000"), []byte("new-v0")); err != nil {
			return err
		}
		if err := tx.DropTree(names[1]); err != nil {
			return err
		}
		if _, err := tx.CreateTree(names[1], TreeConfig{}); err != nil {
			return err
		}
		return tx.DropTree(names[1])
	}); err != nil {
		t.Fatal(err)
	}
	assertCatalogInvariants(t, db)
	if err := db.View(func(tx *Tx) error {
		tr0, err := tx.Tree(names[0])
		if err != nil {
			return err
		}
		if got := tr0.Config(); got.SuffixWidth != 8 || got.NodeSize != Node8KiB || got.Branch != BranchPlain {
			return fmt.Errorf("recreated config = %+v", got)
		}
		if _, err := tx.Tree(names[1]); !errors.Is(err, ErrTreeNotFound) {
			return fmt.Errorf("dropped tree[1] err = %v, want ErrTreeNotFound", err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	// Maintenance commits (SweepLeaked, DefragStep, CompactStep) must each commit
	// (advancing Seq) and update/carry forward Tier-2 catalog entries without dropping.
	if err := db.Update(context.Background(), func(tx *Tx) error {
		db.p.MarkLeak()
		tx.reg().Touch()
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Checkpoint(context.Background()); err != nil {
		t.Fatal(err)
	}
	seqBeforeSweep := db.committed.Load().Seq()
	if _, err := db.SweepLeaked(context.Background()); err != nil {
		t.Fatal(err)
	}
	if gotSeq := db.committed.Load().Seq(); gotSeq <= seqBeforeSweep {
		t.Fatalf("SweepLeaked did not commit: seq=%d (before=%d)", gotSeq, seqBeforeSweep)
	}
	assertCatalogInvariants(t, db)
	if cat := db.cat.Load(); cat == nil || cat.seq != db.committed.Load().Seq() || cat.m.Len() != total-1 {
		t.Fatalf("after SweepLeaked: cat=%+v want seq=%d m.Len=%d", cat, db.committed.Load().Seq(), total-1)
	}

	// Build fragmented low windows in names[2] and tail data in names[3] so both
	// DefragStep and CompactStep relocate pages and commit over the Tier-2 catalog.
	bigVal := bytes.Repeat([]byte("M"), 2048)
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr2, err := tx.Tree(names[2])
		if err != nil {
			return err
		}
		for i := 0; i < 80; i++ {
			if err := tr2.Put(fmt.Appendf(nil, "m2/%04d-00000000", i), bigVal); err != nil {
				return err
			}
		}
		tr3, err := tx.Tree(names[3])
		if err != nil {
			return err
		}
		for i := 0; i < 40; i++ {
			if err := tr3.Put(fmt.Appendf(nil, "m3/%04d-00000000", i), bigVal); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr2, err := tx.Tree(names[2])
		if err != nil {
			return err
		}
		for i := 0; i < 80; i++ {
			if i%4 != 0 {
				if _, err := tr2.Delete(fmt.Appendf(nil, "m2/%04d-00000000", i)); err != nil {
					return err
				}
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Checkpoint(context.Background()); err != nil {
		t.Fatal(err)
	}

	seqBeforeDefrag := db.committed.Load().Seq()
	defragMovedOrPacked := false
	for step := 0; step < 32; step++ {
		repD, err := db.DefragStep(context.Background(), 4)
		if err != nil {
			t.Fatal(err)
		}
		assertCatalogInvariants(t, db)
		if repD.Moved > 0 || repD.Packed > 0 {
			defragMovedOrPacked = true
		}
		if repD.CircuitDone && defragMovedOrPacked {
			break
		}
	}
	if !defragMovedOrPacked || db.committed.Load().Seq() <= seqBeforeDefrag {
		t.Fatalf("DefragStep did not relocate/pack and commit: movedOrPacked=%v seq=%d (before=%d)",
			defragMovedOrPacked, db.committed.Load().Seq(), seqBeforeDefrag)
	}

	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr2, err := tx.Tree(names[2])
		if err != nil {
			return err
		}
		return tr2.DeleteRange(nil, nil)
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Checkpoint(context.Background()); err != nil {
		t.Fatal(err)
	}
	seqBeforeCompact := db.committed.Load().Seq()
	repC, err := db.CompactStep(context.Background(), 64)
	if err != nil {
		t.Fatal(err)
	}
	if repC.Moved == 0 || db.committed.Load().Seq() <= seqBeforeCompact {
		t.Fatalf("CompactStep did not relocate and commit: moved=%d seq=%d (before=%d)",
			repC.Moved, db.committed.Load().Seq(), seqBeforeCompact)
	}
	assertCatalogInvariants(t, db)

	// Drain all remaining trees down to 0 and verify empty-state reset back to Tier 0 on next create.
	for i := 0; i < total; i++ {
		if i == 1 {
			continue
		}
		if err := db.Update(context.Background(), func(tx *Tx) error {
			return tx.DropTree(names[i])
		}); err != nil {
			t.Fatalf("drop %s: %v", names[i], err)
		}
		assertCatalogInvariants(t, db)
	}
	if cat := db.cat.Load(); cat == nil || !cat.empty() || cat.seq != db.committed.Load().Seq() {
		t.Fatalf("after dropping all trees: cat=%+v want empty at seq=%d", cat, db.committed.Load().Seq())
	}
	if err := db.Update(context.Background(), func(tx *Tx) error {
		_, err := tx.CreateTree("fresh-tier0", TreeConfig{})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	assertCatalogInvariants(t, db)
	if cat := db.cat.Load(); !cat.has0 || cat.name0 != "fresh-tier0" || cat.m.Len() != 0 {
		t.Fatalf("after empty->1 transition: has0=%v name0=%q m.Len=%d", cat.has0, cat.name0, cat.m.Len())
	}

	// Also exercise Tier-1 slice deletions (name0 and interior/tail entries) and bulk >32 Create promotion.
	memDB, err := Create("", Options{Memory: true, MaxSize: 128 << 20}, func(tx *Tx) error {
		for i := 0; i < 48; i++ {
			if _, err := tx.CreateTree(fmt.Sprintf("b-%02d", i), TreeConfig{}); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = memDB.Close() }()
	assertCatalogInvariants(t, memDB)
	if cat := memDB.cat.Load(); cat == nil || cat.m.Len() != 48 {
		t.Fatalf("bulk Create promotion m.Len=%v, want 48", cat)
	}

	sliceDB, err := Create("", Options{Memory: true, MaxSize: 64 << 20}, func(tx *Tx) error {
		for i := 0; i < 6; i++ {
			if _, err := tx.CreateTree(fmt.Sprintf("s-%d", i), TreeConfig{}); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sliceDB.Close() }()
	for _, dropIdx := range []int{0, 3, 5, 1, 2, 4} {
		if err := sliceDB.Update(context.Background(), func(tx *Tx) error {
			return tx.DropTree(fmt.Sprintf("s-%d", dropIdx))
		}); err != nil {
			t.Fatal(err)
		}
		assertCatalogInvariants(t, sliceDB)
	}
}

func TestCatalogDirtyRegistryRollbackDoesNotPolluteCache(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "dirty-reg.pando")
	db, err := Create(path, Options{}, func(tx *Tx) error {
		for i := 0; i < 40; i++ {
			tr, err := tx.CreateTree(fmt.Sprintf("t-%02d", i), TreeConfig{})
			if err != nil {
				return err
			}
			if err := tr.Put([]byte("k"), []byte("v0")); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen and verify Open pre-seeded db.cat, then clear db.cat to nil so
	// tx.resolve over a dirty uncommitted registry is exercised from cold state.
	db, err = Open(path, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	if cat := db.cat.Load(); cat == nil || cat.m.Len() != 40 {
		t.Fatalf("expected Tier-2 pre-seeded catalog right after Open, got %+v", cat)
	}
	db.cat.Store(nil)

	boom := errors.New("abort closure")
	err = db.Update(context.Background(), func(tx *Tx) error {
		// Dirty tx.reg() first via CreateTree, then resolve cold existing tree "t-05", then abort.
		if _, err := tx.CreateTree("uncommitted-tree", TreeConfig{SuffixWidth: 4}); err != nil {
			return err
		}
		tr, err := tx.Tree("t-05")
		if err != nil {
			return err
		}
		if _, _, err := tr.Get([]byte("k")); err != nil {
			return err
		}
		return boom
	})
	if !errors.Is(err, boom) {
		t.Fatalf("Update err = %v, want boom", err)
	}
	if db.cat.Load() != nil {
		t.Fatalf("resolve over dirty uncommitted registry polluted db.cat: %+v", db.cat.Load())
	}
	assertCatalogInvariants(t, db)
}

func TestCatalogUpdateScopedParallelFoldAndOutOfScopeReads(t *testing.T) {
	const nTrees = 64
	db, err := Create("", Options{Memory: true, MaxSize: 256 << 20}, func(tx *Tx) error {
		for i := 0; i < nTrees; i++ {
			tr, err := tx.CreateTree(fmt.Sprintf("t-%02d", i), TreeConfig{})
			if err != nil {
				return err
			}
			// Leave t-05 empty (Root == 0) so Drop+Recreate with identical TreeConfig
			// produces an equal catEntry and tests net-drop vs catEntryEqual interaction.
			if i != 5 {
				if err := tr.Put([]byte("init"), fmt.Appendf(nil, "v0-%02d", i)); err != nil {
					return err
				}
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()

	// Hold the committer on a gate update so the 4 disjoint scoped updates queue into one parallel batch.
	holdEntered := make(chan struct{})
	holdRelease := make(chan struct{})
	var holdWg sync.WaitGroup
	holdWg.Add(1)
	go func() {
		defer holdWg.Done()
		if err := db.Update(context.Background(), func(tx *Tx) error {
			close(holdEntered)
			<-holdRelease
			tr, err := tx.Tree("t-63")
			if err != nil {
				return err
			}
			return tr.Put([]byte("gate"), []byte("1"))
		}); err != nil {
			t.Errorf("gate update: %v", err)
		}
	}()
	<-holdEntered

	errBoom := errors.New("rollback-closure")
	var wg sync.WaitGroup
	errs := make([]error, 5)
	waitBacklog := func(want uint64) {
		for db.WritePressure().Backlog < want {
			runtime.Gosched()
		}
	}

	// Group 0: reads out-of-scope t-01 (mutated by Group 1) and t-02 (dropped by Group 2),
	// mutates t-00, creates empty and non-empty trees, and exercises Create->Drop->Create.
	wg.Add(1)
	go func() {
		defer wg.Done()
		errs[0] = db.UpdateScoped(context.Background(), []string{"t-00", "sc-empty", "sc-data", "sc-transient"}, func(tx *Tx) error {
			for _, roName := range []string{"t-01", "t-02"} {
				ro, err := tx.Tree(roName)
				if err != nil {
					return err
				}
				if _, ok, err := ro.Get([]byte("init")); err != nil || !ok {
					return fmt.Errorf("out-of-scope read %s: (%v, %v)", roName, ok, err)
				}
			}
			t0, err := tx.Tree("t-00")
			if err != nil {
				return err
			}
			if err := t0.Put([]byte("k1"), []byte("from-g0")); err != nil {
				return err
			}
			if _, err := tx.CreateTree("sc-empty", TreeConfig{SuffixWidth: 2}); err != nil {
				return err
			}
			td, err := tx.CreateTree("sc-data", TreeConfig{Leaf: LeafSegregated})
			if err != nil {
				return err
			}
			if err := td.Put([]byte("dk"), []byte("dv")); err != nil {
				return err
			}
			if _, err := tx.CreateTree("sc-transient", TreeConfig{SuffixWidth: 2}); err != nil {
				return err
			}
			if err := tx.DropTree("sc-transient"); err != nil {
				return err
			}
			_, err = tx.CreateTree("sc-transient", TreeConfig{SuffixWidth: 6})
			return err
		})
	}()
	waitBacklog(2)

	// Group 1: mutates t-01.
	wg.Add(1)
	go func() {
		defer wg.Done()
		errs[1] = db.UpdateScoped(context.Background(), []string{"t-01"}, func(tx *Tx) error {
			t1, err := tx.Tree("t-01")
			if err != nil {
				return err
			}
			return t1.Put([]byte("init"), []byte("mutated-by-g1"))
		})
	}()
	waitBacklog(3)

	// Group 2: drops t-02.
	wg.Add(1)
	go func() {
		defer wg.Done()
		errs[2] = db.UpdateScoped(context.Background(), []string{"t-02"}, func(tx *Tx) error {
			return tx.DropTree("t-02")
		})
	}()
	waitBacklog(4)

	// Group 3: folds AFTER Groups 0..2; performs out-of-scope clean reads of t-01
	// (mutated by Group 1) and t-02 (dropped by Group 2) first so open0 holds a
	// clean handle from an earlier group's write scope, drops+recreates t-03 with a
	// new config, and drops+recreates empty t-05 with an identical catEntry.
	wg.Add(1)
	go func() {
		defer wg.Done()
		errs[3] = db.UpdateScoped(context.Background(), []string{"t-03", "t-05"}, func(tx *Tx) error {
			for _, roName := range []string{"t-01", "t-02"} {
				ro, err := tx.Tree(roName)
				if err != nil {
					return err
				}
				if _, ok, err := ro.Get([]byte("init")); err != nil || !ok {
					return fmt.Errorf("late-group out-of-scope read %s: (%v, %v)", roName, ok, err)
				}
			}
			if err := tx.DropTree("t-03"); err != nil {
				return err
			}
			t3, err := tx.CreateTree("t-03", TreeConfig{SuffixWidth: 4, Branch: BranchPlain})
			if err != nil {
				return err
			}
			if err := t3.Put([]byte("rk0000"), []byte("recreated-g3")); err != nil {
				return err
			}
			if err := tx.DropTree("t-05"); err != nil {
				return err
			}
			_, err = tx.CreateTree("t-05", TreeConfig{})
			return err
		})
	}()
	waitBacklog(5)

	// Group 4: mutates t-04 then returns errBoom so savepoint rollback runs.
	wg.Add(1)
	go func() {
		defer wg.Done()
		errs[4] = db.UpdateScoped(context.Background(), []string{"t-04"}, func(tx *Tx) error {
			t4, err := tx.Tree("t-04")
			if err != nil {
				return err
			}
			if err := t4.Put([]byte("init"), []byte("should-rollback")); err != nil {
				return err
			}
			return errBoom
		})
	}()
	waitBacklog(6)
	close(holdRelease)
	holdWg.Wait()
	wg.Wait()

	for i := 0; i < 4; i++ {
		if errs[i] != nil {
			t.Fatalf("scoped group %d failed: %v", i, errs[i])
		}
	}
	if !errors.Is(errs[4], errBoom) {
		t.Fatalf("scoped group 4 err = %v, want errBoom", errs[4])
	}
	if st := db.Stats(); st.ParallelBatches == 0 {
		t.Fatalf("expected ParallelBatches >= 1, got 0")
	}

	cat := db.cat.Load()
	if cat == nil || cat.seq != db.committed.Load().Seq() {
		t.Fatalf("parallel UpdateScoped dropped catalog: cat=%+v committed=%d", cat, db.committed.Load().Seq())
	}
	// 64 initial - 1 dropped (t-02) + 3 created (sc-empty, sc-data, sc-transient) = 66.
	if cat.m.Len() != 66 {
		t.Fatalf("catalog m.Len = %d, want 66", cat.m.Len())
	}
	assertCatalogInvariants(t, db)

	if err := db.View(func(tx *Tx) error {
		t1, err := tx.Tree("t-01")
		if err != nil {
			return err
		}
		if v, ok, err := t1.Get([]byte("init")); err != nil || !ok || string(v) != "mutated-by-g1" {
			return fmt.Errorf("t-01 init = (%q, %v, %v), want mutated-by-g1", v, ok, err)
		}
		if _, err := tx.Tree("t-02"); !errors.Is(err, ErrTreeNotFound) {
			return fmt.Errorf("t-02 err = %v, want ErrTreeNotFound", err)
		}
		t3, err := tx.Tree("t-03")
		if err != nil {
			return err
		}
		if t3.Config().SuffixWidth != 4 {
			return fmt.Errorf("t-03 SuffixWidth = %d, want 4", t3.Config().SuffixWidth)
		}
		t4, err := tx.Tree("t-04")
		if err != nil {
			return err
		}
		if v, ok, err := t4.Get([]byte("init")); err != nil || !ok || string(v) != "v0-04" {
			return fmt.Errorf("t-04 init = (%q, %v, %v), want v0-04", v, ok, err)
		}
		trTransient, err := tx.Tree("sc-transient")
		if err != nil {
			return err
		}
		if trTransient.Config().SuffixWidth != 6 {
			return fmt.Errorf("sc-transient SuffixWidth = %d, want 6", trTransient.Config().SuffixWidth)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	// Second parallel batch starting from a truly cold catalog (old == nil, as after Open):
	// gate2 aborts with errGateAbort so db.cat remains nil entering applyParallel.
	// Group 0 mutates t-10 and drops t-11, while later-folding Group 1 reads t-10 (into open0)
	// and t-11 cleanly out-of-scope while mutating t-12.
	errGateAbort := errors.New("gate-abort")
	hold2Entered := make(chan struct{})
	hold2Release := make(chan struct{})
	holdWg.Add(1)
	go func() {
		defer holdWg.Done()
		if err := db.Update(context.Background(), func(tx *Tx) error {
			close(hold2Entered)
			<-hold2Release
			return errGateAbort
		}); !errors.Is(err, errGateAbort) {
			t.Errorf("gate2 update err = %v, want errGateAbort", err)
		}
	}()
	<-hold2Entered

	var wg2 sync.WaitGroup
	var g0Err, g1Err error
	wg2.Add(1)
	go func() {
		defer wg2.Done()
		g0Err = db.UpdateScoped(context.Background(), []string{"t-10", "t-11"}, func(tx *Tx) error {
			tr10, err := tx.Tree("t-10")
			if err != nil {
				return err
			}
			if err := tr10.Put([]byte("init"), []byte("cold-mutated-t10")); err != nil {
				return err
			}
			return tx.DropTree("t-11")
		})
	}()
	waitBacklog(2)
	wg2.Add(1)
	go func() {
		defer wg2.Done()
		g1Err = db.UpdateScoped(context.Background(), []string{"t-12"}, func(tx *Tx) error {
			for _, roName := range []string{"t-10", "t-11"} {
				ro, err := tx.Tree(roName)
				if err != nil {
					return err
				}
				if _, ok, err := ro.Get([]byte("init")); err != nil || !ok {
					return fmt.Errorf("cold out-of-scope %s: (%v, %v)", roName, ok, err)
				}
			}
			tr12, err := tx.Tree("t-12")
			if err != nil {
				return err
			}
			return tr12.Put([]byte("init"), []byte("cold-mutated-t12"))
		})
	}()
	waitBacklog(3)
	db.cat.Store(nil)
	close(hold2Release)
	holdWg.Wait()
	wg2.Wait()
	if g0Err != nil || g1Err != nil {
		t.Fatalf("cold parallel batch errs: %v, %v", g0Err, g1Err)
	}
	assertCatalogInvariants(t, db)
	if err := db.View(func(tx *Tx) error {
		tr10, err := tx.Tree("t-10")
		if err != nil {
			return err
		}
		if v, ok, err := tr10.Get([]byte("init")); err != nil || !ok || string(v) != "cold-mutated-t10" {
			return fmt.Errorf("t-10 after cold parallel batch = (%q, %v, %v), want cold-mutated-t10", v, ok, err)
		}
		if _, err := tx.Tree("t-11"); !errors.Is(err, ErrTreeNotFound) {
			return fmt.Errorf("t-11 err = %v, want ErrTreeNotFound", err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	// Third parallel batch from cold (old == nil) with 34 disjoint groups so
	// advanceCatalog exercises direct empty->Tier-2 promoteWithBatch(upserts).
	hold3Entered := make(chan struct{})
	hold3Release := make(chan struct{})
	holdWg.Add(1)
	go func() {
		defer holdWg.Done()
		if err := db.Update(context.Background(), func(tx *Tx) error {
			close(hold3Entered)
			<-hold3Release
			return errGateAbort
		}); !errors.Is(err, errGateAbort) {
			t.Errorf("gate3 update err = %v, want errGateAbort", err)
		}
	}()
	<-hold3Entered

	const bulkGroups = 34
	var wg3 sync.WaitGroup
	bulkErrs := make([]error, bulkGroups)
	for g := 0; g < bulkGroups; g++ {
		name := fmt.Sprintf("bulk-sc-%02d", g)
		wg3.Add(1)
		go func(g int, name string) {
			defer wg3.Done()
			bulkErrs[g] = db.UpdateScoped(context.Background(), []string{name}, func(tx *Tx) error {
				tr, err := tx.CreateTree(name, TreeConfig{})
				if err != nil {
					return err
				}
				return tr.Put([]byte("bk"), []byte("bv"))
			})
		}(g, name)
	}
	waitBacklog(1 + bulkGroups)
	db.cat.Store(nil)
	close(hold3Release)
	holdWg.Wait()
	wg3.Wait()
	for g, berr := range bulkErrs {
		if berr != nil {
			t.Fatalf("bulk group %d: %v", g, berr)
		}
	}
	if cat := db.cat.Load(); cat == nil || cat.m.Len() != bulkGroups {
		t.Fatalf("cold bulk parallel promote: cat=%+v, want m.Len=%d", cat, bulkGroups)
	}
	assertCatalogInvariants(t, db)
}

func TestCatalogCoBatchedPartialSavepointRollback(t *testing.T) {
	for _, scoped := range []bool{false, true} {
		mode := "serial-update"
		if scoped {
			mode = "scoped-group"
		}
		t.Run(mode, func(t *testing.T) {
			for _, doPanic := range []bool{false, true} {
				failKind := "error"
				if doPanic {
					failKind = "panic"
				}
				t.Run(failKind, func(t *testing.T) {
					db, err := Create("", Options{Memory: true, MaxSize: 128 << 20}, func(tx *Tx) error {
						for i := 0; i < 40; i++ {
							tr, err := tx.CreateTree(fmt.Sprintf("t-%02d", i), TreeConfig{})
							if err != nil {
								return err
							}
							if err := tr.Put([]byte("k"), fmt.Appendf(nil, "v0-%02d", i)); err != nil {
								return err
							}
						}
						return nil
					})
					if err != nil {
						t.Fatal(err)
					}
					defer func() { _ = db.Close() }()

					errGate := errors.New("gate")
					holdEntered := make(chan struct{})
					holdRelease := make(chan struct{})
					var holdWg sync.WaitGroup
					holdWg.Add(1)
					go func() {
						defer holdWg.Done()
						_ = db.Update(context.Background(), func(tx *Tx) error {
							close(holdEntered)
							<-holdRelease
							return errGate
						})
					}()
					<-holdEntered

					waitBacklog := func(want uint64) {
						for db.WritePressure().Backlog < want {
							runtime.Gosched()
						}
					}

					scope := []string{"t-00", "t-01", "t-02", "t-temp"}
					runClosure := func(s []string, fn func(*Tx) error) error {
						if scoped {
							return db.UpdateScoped(context.Background(), s, fn)
						}
						return db.Update(context.Background(), fn)
					}

					var wg sync.WaitGroup
					var err1, err2, errOther error
					var panicked any

					// Closure 1 (succeeds): drops+recreates t-00 with SuffixWidth=4 and drops t-01.
					wg.Add(1)
					go func() {
						defer wg.Done()
						err1 = runClosure(scope, func(tx *Tx) error {
							if err := tx.DropTree("t-00"); err != nil {
								return err
							}
							tr0, err := tx.CreateTree("t-00", TreeConfig{SuffixWidth: 4, Branch: BranchPlain})
							if err != nil {
								return err
							}
							if err := tr0.Put([]byte("k1-0000"), []byte("from-c1")); err != nil {
								return err
							}
							return tx.DropTree("t-01")
						})
					}()
					waitBacklog(2)

					// Closure 2 (co-batched on the same Tx; mutates/drops/creates then fails or panics).
					errAbort := errors.New("c2-abort")
					wg.Add(1)
					go func() {
						defer wg.Done()
						defer func() {
							panicked = recover()
						}()
						err2 = runClosure(scope, func(tx *Tx) error {
							if err := tx.DropTree("t-00"); err != nil {
								return err
							}
							tr0Bad, err := tx.CreateTree("t-00", TreeConfig{SuffixWidth: 8})
							if err != nil {
								return err
							}
							if err := tr0Bad.Put([]byte("bad-00000000"), []byte("bad")); err != nil {
								return err
							}
							if _, err := tx.CreateTree("t-01", TreeConfig{SuffixWidth: 2}); err != nil {
								return err
							}
							if err := tx.DropTree("t-02"); err != nil {
								return err
							}
							if _, err := tx.CreateTree("t-temp", TreeConfig{}); err != nil {
								return err
							}
							if doPanic {
								panic("c2-panic")
							}
							return errAbort
						})
					}()
					waitBacklog(3)

					// In scoped mode, add a disjoint group on t-10 so applyParallel executes.
					if scoped {
						wg.Add(1)
						go func() {
							defer wg.Done()
							errOther = db.UpdateScoped(context.Background(), []string{"t-10"}, func(tx *Tx) error {
								tr10, err := tx.Tree("t-10")
								if err != nil {
									return err
								}
								return tr10.Put([]byte("k"), []byte("from-disjoint"))
							})
						}()
						waitBacklog(4)
					}

					close(holdRelease)
					holdWg.Wait()
					wg.Wait()

					if err1 != nil || errOther != nil {
						t.Fatalf("surviving closures failed: err1=%v errOther=%v", err1, errOther)
					}
					if doPanic {
						if panicked != "c2-panic" {
							t.Fatalf("panicked = %v, want c2-panic", panicked)
						}
					} else if !errors.Is(err2, errAbort) {
						t.Fatalf("err2 = %v, want errAbort", err2)
					}

					assertCatalogInvariants(t, db)
					if cat := db.cat.Load(); cat == nil || cat.m.Len() != 39 {
						t.Fatalf("catalog after partial rollback = %+v, want m.Len=39", cat)
					}
					if err := db.View(func(tx *Tx) error {
						tr0, err := tx.Tree("t-00")
						if err != nil {
							return err
						}
						if tr0.Config().SuffixWidth != 4 {
							return fmt.Errorf("t-00 SuffixWidth = %d, want 4", tr0.Config().SuffixWidth)
						}
						if v, ok, err := tr0.Get([]byte("k1-0000")); err != nil || !ok || string(v) != "from-c1" {
							return fmt.Errorf("t-00 k1-0000 = (%q, %v, %v), want from-c1", v, ok, err)
						}
						for _, absent := range []string{"t-01", "t-temp"} {
							if _, err := tx.Tree(absent); !errors.Is(err, ErrTreeNotFound) {
								return fmt.Errorf("%s err = %v, want ErrTreeNotFound", absent, err)
							}
						}
						tr2, err := tx.Tree("t-02")
						if err != nil {
							return err
						}
						if v, ok, err := tr2.Get([]byte("k")); err != nil || !ok || string(v) != "v0-02" {
							return fmt.Errorf("t-02 k = (%q, %v, %v), want v0-02", v, ok, err)
						}
						return nil
					}); err != nil {
						t.Fatal(err)
					}
				})
			}
		})
	}
}

func TestCatalogConcurrentPublishAndLaggingSnapshotMonotonicity(t *testing.T) {
	const nTrees = 96
	dir := t.TempDir()
	path := filepath.Join(dir, "concurrent-cat.pando")
	db, err := Create(path, Options{Anchored: true}, func(tx *Tx) error {
		for i := 0; i < nTrees; i++ {
			tr, err := tx.CreateTree(fmt.Sprintf("ct-%03d", i), TreeConfig{})
			if err != nil {
				return err
			}
			if err := tr.Put([]byte("k"), fmt.Appendf(nil, "v0-%03d", i)); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen (verifying Open pre-seeded all 96 trees), then clear db.cat to nil
	// so concurrent readers race publishCatEntry from 0 -> 96.
	db, err = Open(path, Options{Anchored: true})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	if seeded := db.cat.Load(); seeded == nil || seeded.m.Len() != nTrees {
		t.Fatalf("Open did not pre-seed Tier-2 catalog: got %+v, want m.Len=%d", seeded, nTrees)
	}
	db.cat.Store(nil)

	const readers = 12
	var warmWg sync.WaitGroup
	start := make(chan struct{})
	for r := 0; r < readers; r++ {
		warmWg.Add(1)
		go func(r int) {
			defer warmWg.Done()
			<-start
			for i := r; i < nTrees; i += readers {
				name := fmt.Sprintf("ct-%03d", i)
				if err := db.View(func(tx *Tx) error {
					tr, err := tx.Tree(name)
					if err != nil {
						return err
					}
					_, ok, err := tr.Get([]byte("k"))
					if err != nil || !ok {
						return fmt.Errorf("warm %s: (%v, %v)", name, ok, err)
					}
					return nil
				}); err != nil {
					t.Errorf("warm %s: %v", name, err)
				}
			}
		}(r)
	}
	close(start)
	warmWg.Wait()

	// Lock-free CAS must preserve every single concurrently warmed entry without lost updates.
	cat := db.cat.Load()
	if cat == nil || cat.m.Len() != nTrees {
		t.Fatalf("concurrent reader warming lost entries: cat=%+v, want m.Len=%d", cat, nTrees)
	}
	assertCatalogInvariants(t, db)

	// Reopen cold again, take a lagging snapshot at seq=1, advance DB to seq > 1,
	// and hammer lagging Snapshot.View alongside live DB.View and DB.Update.
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = Open(path, Options{Anchored: true})
	if err != nil {
		t.Fatal(err)
	}
	sn, err := db.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sn.Close() }()

	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.Tree("ct-000")
		if err != nil {
			return err
		}
		return tr.Put([]byte("k"), []byte("v1-000"))
	}); err != nil {
		t.Fatal(err)
	}

	var raceWg sync.WaitGroup
	stop := make(chan struct{})
	for g := 0; g < 4; g++ {
		raceWg.Add(1)
		go func(g int) {
			defer raceWg.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				idx := (i*7 + g) % nTrees
				name := fmt.Sprintf("ct-%03d", idx)
				if err := sn.View(func(tx *Tx) error {
					tr, err := tx.Tree(name)
					if err != nil {
						return err
					}
					v, ok, err := tr.Get([]byte("k"))
					if err != nil || !ok {
						return fmt.Errorf("sn get %s: (%v, %v)", name, ok, err)
					}
					want := fmt.Sprintf("v0-%03d", idx)
					if string(v) != want {
						return fmt.Errorf("sn %s got %q, want %q", name, v, want)
					}
					return nil
				}); err != nil {
					t.Errorf("lagging sn.View: %v", err)
					return
				}
			}
		}(g)
	}
	for g := 0; g < 4; g++ {
		raceWg.Add(1)
		go func(g int) {
			defer raceWg.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				idx := (i*13 + g) % nTrees
				name := fmt.Sprintf("ct-%03d", idx)
				if err := db.View(func(tx *Tx) error {
					tr, err := tx.Tree(name)
					if err != nil {
						return err
					}
					_, ok, err := tr.Get([]byte("k"))
					if err != nil || !ok {
						return fmt.Errorf("live get %s: (%v, %v)", name, ok, err)
					}
					return nil
				}); err != nil {
					t.Errorf("live db.View: %v", err)
					return
				}
			}
		}(g)
	}

	prevSeq := uint64(0)
	for step := 0; step < 60; step++ {
		idx := (step * 11) % nTrees
		name := fmt.Sprintf("ct-%03d", idx)
		if err := db.Update(context.Background(), func(tx *Tx) error {
			tr, err := tx.Tree(name)
			if err != nil {
				return err
			}
			return tr.Put([]byte("k"), fmt.Appendf(nil, "v-step-%d", step))
		}); err != nil {
			t.Fatal(err)
		}
		if c := db.cat.Load(); c != nil {
			if c.seq < prevSeq || c.seq <= sn.Seq() {
				t.Fatalf("catalog seq regressed: got %d (prev=%d, sn=%d)", c.seq, prevSeq, sn.Seq())
			}
			prevSeq = c.seq
		}
	}
	close(stop)
	raceWg.Wait()
	assertCatalogInvariants(t, db)
}

func TestPropCatalogStatefulDifferential(t *testing.T) {
	rapid.Check(t, func(rt *rapid.T) {
		db, err := Create("", Options{Memory: true, MaxSize: 128 << 20}, nil)
		if err != nil {
			rt.Fatal(err)
		}
		defer func() { _ = db.Close() }()

		type treeModel struct {
			cfg TreeConfig
			kv  map[string][]byte
		}
		model := map[string]*treeModel{}
		pool := make([]string, 48)
		for i := range pool {
			pool[i] = fmt.Sprintf("pt-%02d", i)
		}

		cloneModel := func() map[string]*treeModel {
			cp := make(map[string]*treeModel, len(model))
			for k, tm := range model {
				cp[k] = &treeModel{cfg: tm.cfg, kv: maps.Clone(tm.kv)}
			}
			return cp
		}

		steps := rapid.IntRange(25, 65).Draw(rt, "steps")
		for step := 0; step < steps; step++ {
			op := rapid.IntRange(0, 6).Draw(rt, "op")
			switch op {
			case 0: // Create batch (1..12 trees, rapidly crossing 1 and 32 boundaries)
				n := rapid.IntRange(1, 12).Draw(rt, "nCreate")
				startIdx := rapid.IntRange(0, len(pool)-1).Draw(rt, "startIdx")
				if err := db.Update(context.Background(), func(tx *Tx) error {
					for j := 0; j < n; j++ {
						name := pool[(startIdx+j)%len(pool)]
						if _, exists := model[name]; exists {
							continue
						}
						cfg := TreeConfig{
							Leaf:        LeafLayout((step + j) % 2),
							Branch:      BranchSegregated,
							SuffixWidth: ((step + j) % 2) * 4,
						}
						tr, err := tx.CreateTree(name, cfg)
						if err != nil {
							return err
						}
						tm := &treeModel{cfg: cfg, kv: map[string][]byte{}}
						if (step+j)%2 == 0 {
							k := fmt.Sprintf("k%02d-0000", j)
							v := fmt.Appendf(nil, "v-%d-%d", step, j)
							if err := tr.Put([]byte(k), v); err != nil {
								return err
							}
							tm.kv[k] = v
						}
						model[name] = tm
					}
					return nil
				}); err != nil {
					rt.Fatal(err)
				}

			case 1: // Mutate 1..6 existing trees in one Update
				if len(model) == 0 {
					continue
				}
				live := slices.Sorted(maps.Keys(model))
				n := min(len(live), rapid.IntRange(1, 6).Draw(rt, "nMut"))
				base := rapid.IntRange(0, len(live)-1).Draw(rt, "mutBase")
				if err := db.Update(context.Background(), func(tx *Tx) error {
					for j := 0; j < n; j++ {
						name := live[(base+j)%len(live)]
						tr, err := tx.Tree(name)
						if err != nil {
							return err
						}
						k := fmt.Sprintf("k%02d-0000", (step+j)%8)
						v := fmt.Appendf(nil, "val-%d-%d", step, j)
						if err := tr.Put([]byte(k), v); err != nil {
							return err
						}
						model[name].kv[k] = v
					}
					return nil
				}); err != nil {
					rt.Fatal(err)
				}

			case 2: // Drop 1..4 trees (optionally recreating one in the same batch)
				if len(model) == 0 {
					continue
				}
				live := slices.Sorted(maps.Keys(model))
				n := min(len(live), rapid.IntRange(1, 4).Draw(rt, "nDrop"))
				recreateFirst := rapid.Bool().Draw(rt, "recreateFirst")
				if err := db.Update(context.Background(), func(tx *Tx) error {
					for j := 0; j < n; j++ {
						name := live[j]
						if err := tx.DropTree(name); err != nil {
							return err
						}
						delete(model, name)
						if j == 0 && recreateFirst {
							cfg := TreeConfig{Leaf: LeafInterleaved, Branch: BranchPlain, SuffixWidth: 4}
							tr, err := tx.CreateTree(name, cfg)
							if err != nil {
								return err
							}
							v := fmt.Appendf(nil, "re-%d", step)
							if err := tr.Put([]byte("rk-0000"), v); err != nil {
								return err
							}
							model[name] = &treeModel{cfg: cfg, kv: map[string][]byte{"rk-0000": v}}
						}
					}
					return nil
				}); err != nil {
					rt.Fatal(err)
				}

			case 3: // Disjoint UpdateScoped across 2 existing trees with cross-reads
				if len(model) < 2 {
					continue
				}
				live := slices.Sorted(maps.Keys(model))
				a, bName := live[0], live[len(live)-1]
				va := fmt.Appendf(nil, "sa-%d", step)
				vb := fmt.Appendf(nil, "sb-%d", step)
				var wg sync.WaitGroup
				var errA, errB error
				wg.Add(2)
				go func() {
					defer wg.Done()
					errA = db.UpdateScoped(context.Background(), []string{a}, func(tx *Tx) error {
						if _, err := tx.Tree(bName); err != nil {
							return err
						}
						tr, err := tx.Tree(a)
						if err != nil {
							return err
						}
						return tr.Put([]byte("sk-0000"), va)
					})
				}()
				go func() {
					defer wg.Done()
					errB = db.UpdateScoped(context.Background(), []string{bName}, func(tx *Tx) error {
						if _, err := tx.Tree(a); err != nil {
							return err
						}
						tr, err := tx.Tree(bName)
						if err != nil {
							return err
						}
						return tr.Put([]byte("sk-0000"), vb)
					})
				}()
				wg.Wait()
				if errA != nil || errB != nil {
					rt.Fatalf("scoped errs: %v, %v", errA, errB)
				}
				model[a].kv["sk-0000"] = va
				model[bName].kv["sk-0000"] = vb

			case 4: // Rolled-back Update (leaves model and catalog untainted)
				saved := cloneModel()
				sentinel := errors.New("prop-abort")
				err := db.Update(context.Background(), func(tx *Tx) error {
					if _, err := tx.CreateTree("temp-abort", TreeConfig{}); err != nil && !errors.Is(err, ErrTreeExists) {
						return err
					}
					for name := range saved {
						tr, err := tx.Tree(name)
						if err != nil {
							return err
						}
						_ = tr.Put([]byte("abort-0000"), []byte("bad"))
						break
					}
					return sentinel
				})
				if !errors.Is(err, sentinel) {
					rt.Fatalf("abort err = %v", err)
				}
				model = saved

			case 5: // SweepLeaked / DefragStep / CompactStep
				if _, err := db.SweepLeaked(context.Background()); err != nil {
					rt.Fatal(err)
				}
				if _, err := db.DefragStep(context.Background(), 4); err != nil {
					rt.Fatal(err)
				}
				if _, err := db.CompactStep(context.Background(), 16); err != nil {
					rt.Fatal(err)
				}

			case 6: // Read all live trees via DB.View to warm any misses
				if err := db.View(func(tx *Tx) error {
					for name, tm := range model {
						tr, err := tx.Tree(name)
						if err != nil {
							return err
						}
						for k, wantV := range tm.kv {
							gotV, ok, err := tr.Get([]byte(k))
							if err != nil || !ok || !bytes.Equal(gotV, wantV) {
								return fmt.Errorf("%s[%q] = (%q, %v, %v), want %q", name, k, gotV, ok, err, wantV)
							}
						}
					}
					return nil
				}); err != nil {
					rt.Fatal(err)
				}
			}

			assertCatalogInvariants(rt, db)
		}

		// Final full equivalence check between DB and model.
		if err := db.View(func(tx *Tx) error {
			gotNames, err := tx.Trees(nil, nil)
			if err != nil {
				return err
			}
			wantNames := slices.Sorted(maps.Keys(model))
			if !slices.Equal(gotNames, wantNames) {
				return fmt.Errorf("trees = %v, want %v", gotNames, wantNames)
			}
			for _, name := range wantNames {
				tr, err := tx.Tree(name)
				if err != nil {
					return err
				}
				tm := model[name]
				if gotCfg := tr.Config(); gotCfg.SuffixWidth != tm.cfg.SuffixWidth || gotCfg.Leaf != tm.cfg.Leaf || gotCfg.Branch != tm.cfg.Branch {
					return fmt.Errorf("%s config = %+v, want %+v", name, gotCfg, tm.cfg)
				}
				for k, wantV := range tm.kv {
					gotV, ok, err := tr.Get([]byte(k))
					if err != nil || !ok || !bytes.Equal(gotV, wantV) {
						return fmt.Errorf("%s[%q] = (%q, %v, %v), want %q", name, k, gotV, ok, err, wantV)
					}
				}
			}
			return nil
		}); err != nil {
			rt.Fatal(err)
		}
	})
}

func assertTxBackingTailsZeroed(t *testing.T, where string, tx *Tx) {
	t.Helper()
	for i, s := range tx.dropped[len(tx.dropped):cap(tx.dropped)] {
		if s != "" {
			t.Fatalf("%s: tx.dropped[%d] past len = %q, want empty", where, len(tx.dropped)+i, s)
		}
	}
	for i, s := range tx.created[len(tx.created):cap(tx.created)] {
		if s != "" {
			t.Fatalf("%s: tx.created[%d] past len = %q, want empty", where, len(tx.created)+i, s)
		}
	}
	for i, pu := range tx.pendingUnits[len(tx.pendingUnits):cap(tx.pendingUnits)] {
		if pu != (pendingTreeUnits{}) {
			t.Fatalf("%s: tx.pendingUnits[%d] past len = %+v, want zero", where, len(tx.pendingUnits)+i, pu)
		}
	}
	for i, kv := range tx.folded[len(tx.folded):cap(tx.folded)] {
		if kv != (catNamedEntry{}) {
			t.Fatalf("%s: tx.folded[%d] past len = %+v, want zero", where, len(tx.folded)+i, kv)
		}
	}
	for i, kv := range tx.catBatch[len(tx.catBatch):cap(tx.catBatch)] {
		if kv != (catNamedEntry{}) {
			t.Fatalf("%s: tx.catBatch[%d] past len = %+v, want zero", where, len(tx.catBatch)+i, kv)
		}
	}
	for i, s := range tx.snapNames[len(tx.snapNames):cap(tx.snapNames)] {
		if s != "" {
			t.Fatalf("%s: tx.snapNames[%d] past len = %q, want empty", where, len(tx.snapNames)+i, s)
		}
	}
}

func TestCatalogTxSliceTailZeroedAcrossReleaseAndRestore(t *testing.T) {
	const nTrees = 96
	db, err := Create("", Options{Memory: true, MaxSize: 128 << 20}, func(tx *Tx) error {
		for i := 0; i < nTrees; i++ {
			tr, err := tx.CreateTree(fmt.Sprintf("tz-%03d", i), TreeConfig{Leaf: LeafSegregated, Branch: BranchSegregated})
			if err != nil {
				return err
			}
			if err := tr.Put([]byte("k"), []byte("v")); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()

	// Run a 40-tree Update now that db.cat is in Tier-2 CHAMP mode (m.Len() == 96)
	// so advanceCatalog populates tx.catBatch to high capacity as well.
	if err := db.Update(context.Background(), func(tx *Tx) error {
		for i := 0; i < 40; i++ {
			tr, err := tx.Tree(fmt.Sprintf("tz-%03d", i))
			if err != nil {
				return err
			}
			if err := tr.Put([]byte("k"), []byte("v1")); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	if !freshHandles {
		assertTxBackingTailsZeroed(t, "post-40tree-Update writeTx", db.writeTx)
		if cap(db.writeTx.folded) < nTrees || cap(db.writeTx.catBatch) < 40 {
			t.Fatalf("expected writeTx folded/catBatch cap >= (%d, 40), got (%d, %d)", nTrees, cap(db.writeTx.folded), cap(db.writeTx.catBatch))
		}
	}

	// Small update after large Create exercises O(len) clearing on high-capacity slices,
	// plus snap() shrink (opening 6 trees then 1 tree) and restore() truncation of created/dropped.
	errAbort := errors.New("abort-inner")
	var observed *Tx
	err = db.Update(context.Background(), func(tx *Tx) error {
		observed = tx
		for i := 0; i < 6; i++ {
			if _, err := tx.Tree(fmt.Sprintf("tz-%03d", i)); err != nil {
				return err
			}
		}
		sp0 := tx.snap()
		if len(tx.snapNames) != 6 {
			return fmt.Errorf("snap0 len = %d, want 6", len(tx.snapNames))
		}
		// Simulate deferred-registry created + dropped growth followed by savepoint restore
		// and a smaller snap() so all 5 slice tails shrink before release().
		tx.created = append(tx.created, "eph-1", "eph-2", "eph-3")
		tx.dropped = append(tx.dropped, "tz-090", "tz-091")
		_ = tx.pendingUnitCounter("eph-1", true)
		_ = tx.pendingUnitCounter("eph-2", false)
		tx.restore(sp0)
		assertTxBackingTailsZeroed(t, "post-restore", tx)
		for i := 1; i < 6; i++ {
			tx.discard(fmt.Sprintf("tz-%03d", i))
		}
		_ = tx.snap()
		if len(tx.snapNames) != 1 {
			return fmt.Errorf("snap1 len = %d, want 1", len(tx.snapNames))
		}
		assertTxBackingTailsZeroed(t, "post-shrunk-snap", tx)
		tr0, err := tx.Tree("tz-000")
		if err != nil {
			return err
		}
		if err := tr0.Put([]byte("k2"), []byte("v2")); err != nil {
			return err
		}
		return errAbort
	})
	if !errors.Is(err, errAbort) {
		t.Fatalf("Update err = %v, want errAbort", err)
	}
	assertTxBackingTailsZeroed(t, "post-abort-release", observed)

	// Commit a 2-tree update so advanceCatalog exercises tx.catBatch reuse on a shrunk delta.
	if err := db.Update(context.Background(), func(tx *Tx) error {
		observed = tx
		for _, name := range []string{"tz-000", "tz-001"} {
			tr, err := tx.Tree(name)
			if err != nil {
				return err
			}
			if err := tr.Put([]byte("k"), []byte("v-updated")); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	assertTxBackingTailsZeroed(t, "post-2tree-commit", observed)

	// Directly exercise advanceCatalog's CAS-retry pre-clear when tx.catBatch
	// already carries entries from an earlier CAS attempt that shrank on retry.
	curCat := db.cat.Load()
	retryTx := &Tx{db: db, seq: curCat.seq}
	var dummyEnt, changedEnt catEntry
	changedEnt.rec.Root = 999999
	retryTx.catBatch = []catNamedEntry{{name: "stale-a", ent: dummyEnt}, {name: "stale-b", ent: dummyEnt}, {name: "stale-c", ent: dummyEnt}}
	retryTx.folded = []catNamedEntry{{name: "tz-000", ent: changedEnt}}
	db.advanceCatalog(retryTx, curCat.seq+100)
	if len(retryTx.catBatch) != 1 {
		t.Fatalf("retryTx.catBatch len = %d, want 1", len(retryTx.catBatch))
	}
	assertTxBackingTailsZeroed(t, "post-advanceCatalog-retry", retryTx)
}

// TestLayoutNamesPersistTheirPageType pins the registry record's
// layout bytes against the file-format contract: a tree created under
// a public layout name persists exactly the page type byte the
// format assigns that layout, every leaf and branch name, and a
// handle reads the same names back. A row in the layout table
// serving one layout under another's name is the fault this sees;
// a row dropped from the table surfaces as the unknown name.
func TestLayoutNamesPersistTheirPageType(t *testing.T) {
	leafBytes := map[LeafLayout]byte{
		LeafInterleaved: node.PageLeafInterleaved,
		LeafSegregated:  node.PageLeafSegregated,
	}
	branchBytes := map[BranchLayout]byte{
		BranchPlain:      node.PageBranchPlain,
		BranchSegregated: node.PageBranchSegBase,
		BranchBuffered:   node.PageBranchSegBuffer,
	}
	db, _ := openTemp(t, Options{})
	defer db.Close()
	for leaf, lb := range leafBytes {
		for branch, bb := range branchBytes {
			name := fmt.Sprintf("l%d-b%d", leaf, branch)
			cfg := TreeConfig{Leaf: leaf, Branch: branch}
			if err := db.Update(context.Background(), func(tx *Tx) error {
				tr, err := tx.CreateTree(name, cfg)
				if err != nil {
					return err
				}
				return tr.Put([]byte("k"), []byte("v"))
			}); err != nil {
				t.Fatal(err)
			}
			if err := db.View(func(tx *Tx) error {
				raw, ok, err := tx.reg().Get([]byte(name))
				if err != nil || !ok {
					return fmt.Errorf("registry read of %s: %v %v", name, ok, err)
				}
				rec, err := tree.DecodeRegRecord(raw)
				if err != nil {
					return err
				}
				if rec.LeafType != lb || rec.BranchType != bb {
					return fmt.Errorf("%s persisted layout bytes %#x/%#x, the format assigns %#x/%#x", name, rec.LeafType, rec.BranchType, lb, bb)
				}
				// One entry: the root is a leaf page, and its type
				// byte is the record's — the record names the
				// layout that wrote the tree's pages.
				if got := tx.r.Run(rec.Root, 1)[0]; got != rec.LeafType {
					return fmt.Errorf("%s root page type %#x, the record says %#x", name, got, rec.LeafType)
				}
				tr, err := tx.Tree(name)
				if err != nil {
					return err
				}
				if got := tr.Config(); got.Leaf != leaf || got.Branch != branch {
					return fmt.Errorf("%s reads back layouts %d/%d, created %d/%d", name, got.Leaf, got.Branch, leaf, branch)
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		}
	}
}

// TestUnknownLayoutByteIsCorrupt pins the reader's refusal: a registry
// record whose layout byte names no layout — zero, the other class's
// byte, a non-node page type, or a byte beyond every type — resolves
// as ErrCorrupt rather than being served under a real layout's
// decoder. One byte is wrong at a time, so each refusal is its own
// column's.
func TestUnknownLayoutByteIsCorrupt(t *testing.T) {
	db, _ := openTemp(t, Options{})
	defer db.Close()
	valid := tree.RegRecord{GroupTarget: 16, LeafType: node.PageLeafInterleaved, BranchType: node.PageBranchPlain}
	cases := map[string]tree.RegRecord{}
	for _, b := range []byte{0x00, node.PageBranchPlain, node.PageOverflowHead, 0xFF} {
		rec := valid
		rec.LeafType = b
		cases[fmt.Sprintf("leaf-%#x", b)] = rec
	}
	for _, b := range []byte{0x00, node.PageLeafInterleaved, node.PageOverflowHead, 0xFF} {
		rec := valid
		rec.BranchType = b
		cases[fmt.Sprintf("branch-%#x", b)] = rec
	}
	if err := db.Update(context.Background(), func(tx *Tx) error {
		for name, rec := range cases {
			if err := tx.reg().Put([]byte(name), tree.EncodeRegRecord(rec)); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	for name := range cases {
		err := db.View(func(tx *Tx) error { _, err := tx.Tree(name); return err })
		if !errors.Is(err, tree.ErrCorrupt) {
			t.Errorf("%s resolved with %v, want ErrCorrupt", name, err)
		}
	}
}

// TestLayoutTableMatchesNodeTypes pins exact set and cardinality parity
// between the root package's layoutRows() table and internal/node's
// canonical LeafTypes()/BranchTypes() enumerations.
func TestLayoutTableMatchesNodeTypes(t *testing.T) {
	rows := layoutRows()
	wantLeaves := node.LeafTypes()
	if len(rows.leaf) != len(wantLeaves) {
		t.Fatalf("leaf row count = %d, node.LeafTypes = %d", len(rows.leaf), len(wantLeaves))
	}
	var gotLeaves []byte
	for _, r := range rows.leaf {
		gotLeaves = append(gotLeaves, r.impl.Type())
	}
	slices.Sort(gotLeaves)
	sortedWantLeaves := slices.Clone(wantLeaves[:])
	slices.Sort(sortedWantLeaves)
	if !slices.Equal(gotLeaves, sortedWantLeaves) {
		t.Fatalf("leaf types = %x, want %x", gotLeaves, sortedWantLeaves)
	}

	wantBranches := node.BranchTypes()
	if len(rows.branch) != len(wantBranches) {
		t.Fatalf("branch row count = %d, node.BranchTypes = %d", len(rows.branch), len(wantBranches))
	}
	var gotBranches []byte
	for _, r := range rows.branch {
		gotBranches = append(gotBranches, r.impl.Type())
	}
	slices.Sort(gotBranches)
	sortedWantBranches := slices.Clone(wantBranches[:])
	slices.Sort(sortedWantBranches)
	if !slices.Equal(gotBranches, sortedWantBranches) {
		t.Fatalf("branch types = %x, want %x", gotBranches, sortedWantBranches)
	}
}

// TestOpenBulkSeedsCatalogAcrossTiersAndCorruptRecord verifies that Open
// bulk-seeds db.cat across 0, 1 (Tier 0), 16/32 (Tier 1), and 33/128 (Tier 2)
// trees (including ReadOnly and CrossProcess ErrReadersFull fallback), serving
// the very first post-Open View lookup at 0 allocs/call without publishCatEntry
// cold misses while skipping damaged RegRecords so healthy siblings open from
// db.cat and the damaged tree still fails lazily with ErrCorrupt.
func TestOpenBulkSeedsCatalogAcrossTiersAndCorruptRecord(t *testing.T) {
	if empty := buildSeededCatalog(7, nil); !empty.empty() || empty.seq != 7 {
		t.Fatalf("buildSeededCatalog(empty) = %+v, want empty at seq 7", empty)
	}

	for _, nTrees := range []int{0, 1, 16, 32, 33, 128} {
		t.Run(fmt.Sprintf("trees=%d", nTrees), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "seed.pando")
			db, err := Create(path, Options{}, func(tx *Tx) error {
				for i := range nTrees {
					cfg := TreeConfig{
						Leaf:        LeafLayout(i % 2),
						Branch:      BranchLayout(i % 3),
						SuffixWidth: (i % 4) * 2,
					}
					tr, cerr := tx.CreateTree(fmt.Sprintf("t-%03d", i), cfg)
					if cerr != nil {
						return cerr
					}
					if perr := tr.Put([]byte("k00000000"), fmt.Appendf(nil, "v-%03d", i)); perr != nil {
						return perr
					}
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}

			for _, ro := range []bool{false, true} {
				reopened, err := Open(path, Options{ReadOnly: ro})
				if err != nil {
					t.Fatalf("Open(ReadOnly=%v): %v", ro, err)
				}
				cat := reopened.cat.Load()
				switch {
				case nTrees == 0:
					if cat != nil {
						_ = reopened.Close()
						t.Fatalf("nTrees=0 expected nil catalog, got %+v", cat)
					}
				case nTrees == 1:
					if cat == nil || !cat.has0 || len(cat.entries) != 0 || cat.m.Len() != 0 {
						_ = reopened.Close()
						t.Fatalf("nTrees=1 expected Tier 0 catalog, got %+v", cat)
					}
				case nTrees <= 32:
					if cat == nil || !cat.has0 || len(cat.entries) != nTrees-1 || cat.m.Len() != 0 {
						_ = reopened.Close()
						t.Fatalf("nTrees=%d expected Tier 1 catalog, got %+v", nTrees, cat)
					}
				default:
					if cat == nil || cat.has0 || cat.entries != nil || cat.m.Len() != nTrees {
						_ = reopened.Close()
						t.Fatalf("nTrees=%d expected Tier 2 catalog, got %+v", nTrees, cat)
					}
				}
				assertCatalogInvariants(t, reopened)

				if nTrees > 0 && !freshHandles {
					// Pre-warm viewPool's *Tx and single handle slot on tree 0 when nTrees > 1,
					// then verify looking up probeName over the pre-seeded catalog allocates
					// 0 allocs/op and leaves the db.cat pointer unchanged (zero publishCatEntry
					// CAS allocations) across both read-write and ReadOnly opens.
					catBefore := reopened.cat.Load()
					key := []byte("k00000000")
					probeTree := func(name string) error {
						return reopened.View(func(tx *Tx) error {
							tr, terr := tx.Tree(name)
							if terr != nil {
								return terr
							}
							v, ok, gerr := tr.Get(key)
							if gerr != nil || !ok || len(v) == 0 {
								return fmt.Errorf("get %s: (%v, %v)", name, ok, gerr)
							}
							return nil
						})
					}
					if nTrees > 1 {
						if verr := probeTree("t-000"); verr != nil {
							_ = reopened.Close()
							t.Fatal(verr)
						}
					}
					probeName := fmt.Sprintf("t-%03d", nTrees-1)
					allocs := testing.AllocsPerRun(50, func() {
						if verr := probeTree(probeName); verr != nil {
							t.Fatal(verr)
						}
					})
					if allocs != 0 {
						_ = reopened.Close()
						t.Fatalf("ReadOnly=%v View over pre-seeded catalog allocated %v allocs/op, want 0", ro, allocs)
					}
					if reopened.cat.Load() != catBefore {
						_ = reopened.Close()
						t.Fatalf("ReadOnly=%v View replaced pre-seeded catalog pointer via cold publishCatEntry", ro)
					}
				}
				if err := reopened.Close(); err != nil {
					t.Fatal(err)
				}
			}
		})
	}

	// CrossProcess ErrReadersFull fallback during Open must also bulk-seed db.cat.
	t.Run("crossproc-readers-full-fallback", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "cp-seed.pando")
		cpOpt := Options{CrossProcess: &CrossProcessOptions{MaxReaders: 1}}
		h1, err := Create(path, cpOpt, func(tx *Tx) error {
			for i := range 8 {
				tr, cerr := tx.CreateTree(fmt.Sprintf("cp-%02d", i), TreeConfig{})
				if cerr != nil {
					return cerr
				}
				if perr := tr.Put([]byte("k"), []byte("v")); perr != nil {
					return perr
				}
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		defer h1.Close()

		// Occupy the single reader slot so h2's Open hits ErrReadersFull and uses the writer fallback.
		sn, err := h1.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		h2, err := Open(path, cpOpt)
		_ = sn.Close()
		if err != nil {
			t.Fatalf("Open under ErrReadersFull fallback: %v", err)
		}
		defer h2.Close()
		if cat := h2.cat.Load(); cat == nil || !cat.has0 || len(cat.entries) != 7 {
			t.Fatalf("CrossProcess fallback Open did not seed Tier-1 catalog: %+v", cat)
		}
		assertCatalogInvariants(t, h2)
	})

	// NoChecksums store with one corrupted 16-byte RegRecord and healthy siblings:
	// Open succeeds, pre-seeds every healthy sibling into db.cat, and still fails
	// lazily with ErrCorrupt when the damaged tree itself is opened.
	t.Run("corrupt-record-skipped-healthy-siblings-seeded", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "corrupt-rec.pando")
		opt := Options{NoChecksums: true}
		const nTrees = 40
		const badName = "t-017"
		db, err := Create(path, opt, func(tx *Tx) error {
			for i := range nTrees {
				name := fmt.Sprintf("t-%03d", i)
				tr, cerr := tx.CreateTree(name, TreeConfig{})
				if cerr != nil {
					return cerr
				}
				if perr := tr.Put([]byte("k"), fmt.Appendf(nil, "val-%03d", i)); perr != nil {
					return perr
				}
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		// Overwrite badName's 16-byte registry value in a separate commit without
		// opening badName's handle (otherwise flushRegistry would re-encode badName).
		if err := db.Update(context.Background(), func(tx *Tx) error {
			bad := tree.RegRecord{GroupTarget: 16, LeafType: 0xFF, BranchType: node.PageBranchPlain}
			return tx.reg().Put([]byte(badName), tree.EncodeRegRecord(bad))
		}); err != nil {
			t.Fatal(err)
		}
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}

		reopened, err := Open(path, opt)
		if err != nil {
			t.Fatalf("Open refused store with one corrupt RegRecord: %v", err)
		}
		defer reopened.Close()

		cat := reopened.cat.Load()
		if cat == nil || cat.m.Len() != nTrees-1 {
			t.Fatalf("expected %d healthy siblings seeded into Tier-2 catalog, got %+v", nTrees-1, cat)
		}
		if cat.lookup(badName) != nil {
			t.Fatalf("corrupt record %q was seeded into db.cat", badName)
		}
		catPtrBefore := reopened.cat.Load()
		if err := reopened.View(func(tx *Tx) error {
			for i := range nTrees {
				name := fmt.Sprintf("t-%03d", i)
				tr, terr := tx.Tree(name)
				if name == badName {
					if !errors.Is(terr, ErrCorrupt) {
						return fmt.Errorf("Tree(%q) err = %v, want ErrCorrupt", badName, terr)
					}
					continue
				}
				if terr != nil {
					return fmt.Errorf("healthy sibling Tree(%q): %w", name, terr)
				}
				v, ok, gerr := tr.Get([]byte("k"))
				if gerr != nil || !ok || string(v) != fmt.Sprintf("val-%03d", i) {
					return fmt.Errorf("healthy sibling %q Get = (%q, %v, %v)", name, v, ok, gerr)
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if reopened.cat.Load() != catPtrBefore {
			t.Fatal("healthy sibling lookups unexpectedly replaced pre-seeded catalog")
		}
	})
}
