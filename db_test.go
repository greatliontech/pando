package pando

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"testing"

	"github.com/greatliontech/pando/internal/pager"
)

func openTemp(t *testing.T, opt Options) (*DB, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "db.pando")
	db, err := Open(path, opt)
	if err != nil {
		t.Fatal(err)
	}
	return db, path
}

// TestReopenDurability: a multi-tree commit survives close and reopen —
// the batch's trees publish under one root swap and recovery finds all
// of them.
func TestReopenDurability(t *testing.T) {
	db, path := openTemp(t, Options{})
	err := db.Update(func(tx *Tx) error {
		records, err := tx.CreateTree("records", TreeConfig{})
		if err != nil {
			return err
		}
		changelog, err := tx.CreateTree("changelog", TreeConfig{Leaf: LeafSegregated, Branch: BranchSegregated})
		if err != nil {
			return err
		}
		for i := 0; i < 3000; i++ {
			if err := records.Put([]byte(fmt.Sprintf("rec-%05d", i)), []byte(fmt.Sprintf("v%d", i))); err != nil {
				return err
			}
		}
		return changelog.Put([]byte("serial"), []byte("42"))
	})
	if err != nil {
		t.Fatal(err)
	}
	// A big value through the overflow path, in its own commit.
	big := bytes.Repeat([]byte{0xc3}, 3*4096+17)
	if err := db.Update(func(tx *Tx) error {
		records, err := tx.Tree("records")
		if err != nil {
			return err
		}
		return records.Put([]byte("big"), big)
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	db2, err := Open(path, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	if err := db2.View(func(tx *Tx) error {
		records, err := tx.Tree("records")
		if err != nil {
			return err
		}
		for i := 0; i < 3000; i++ {
			v, ok, err := records.Get([]byte(fmt.Sprintf("rec-%05d", i)))
			if err != nil || !ok || string(v) != fmt.Sprintf("v%d", i) {
				return fmt.Errorf("rec-%05d = %q,%v,%v", i, v, ok, err)
			}
		}
		v, ok, err := records.Get([]byte("big"))
		if err != nil || !ok || !bytes.Equal(v, big) {
			return fmt.Errorf("big value: ok=%v err=%v len=%d", ok, err, len(v))
		}
		changelog, err := tx.Tree("changelog")
		if err != nil {
			return err
		}
		if v, ok, _ := changelog.Get([]byte("serial")); !ok || string(v) != "42" {
			return fmt.Errorf("changelog serial = %q,%v", v, ok)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// TestGroupCommitConcurrency: concurrent updates through the write path
// stay serialized, all commit durably, and views run concurrently
// without ever seeing a partial batch (run under -race).
func TestGroupCommitConcurrency(t *testing.T) {
	db, _ := openTemp(t, Options{})
	defer db.Close()
	if err := db.Update(func(tx *Tx) error {
		_, err := tx.CreateTree("t", TreeConfig{})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	const workers, per = 8, 50
	var writers, readers sync.WaitGroup
	stop := make(chan struct{})
	// A concurrent reader: a snapshot must always see the two keys of
	// one update together — never a torn pair.
	readers.Add(1)
	go func() {
		defer readers.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			_ = db.View(func(tx *Tx) error {
				tr, err := tx.Tree("t")
				if err != nil {
					return err
				}
				a, okA, _ := tr.Get([]byte("pair-a"))
				b, okB, _ := tr.Get([]byte("pair-b"))
				if okA != okB || (okA && !bytes.Equal(a, b)) {
					t.Errorf("torn pair visible: %q vs %q", a, b)
				}
				return nil
			})
		}
	}()
	for w := 0; w < workers; w++ {
		writers.Add(1)
		go func(w int) {
			defer writers.Done()
			for i := 0; i < per; i++ {
				k := []byte(fmt.Sprintf("w%d-%04d", w, i))
				pair := []byte(fmt.Sprintf("%d-%d", w, i))
				if err := db.Update(func(tx *Tx) error {
					tr, err := tx.Tree("t")
					if err != nil {
						return err
					}
					if err := tr.Put(k, k); err != nil {
						return err
					}
					if err := tr.Put([]byte("pair-a"), pair); err != nil {
						return err
					}
					return tr.Put([]byte("pair-b"), pair)
				}); err != nil {
					t.Errorf("update: %v", err)
				}
			}
		}(w)
	}
	writers.Wait()
	close(stop)
	readers.Wait()
	if err := db.View(func(tx *Tx) error {
		tr, err := tx.Tree("t")
		if err != nil {
			return err
		}
		for w := 0; w < workers; w++ {
			for i := 0; i < per; i++ {
				k := []byte(fmt.Sprintf("w%d-%04d", w, i))
				if _, ok, err := tr.Get(k); err != nil || !ok {
					return fmt.Errorf("missing %s: ok=%v err=%v", k, ok, err)
				}
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	st := db.Stats()
	if st.Updates < workers*per {
		t.Fatalf("stats: %d updates, want >= %d", st.Updates, workers*per)
	}
	if st.Commits == 0 || st.Batches == 0 {
		t.Fatalf("stats: commits=%d batches=%d", st.Commits, st.Batches)
	}
	// Commit order is total: the published sequence number advanced by
	// exactly one per commit (a fresh file starts at 0; the counter
	// includes the setup commit).
	if seq := db.committed.Load().Meta().Seq; seq != st.Commits {
		t.Fatalf("meta seq %d, want %d (one per commit, total order)", seq, st.Commits)
	}
	t.Logf("updates=%d batches=%d commits=%d (grouping %.1fx) apply=%dus sync=%dus",
		st.Updates, st.Batches, st.Commits,
		float64(st.Updates)/float64(st.Batches),
		st.ApplyNanos/1e3, st.SyncNanos/1e3)
}

// TestFailureIsolation: a failing closure rolls back without touching
// its batchmates; a closure that swallows a mutation error is rolled
// back anyway.
func TestFailureIsolation(t *testing.T) {
	db, _ := openTemp(t, Options{})
	defer db.Close()
	if err := db.Update(func(tx *Tx) error {
		tr, err := tx.CreateTree("t", TreeConfig{})
		if err != nil {
			return err
		}
		return tr.Put([]byte("stable"), []byte("before"))
	}); err != nil {
		t.Fatal(err)
	}
	boom := errors.New("boom")
	err := db.Update(func(tx *Tx) error {
		tr, err := tx.Tree("t")
		if err != nil {
			return err
		}
		if err := tr.Put([]byte("stable"), []byte("clobbered")); err != nil {
			return err
		}
		if _, err := tx.CreateTree("ghost", TreeConfig{}); err != nil {
			return err
		}
		return boom
	})
	if !errors.Is(err, boom) {
		t.Fatalf("got %v, want boom", err)
	}
	if err := db.View(func(tx *Tx) error {
		tr, err := tx.Tree("t")
		if err != nil {
			return err
		}
		if v, ok, _ := tr.Get([]byte("stable")); !ok || string(v) != "before" {
			return fmt.Errorf("rolled-back write visible: %q,%v", v, ok)
		}
		if _, err := tx.Tree("ghost"); !errors.Is(err, ErrTreeNotFound) {
			return fmt.Errorf("ghost tree survived the rollback: %v", err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	// The database remains fully usable.
	if err := db.Update(func(tx *Tx) error {
		tr, err := tx.Tree("t")
		if err != nil {
			return err
		}
		return tr.Put([]byte("after"), []byte("ok"))
	}); err != nil {
		t.Fatal(err)
	}
}

// TestUpdatePanicRollsBack: a panicking closure is rolled back and the
// panic propagates to the Update caller; the write path survives.
func TestUpdatePanicRollsBack(t *testing.T) {
	db, _ := openTemp(t, Options{})
	defer db.Close()
	if err := db.Update(func(tx *Tx) error {
		tr, err := tx.CreateTree("t", TreeConfig{})
		if err != nil {
			return err
		}
		return tr.Put([]byte("k"), []byte("v1"))
	}); err != nil {
		t.Fatal(err)
	}
	func() {
		defer func() {
			if r := recover(); r == nil {
				t.Fatal("panic did not propagate")
			}
		}()
		_ = db.Update(func(tx *Tx) error {
			tr, _ := tx.Tree("t")
			_ = tr.Put([]byte("k"), []byte("v2"))
			panic("closure exploded")
		})
	}()
	if err := db.View(func(tx *Tx) error {
		tr, err := tx.Tree("t")
		if err != nil {
			return err
		}
		if v, _, _ := tr.Get([]byte("k")); string(v) != "v1" {
			return fmt.Errorf("panicked closure's write visible: %q", v)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// TestTxAPIErrors: the small contract surface — unknown tree, duplicate
// create, read-only refusal, closed database.
func TestTxAPIErrors(t *testing.T) {
	db, _ := openTemp(t, Options{})
	if err := db.Update(func(tx *Tx) error {
		_, err := tx.CreateTree("t", TreeConfig{})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Update(func(tx *Tx) error {
		_, err := tx.CreateTree("t", TreeConfig{})
		if !errors.Is(err, ErrTreeExists) {
			return fmt.Errorf("duplicate create: %v", err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.View(func(tx *Tx) error {
		if _, err := tx.Tree("missing"); !errors.Is(err, ErrTreeNotFound) {
			return fmt.Errorf("missing tree: %v", err)
		}
		if _, err := tx.CreateTree("x", TreeConfig{}); !errors.Is(err, ErrReadOnly) {
			return fmt.Errorf("create in view: %v", err)
		}
		tr, err := tx.Tree("t")
		if err != nil {
			return err
		}
		if err := tr.Put([]byte("k"), nil); !errors.Is(err, ErrReadOnly) {
			return fmt.Errorf("put in view: %v", err)
		}
		if _, err := tr.Delete([]byte("k")); !errors.Is(err, ErrReadOnly) {
			return fmt.Errorf("delete in view: %v", err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if err := db.Update(func(tx *Tx) error { return nil }); !errors.Is(err, ErrClosed) {
		t.Fatalf("update after close: %v", err)
	}
}

// TestPublicCursor drives the cursor through the public surface: full
// scan against sorted inserts, a prefix scan bounded by PrefixEnd, and
// version collapse on a suffix tree.
func TestPublicCursor(t *testing.T) {
	db, _ := openTemp(t, Options{})
	defer db.Close()
	if err := db.Update(func(tx *Tx) error {
		plain, err := tx.CreateTree("plain", TreeConfig{})
		if err != nil {
			return err
		}
		for z := 0; z < 4; z++ {
			for i := 0; i < 500; i++ {
				if err := plain.Put([]byte(fmt.Sprintf("zone%d/rec%04d", z, i)), []byte("v")); err != nil {
					return err
				}
			}
		}
		vers, err := tx.CreateTree("vers", TreeConfig{SuffixWidth: 12})
		if err != nil {
			return err
		}
		suffix := func(v byte) []byte { s := make([]byte, 12); s[0] = v; return s }
		for i := 0; i < 100; i++ {
			for v := byte(1); v <= 3; v++ {
				k := append([]byte(fmt.Sprintf("row%03d/", i)), suffix(v)...)
				if err := vers.Put(k, []byte{v}); err != nil {
					return err
				}
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.View(func(tx *Tx) error {
		plain, err := tx.Tree("plain")
		if err != nil {
			return err
		}
		cur := plain.Cursor()
		n := 0
		var prev []byte
		for ok := cur.First(); ok; ok = cur.Next() {
			if prev != nil && bytes.Compare(prev, cur.Key()) >= 0 {
				return fmt.Errorf("order violation at %q", cur.Key())
			}
			prev = append(prev[:0], cur.Key()...)
			n++
		}
		if err := cur.Err(); err != nil {
			return err
		}
		if n != 2000 {
			return fmt.Errorf("scan surfaced %d, want 2000", n)
		}
		// Prefix scan: zone2 exactly.
		prefix := []byte("zone2/")
		end := PrefixEnd(prefix)
		count := 0
		for ok := cur.SeekGE(prefix); ok && bytes.Compare(cur.Key(), end) < 0; ok = cur.Next() {
			if !bytes.HasPrefix(cur.Key(), prefix) {
				return fmt.Errorf("prefix scan leaked %q", cur.Key())
			}
			count++
		}
		if count != 500 {
			return fmt.Errorf("prefix scan surfaced %d, want 500", count)
		}
		// Version collapse: one entry per logical row, the smallest
		// suffix (newest under inversion) each.
		vers, err := tx.Tree("vers")
		if err != nil {
			return err
		}
		vcur := vers.Cursor()
		rows := 0
		for ok := vcur.First(); ok; ok = vcur.NextLogical() {
			v, err := vcur.Value()
			if err != nil {
				return err
			}
			if len(v) != 1 || v[0] != 1 {
				return fmt.Errorf("collapse at %q picked version %v, want the first", vcur.Key(), v)
			}
			rows++
		}
		if rows != 100 {
			return fmt.Errorf("collapse surfaced %d rows, want 100", rows)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// TestPinSnapRevalidates pins the acquisition protocol: a publication
// landing between the pin and its revalidation forces a retry onto the
// newer state, with the stale pin released before any page access.
func TestPinSnapRevalidates(t *testing.T) {
	s1, s2 := new(pager.Snap), new(pager.Snap)
	// Stable state: one load, pin sticks.
	calls := 0
	got := pinSnap(func() *pager.Snap { calls++; return s1 })
	if got != s1 {
		t.Fatal("stable pin returned wrong snap")
	}
	s1.Release()
	// A publication between pin and revalidation: the protocol must
	// drop the stale pin and land on the newer state.
	seq := []*pager.Snap{s1, s2, s2}
	i := 0
	got = pinSnap(func() *pager.Snap { s := seq[i]; i++; return s })
	if got != s2 {
		t.Fatal("revalidation did not move to the newer snap")
	}
	if s1.Refs() != 0 {
		t.Fatalf("stale pin leaked: s1 refs = %d", s1.Refs())
	}
	if s2.Refs() != 1 {
		t.Fatalf("s2 refs = %d, want 1", s2.Refs())
	}
}

// TestViewReleasesPin: a completed View leaves no pin behind — a leaked
// pin would hold the reclaim floor forever.
func TestViewReleasesPin(t *testing.T) {
	db, _ := openTemp(t, Options{})
	defer db.Close()
	if err := db.Update(func(tx *Tx) error {
		tr, err := tx.CreateTree("t", TreeConfig{})
		if err != nil {
			return err
		}
		return tr.Put([]byte("k"), []byte("v"))
	}); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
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
	}
	if refs := db.committed.Load().Refs(); refs != 0 {
		t.Fatalf("pins leaked after Views completed: refs = %d", refs)
	}
}

// TestReuseUnderLoad: a delete-and-rewrite churn keeps the engine
// correct end to end while pages recycle — every batch's content
// verifies against an oracle, retired pages flow to the log, and the
// file reaches a steady size instead of growing without bound.
func TestReuseUnderLoad(t *testing.T) {
	db, path := openTemp(t, Options{})
	defer db.Close()
	oracle := map[string]string{}
	val := func(round, i int) string {
		return fmt.Sprintf("v%d-%d-%s", round, i, string(bytes.Repeat([]byte{'x'}, 40)))
	}
	var midSize int64
	for round := 0; round < 30; round++ {
		if err := db.Update(func(tx *Tx) error {
			tr, err := tx.CreateTree("churn", TreeConfig{})
			if err != nil {
				if tr, err = tx.Tree("churn"); err != nil {
					return err
				}
			}
			for i := 0; i < 40; i++ {
				k := fmt.Sprintf("key-%03d", (round*7+i)%120)
				if round > 2 && i%5 == 0 {
					if _, err := tr.Delete([]byte(k)); err != nil {
						return err
					}
					delete(oracle, k)
					continue
				}
				v := val(round, i)
				if err := tr.Put([]byte(k), []byte(v)); err != nil {
					return err
				}
				oracle[k] = v
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := db.View(func(tx *Tx) error {
			tr, err := tx.Tree("churn")
			if err != nil {
				return err
			}
			for k, want := range oracle {
				v, ok, err := tr.Get([]byte(k))
				if err != nil || !ok || string(v) != want {
					return fmt.Errorf("round %d: %s = %q,%v,%v want %q", round, k, v, ok, err, want)
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if round == 14 {
			st, err := os.Stat(path)
			if err != nil {
				t.Fatal(err)
			}
			midSize = st.Size()
		}
	}
	if db.Stats().RetiredPages == 0 {
		t.Fatal("churn retired nothing; the reuse path was never exercised")
	}
	st, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	// Steady churn over a fixed keyspace: the file must stop growing
	// once reuse feeds allocation (allow slack for log churn).
	if st.Size() > midSize+int64(6*4096) {
		t.Fatalf("file kept growing under steady churn: %d -> %d bytes", midSize, st.Size())
	}
}

// TestPinnedViewSurvivesReuse: a long View pinned to an old state keeps
// reading correct bytes while the writer churns and recycles pages
// underneath it — the reclaim floor must hold every page the pinned
// state references out of the allocator.
func TestPinnedViewSurvivesReuse(t *testing.T) {
	db, _ := openTemp(t, Options{})
	defer db.Close()
	before := map[string]string{}
	if err := db.Update(func(tx *Tx) error {
		tr, err := tx.CreateTree("t", TreeConfig{})
		if err != nil {
			return err
		}
		for i := 0; i < 400; i++ {
			k, v := fmt.Sprintf("key-%04d", i), fmt.Sprintf("orig-%d", i)
			if err := tr.Put([]byte(k), []byte(v)); err != nil {
				return err
			}
			before[k] = v
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	// Retire history BEFORE the pin: entries at seqs the pinned view
	// will still allow, so reuse can genuinely proceed under the pin —
	// without this the floor starves the pool and the test would pass
	// without exercising reuse-under-pin at all.
	for warm := 0; warm < 3; warm++ {
		if err := db.Update(func(tx *Tx) error {
			tr, err := tx.Tree("t")
			if err != nil {
				return err
			}
			for i := 0; i < 400; i++ {
				k, v := fmt.Sprintf("key-%04d", i), fmt.Sprintf("orig-%d", i)
				if err := tr.Put([]byte(k), []byte(v)); err != nil {
					return err
				}
				before[k] = v
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	churned := make(chan struct{})
	verify := func(tx *Tx) error {
		tr, err := tx.Tree("t")
		if err != nil {
			return err
		}
		for k, want := range before {
			v, ok, err := tr.Get([]byte(k))
			if err != nil || !ok || string(v) != want {
				return fmt.Errorf("pinned view: %s = %q,%v,%v want %q", k, v, ok, err, want)
			}
		}
		return nil
	}
	errc := make(chan error, 1)
	go func() {
		errc <- db.View(func(tx *Tx) error {
			if err := verify(tx); err != nil {
				return err
			}
			// Signal the churn and hold the snapshot through it.
			churned <- struct{}{}
			<-churned
			return verify(tx)
		})
	}()
	<-churned
	reusedAtPin := db.Stats().ReusedPages
	// Churn: overwrite and delete everything, repeatedly — plenty of
	// retirement and reuse while the View stays pinned.
	for round := 0; round < 12; round++ {
		if err := db.Update(func(tx *Tx) error {
			tr, err := tx.Tree("t")
			if err != nil {
				return err
			}
			for i := 0; i < 400; i++ {
				k := fmt.Sprintf("key-%04d", i)
				if round%3 == 2 {
					if _, err := tr.Delete([]byte(k)); err != nil {
						return err
					}
					continue
				}
				if err := tr.Put([]byte(k), []byte(fmt.Sprintf("new-%d-%d", round, i))); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	// The point of the test: reuse actually HAPPENED while the view was
	// pinned — otherwise the pinned-read check proved nothing about
	// reuse safety.
	if got := db.Stats().ReusedPages; got == reusedAtPin {
		t.Fatalf("no page reuse occurred under the pin (reused stuck at %d); the test is vacuous", got)
	}
	close(churned)
	if err := <-errc; err != nil {
		t.Fatal(err)
	}
}

// TestDropTree: dropping a tree removes it in one commit, leaves its
// siblings intact, survives reopen, and its pages flow to reclamation
// and get reused by later writes.
func TestDropTree(t *testing.T) {
	db, path := openTemp(t, Options{})
	big := bytes.Repeat([]byte{0xd7}, 2*4096+33)
	if err := db.Update(func(tx *Tx) error {
		doomed, err := tx.CreateTree("doomed", TreeConfig{})
		if err != nil {
			return err
		}
		keeper, err := tx.CreateTree("keeper", TreeConfig{})
		if err != nil {
			return err
		}
		for i := 0; i < 800; i++ {
			if err := doomed.Put([]byte(fmt.Sprintf("d-%05d", i)), []byte("v")); err != nil {
				return err
			}
		}
		// Overflow values ride the drop too.
		if err := doomed.Put([]byte("d-big"), big); err != nil {
			return err
		}
		return keeper.Put([]byte("k"), []byte("kept"))
	}); err != nil {
		t.Fatal(err)
	}
	retiredBefore := db.Stats().RetiredPages
	if err := db.Update(func(tx *Tx) error {
		return tx.DropTree("doomed")
	}); err != nil {
		t.Fatal(err)
	}
	// The tree is compact (prefix compression): a handful of leaves, a
	// branch, and the 4-page extent run — but the drop must account all
	// of it, extent included.
	if db.Stats().RetiredPages < retiredBefore+6 {
		t.Fatalf("drop retired too little: %d -> %d", retiredBefore, db.Stats().RetiredPages)
	}
	check := func(d *DB) {
		t.Helper()
		if err := d.View(func(tx *Tx) error {
			if _, err := tx.Tree("doomed"); !errors.Is(err, ErrTreeNotFound) {
				return fmt.Errorf("dropped tree still resolves: %v", err)
			}
			keeper, err := tx.Tree("keeper")
			if err != nil {
				return err
			}
			if v, ok, _ := keeper.Get([]byte("k")); !ok || string(v) != "kept" {
				return fmt.Errorf("sibling damaged: %q %v", v, ok)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	check(db)
	// The dropped pages come back: churn and watch the file not grow.
	st0, _ := os.Stat(path)
	for i := 0; i < 8; i++ {
		if err := db.Update(func(tx *Tx) error {
			keeper, err := tx.Tree("keeper")
			if err != nil {
				return err
			}
			for j := 0; j < 100; j++ {
				if err := keeper.Put([]byte(fmt.Sprintf("re-%d-%d", i, j)), []byte("filled")); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	st1, _ := os.Stat(path)
	if st1.Size() > st0.Size() {
		t.Fatalf("writes after drop grew the file %d -> %d despite the freed pages", st0.Size(), st1.Size())
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db2, err := Open(path, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	check(db2)
}

// TestDropTreeRollback: a closure that drops a tree and then fails
// rolls the drop back completely — registry entry and content intact.
func TestDropTreeRollback(t *testing.T) {
	db, _ := openTemp(t, Options{})
	defer db.Close()
	if err := db.Update(func(tx *Tx) error {
		tr, err := tx.CreateTree("t", TreeConfig{})
		if err != nil {
			return err
		}
		for i := 0; i < 300; i++ {
			if err := tr.Put([]byte(fmt.Sprintf("k-%04d", i)), []byte(fmt.Sprintf("v-%d", i))); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	boom := errors.New("boom")
	if err := db.Update(func(tx *Tx) error {
		if err := tx.DropTree("t"); err != nil {
			return err
		}
		return boom
	}); !errors.Is(err, boom) {
		t.Fatalf("got %v, want boom", err)
	}
	if err := db.View(func(tx *Tx) error {
		tr, err := tx.Tree("t")
		if err != nil {
			return err
		}
		for i := 0; i < 300; i++ {
			k := fmt.Sprintf("k-%04d", i)
			if v, ok, _ := tr.Get([]byte(k)); !ok || string(v) != fmt.Sprintf("v-%d", i) {
				return fmt.Errorf("rolled-back drop lost %s: %q %v", k, v, ok)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// TestDropTreeHandleDies: a handle held across DropTree panics on use
// instead of resurrecting the tree through a stale root.
func TestDropTreeHandleDies(t *testing.T) {
	db, _ := openTemp(t, Options{})
	defer db.Close()
	if err := db.Update(func(tx *Tx) error {
		_, err := tx.CreateTree("t", TreeConfig{})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	err := db.Update(func(tx *Tx) error {
		h, err := tx.Tree("t")
		if err != nil {
			return err
		}
		if err := tx.DropTree("t"); err != nil {
			return err
		}
		defer func() {
			if recover() == nil {
				t.Error("stale handle use did not panic")
			}
		}()
		_, _, _ = h.Get([]byte("k"))
		return nil
	})
	if err == nil || err.Error() != "pando: update panicked" {
		// The panic escapes the closure through the recover-in-test;
		// the closure itself returns nil here because the deferred
		// recover swallowed it.
		_ = err
	}
}

// TestAnchoredMode: commits publish immediately for readers, an
// explicit Checkpoint succeeds, and a graceful close makes everything
// durable — the anchored contract at the public surface. (Crash-shaped
// loss bounds are pinned at the pager tier; the public Open has no
// fault injection yet.)
func TestAnchoredMode(t *testing.T) {
	db, path := openTemp(t, Options{Anchored: true})
	if err := db.Update(func(tx *Tx) error {
		tr, err := tx.CreateTree("t", TreeConfig{})
		if err != nil {
			return err
		}
		return tr.Put([]byte("a"), []byte("1"))
	}); err != nil {
		t.Fatal(err)
	}
	// Immediately visible to readers.
	if err := db.View(func(tx *Tx) error {
		tr, err := tx.Tree("t")
		if err != nil {
			return err
		}
		if v, ok, _ := tr.Get([]byte("a")); !ok || string(v) != "1" {
			return fmt.Errorf("unanchored commit invisible: %q %v", v, ok)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	if err := db.Update(func(tx *Tx) error {
		tr, err := tx.Tree("t")
		if err != nil {
			return err
		}
		return tr.Put([]byte("b"), []byte("2"))
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db2, err := Open(path, Options{Anchored: true})
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	if err := db2.View(func(tx *Tx) error {
		tr, err := tx.Tree("t")
		if err != nil {
			return err
		}
		for k, want := range map[string]string{"a": "1", "b": "2"} {
			if v, ok, _ := tr.Get([]byte(k)); !ok || string(v) != want {
				return fmt.Errorf("%s = %q,%v after graceful close", k, v, ok)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// TestBufferedTreePublic: a buffered tree through the public surface —
// writes, buffered reads, merged scans, deletes, reopen durability,
// and DropTree — against a map oracle.
func TestBufferedTreePublic(t *testing.T) {
	db, path := openTemp(t, Options{})
	oracle := map[string]string{}
	if err := db.Update(func(tx *Tx) error {
		tr, err := tx.CreateTree("buf", TreeConfig{Branch: BranchBuffered})
		if err != nil {
			return err
		}
		for i := 0; i < 3000; i++ {
			k, v := fmt.Sprintf("k/%06d", (i*7919)%20000), fmt.Sprintf("v%d", i)
			if err := tr.Put([]byte(k), []byte(v)); err != nil {
				return err
			}
			oracle[k] = v
		}
		for i := 0; i < 200; i++ {
			k := fmt.Sprintf("k/%06d", (i*7919)%20000)
			if _, err := tr.Delete([]byte(k)); err != nil {
				return err
			}
			delete(oracle, k)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	verify := func(d *DB) {
		t.Helper()
		if err := d.View(func(tx *Tx) error {
			tr, err := tx.Tree("buf")
			if err != nil {
				return err
			}
			for k, want := range oracle {
				v, ok, err := tr.Get([]byte(k))
				if err != nil || !ok || string(v) != want {
					return fmt.Errorf("%q = %q,%v,%v want %q", k, v, ok, err, want)
				}
			}
			// Merged scan agrees with the sorted oracle.
			keys := make([]string, 0, len(oracle))
			for k := range oracle {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			c := tr.Cursor()
			i := 0
			for ok := c.First(); ok; ok = c.Next() {
				if i >= len(keys) || string(c.Key()) != keys[i] {
					return fmt.Errorf("scan diverges at %d: %q", i, c.Key())
				}
				if v, err := c.Value(); err != nil || string(v) != oracle[keys[i]] {
					return fmt.Errorf("scan value at %q: %q %v", c.Key(), v, err)
				}
				i++
			}
			if c.Err() != nil || i != len(keys) {
				return fmt.Errorf("scan ended %d/%d: %v", i, len(keys), c.Err())
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	verify(db)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db2, err := Open(path, Options{})
	if err != nil {
		t.Fatal(err)
	}
	verify(db2)
	if err := db2.Update(func(tx *Tx) error {
		return tx.DropTree("buf")
	}); err != nil {
		t.Fatal(err)
	}
	if err := db2.View(func(tx *Tx) error {
		if _, err := tx.Tree("buf"); !errors.Is(err, ErrTreeNotFound) {
			return fmt.Errorf("dropped buffered tree still resolves: %v", err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := db2.Close(); err != nil {
		t.Fatal(err)
	}
}

// loadSource turns a sorted key slice and a value function into a Load
// source with the reuse-between-calls contract.
func loadSource(keys []string, val func(string) string) func() ([]byte, []byte, bool, error) {
	i := 0
	var kb, vb []byte
	return func() ([]byte, []byte, bool, error) {
		if i == len(keys) {
			return nil, nil, false, nil
		}
		kb = append(kb[:0], keys[i]...)
		vb = append(vb[:0], val(keys[i])...)
		i++
		return kb, vb, true, nil
	}
}

// TestLoadPublic: the bulk-load path end to end on the real pager —
// window-written pages commit, survive reopen with digests verified,
// coexist with put-built trees under one root swap, and a load over a
// populated tree replaces it. Large values ride extents through the
// window path too.
func TestLoadPublic(t *testing.T) {
	db, path := openTemp(t, Options{}) // checksums on by default
	keys := make([]string, 0, 20000)
	for i := 0; i < 20000; i++ {
		keys = append(keys, fmt.Sprintf("zone/%08d/A", i*3))
	}
	val := func(k string) string {
		if k == "zone/00000300/A" {
			return string(bytes.Repeat([]byte{0x5a}, 200<<10)) // a windowed extent
		}
		return "rdata-" + k
	}
	if err := db.Update(func(tx *Tx) error {
		zone, err := tx.CreateTree("zone", TreeConfig{})
		if err != nil {
			return err
		}
		if err := zone.Load(loadSource(keys, val)); err != nil {
			return err
		}
		other, err := tx.CreateTree("other", TreeConfig{})
		if err != nil {
			return err
		}
		return other.Put([]byte("k"), []byte("v"))
	}); err != nil {
		t.Fatal(err)
	}
	verify := func(d *DB, keys []string, val func(string) string) {
		t.Helper()
		if err := d.View(func(tx *Tx) error {
			zone, err := tx.Tree("zone")
			if err != nil {
				return err
			}
			c := zone.Cursor()
			i := 0
			for ok := c.First(); ok; ok = c.Next() {
				if i >= len(keys) || string(c.Key()) != keys[i] {
					return fmt.Errorf("scan diverges at %d: %q", i, c.Key())
				}
				v, err := c.Value()
				if err != nil || string(v) != val(keys[i]) {
					return fmt.Errorf("value at %q: len %d err %v", c.Key(), len(v), err)
				}
				i++
			}
			if c.Err() != nil || i != len(keys) {
				return fmt.Errorf("scan ended %d/%d: %v", i, len(keys), c.Err())
			}
			for _, k := range []string{keys[0], keys[len(keys)/2], keys[len(keys)-1]} {
				if v, ok, err := zone.Get([]byte(k)); err != nil || !ok || string(v) != val(k) {
					return fmt.Errorf("Get(%q): ok=%v err=%v", k, ok, err)
				}
			}
			if _, ok, err := zone.Get([]byte("zone/00000001/A")); err != nil || ok {
				return fmt.Errorf("absent probe: ok=%v err=%v", ok, err)
			}
			other, err := tx.Tree("other")
			if err != nil {
				return err
			}
			if v, ok, _ := other.Get([]byte("k")); !ok || string(v) != "v" {
				return fmt.Errorf("sibling tree lost")
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	verify(db, keys, val)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db2, err := Open(path, Options{})
	if err != nil {
		t.Fatal(err)
	}
	verify(db2, keys, val)

	// Replace wholesale: a smaller load over the populated tree.
	keys2 := keys[:5000]
	val2 := func(k string) string { return "v2-" + k }
	if err := db2.Update(func(tx *Tx) error {
		zone, err := tx.Tree("zone")
		if err != nil {
			return err
		}
		return zone.Load(loadSource(keys2, val2))
	}); err != nil {
		t.Fatal(err)
	}
	verify(db2, keys2, val2)
	if db2.Stats().RetiredPages == 0 {
		t.Fatal("replacing load retired nothing")
	}
	// The old pages come back through reuse: a further load must serve
	// some of its runs from the retired-page log.
	reusedBefore := db2.Stats().ReusedPages
	if err := db2.Update(func(tx *Tx) error {
		zone, err := tx.Tree("zone")
		if err != nil {
			return err
		}
		return zone.Load(loadSource(keys2, val2))
	}); err != nil {
		t.Fatal(err)
	}
	if got := db2.Stats().ReusedPages - reusedBefore; got < 32 {
		t.Fatalf("re-load reused %d pages, want at least one run", got)
	}
	verify(db2, keys2, val2)
	db2.Close()
}

// TestLoadReadOnlyPublic: Load through a read transaction is refused
// with ErrReadOnly and the transaction stays usable.
func TestLoadReadOnlyPublic(t *testing.T) {
	db, _ := openTemp(t, Options{})
	if err := db.Update(func(tx *Tx) error {
		tr, err := tx.CreateTree("t", TreeConfig{})
		if err != nil {
			return err
		}
		return tr.Put([]byte("a"), []byte("1"))
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.View(func(tx *Tx) error {
		tr, err := tx.Tree("t")
		if err != nil {
			return err
		}
		if err := tr.Load(loadSource([]string{"x"}, func(string) string { return "v" })); !errors.Is(err, ErrReadOnly) {
			return fmt.Errorf("read-view Load: %v, want ErrReadOnly", err)
		}
		// The refusal must not poison the view.
		if v, ok, err := tr.Get([]byte("a")); err != nil || !ok || string(v) != "1" {
			return fmt.Errorf("view unusable after refused Load: %q %v %v", v, ok, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	db.Close()
}

// TestLoadUnsortedRollsBack: an unsorted source fails the transaction
// and leaves the prior state intact.
func TestLoadUnsortedRollsBack(t *testing.T) {
	db, _ := openTemp(t, Options{})
	if err := db.Update(func(tx *Tx) error {
		tr, err := tx.CreateTree("t", TreeConfig{})
		if err != nil {
			return err
		}
		return tr.Put([]byte("a"), []byte("1"))
	}); err != nil {
		t.Fatal(err)
	}
	err := db.Update(func(tx *Tx) error {
		tr, err := tx.Tree("t")
		if err != nil {
			return err
		}
		return tr.Load(loadSource([]string{"b", "a"}, func(string) string { return "x" }))
	})
	if !errors.Is(err, ErrUnsorted) {
		t.Fatalf("err %v, want ErrUnsorted", err)
	}
	if err := db.View(func(tx *Tx) error {
		tr, err := tx.Tree("t")
		if err != nil {
			return err
		}
		if v, ok, _ := tr.Get([]byte("a")); !ok || string(v) != "1" {
			return fmt.Errorf("prior state lost after failed load")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	db.Close()
}

// TestDeleteRangePublic: the range delete end to end on the real
// pager — a prefix purge retires pages that come back through reuse,
// the surviving contents match after reopen, and a read view refuses.
func TestDeleteRangePublic(t *testing.T) {
	db, path := openTemp(t, Options{})
	keys := make([]string, 0, 30000)
	for i := 0; i < 30000; i++ {
		keys = append(keys, fmt.Sprintf("zone%02d/%06d", i%10, i))
	}
	sort.Strings(keys)
	if err := db.Update(func(tx *Tx) error {
		tr, err := tx.CreateTree("z", TreeConfig{})
		if err != nil {
			return err
		}
		return tr.Load(loadSource(keys, func(k string) string { return "v-" + k }))
	}); err != nil {
		t.Fatal(err)
	}
	retiredBefore := db.Stats().RetiredPages
	if err := db.Update(func(tx *Tx) error {
		tr, err := tx.Tree("z")
		if err != nil {
			return err
		}
		return tr.DeleteRange([]byte("zone03/"), []byte("zone04/"))
	}); err != nil {
		t.Fatal(err)
	}
	if db.Stats().RetiredPages == retiredBefore {
		t.Fatal("prefix purge retired nothing")
	}
	if err := db.View(func(tx *Tx) error {
		tr, err := tx.Tree("z")
		if err != nil {
			return err
		}
		if _, ok, _ := tr.Get([]byte("zone03/000003")); ok {
			return fmt.Errorf("purged key visible")
		}
		if err := tr.DeleteRange(nil, nil); !errors.Is(err, ErrReadOnly) {
			return fmt.Errorf("read-view DeleteRange: %v", err)
		}
		if v, ok, _ := tr.Get([]byte("zone04/000004")); !ok || string(v) != "v-zone04/000004" {
			return fmt.Errorf("survivor wrong: %q %v", v, ok)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db2, err := Open(path, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	if err := db2.View(func(tx *Tx) error {
		tr, err := tx.Tree("z")
		if err != nil {
			return err
		}
		c := tr.Cursor()
		n := 0
		for ok := c.SeekGE([]byte("zone03/")); ok; ok = c.Next() {
			if !bytes.HasPrefix(c.Key(), []byte("zone03/")) {
				break
			}
			n++
		}
		if n != 0 || c.Err() != nil {
			return fmt.Errorf("%d purged keys visible after reopen (%v)", n, c.Err())
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
