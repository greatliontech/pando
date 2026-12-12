package pando

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/greatliontech/pando/internal/file"
	"github.com/greatliontech/pando/internal/node"
	"github.com/greatliontech/pando/internal/pager"
	"github.com/greatliontech/pando/internal/tree"
)

func openTemp(t *testing.T, opt Options) (*DB, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "db.pando")
	db, err := Create(path, opt, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db, path
}

// TestReopenDurability: a multi-tree commit survives close and reopen —
// the batch's trees publish under one root swap and recovery finds all
// of them.
func TestReopenDurability(t *testing.T) {
	db, path := openTemp(t, Options{})
	err := db.Update(context.Background(), func(tx *Tx) error {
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
	if err := db.Update(context.Background(), func(tx *Tx) error {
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

	db2, err := openOrCreate(path, Options{})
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
	if err := db.Update(context.Background(), func(tx *Tx) error {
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
				if err := db.Update(context.Background(), func(tx *Tx) error {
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
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.CreateTree("t", TreeConfig{})
		if err != nil {
			return err
		}
		return tr.Put([]byte("stable"), []byte("before"))
	}); err != nil {
		t.Fatal(err)
	}
	boom := errors.New("boom")
	err := db.Update(context.Background(), func(tx *Tx) error {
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
	if err := db.Update(context.Background(), func(tx *Tx) error {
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
	if err := db.Update(context.Background(), func(tx *Tx) error {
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
		_ = db.Update(context.Background(), func(tx *Tx) error {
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
	if err := db.Update(context.Background(), func(tx *Tx) error {
		_, err := tx.CreateTree("t", TreeConfig{})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Update(context.Background(), func(tx *Tx) error {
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
	if err := db.Update(context.Background(), func(tx *Tx) error { return nil }); !errors.Is(err, ErrClosed) {
		t.Fatalf("update after close: %v", err)
	}
}

// TestPublicCursor drives the cursor through the public surface: full
// scan against sorted inserts, a prefix scan bounded by PrefixEnd, and
// version collapse on a suffix tree.
func TestPublicCursor(t *testing.T) {
	db, _ := openTemp(t, Options{})
	defer db.Close()
	if err := db.Update(context.Background(), func(tx *Tx) error {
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
	var committed atomic.Pointer[pager.Snap]
	committed.Store(s1)
	// Stable state: one load, pin sticks.
	got, gotStripe := pinSnap(&committed)
	if got != s1 {
		t.Fatal("stable pin returned wrong snap")
	}
	if s1.Refs() != 1 {
		t.Fatalf("stable pin left %d refs, want 1", s1.Refs())
	}
	s1.Release(gotStripe)
	if s1.Refs() != 0 {
		t.Fatalf("releasing the returned stripe left %d refs", s1.Refs())
	}
	// A publication between pin and revalidation: the protocol must
	// drop the stale pin and land on the newer state.
	pinSnapWith := func(committed *atomic.Pointer[pager.Snap], hook func()) (*pager.Snap, int) {
		s := committed.Load()
		for {
			stripe := s.Acquire()
			hook()
			s2 := committed.Load()
			if s2 == s {
				return s, stripe
			}
			s.Release(stripe)
			s = s2
		}
	}
	published := false
	got, _ = pinSnapWith(&committed, func() {
		if !published {
			published = true
			committed.Store(s2)
		}
	})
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
	if err := db.Update(context.Background(), func(tx *Tx) error {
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
		if err := db.Update(context.Background(), func(tx *Tx) error {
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
	if db.Stats().RetiredUnits == 0 {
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
	if err := db.Update(context.Background(), func(tx *Tx) error {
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
		if err := db.Update(context.Background(), func(tx *Tx) error {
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
	reusedAtPin := db.Stats().ReusedUnits
	// Churn: overwrite and delete everything, repeatedly — plenty of
	// retirement and reuse while the View stays pinned.
	for round := 0; round < 12; round++ {
		if err := db.Update(context.Background(), func(tx *Tx) error {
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
	if got := db.Stats().ReusedUnits; got == reusedAtPin {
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
	if err := db.Update(context.Background(), func(tx *Tx) error {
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
	retiredBefore := db.Stats().RetiredUnits
	if err := db.Update(context.Background(), func(tx *Tx) error {
		return tx.DropTree("doomed")
	}); err != nil {
		t.Fatal(err)
	}
	// The tree is compact (prefix compression): a handful of leaves, a
	// branch, and the 4-page extent run — but the drop must account all
	// of it, extent included.
	if db.Stats().RetiredUnits < retiredBefore+6 {
		t.Fatalf("drop retired too little: %d -> %d", retiredBefore, db.Stats().RetiredUnits)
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
		if err := db.Update(context.Background(), func(tx *Tx) error {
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
	db2, err := openOrCreate(path, Options{})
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
	if err := db.Update(context.Background(), func(tx *Tx) error {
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
	if err := db.Update(context.Background(), func(tx *Tx) error {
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
	if err := db.Update(context.Background(), func(tx *Tx) error {
		_, err := tx.CreateTree("t", TreeConfig{})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	err := db.Update(context.Background(), func(tx *Tx) error {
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
// loss bounds are pinned at the pager tier; root-tier fault paths ride
// the unexported Options.vfs seam.)
func TestAnchoredMode(t *testing.T) {
	db, path := openTemp(t, Options{Anchored: true})
	if err := db.Update(context.Background(), func(tx *Tx) error {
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
	if err := db.Checkpoint(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := db.Update(context.Background(), func(tx *Tx) error {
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
	db2, err := openOrCreate(path, Options{Anchored: true})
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
	if err := db.Update(context.Background(), func(tx *Tx) error {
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
	db2, err := openOrCreate(path, Options{})
	if err != nil {
		t.Fatal(err)
	}
	verify(db2)
	if err := db2.Update(context.Background(), func(tx *Tx) error {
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
	if err := db.Update(context.Background(), func(tx *Tx) error {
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
	db2, err := openOrCreate(path, Options{})
	if err != nil {
		t.Fatal(err)
	}
	verify(db2, keys, val)

	// Replace wholesale: a smaller load over the populated tree.
	keys2 := keys[:5000]
	val2 := func(k string) string { return "v2-" + k }
	if err := db2.Update(context.Background(), func(tx *Tx) error {
		zone, err := tx.Tree("zone")
		if err != nil {
			return err
		}
		return zone.Load(loadSource(keys2, val2))
	}); err != nil {
		t.Fatal(err)
	}
	verify(db2, keys2, val2)
	if db2.Stats().RetiredUnits == 0 {
		t.Fatal("replacing load retired nothing")
	}
	// The old pages come back through reuse: a further load must serve
	// some of its runs from the retired-page log.
	reusedBefore := db2.Stats().ReusedUnits
	if err := db2.Update(context.Background(), func(tx *Tx) error {
		zone, err := tx.Tree("zone")
		if err != nil {
			return err
		}
		return zone.Load(loadSource(keys2, val2))
	}); err != nil {
		t.Fatal(err)
	}
	if got := db2.Stats().ReusedUnits - reusedBefore; got < 32 {
		t.Fatalf("re-load reused %d pages, want at least one run", got)
	}
	verify(db2, keys2, val2)
	db2.Close()
}

// TestLoadReadOnlyPublic: Load through a read transaction is refused
// with ErrReadOnly and the transaction stays usable.
func TestLoadReadOnlyPublic(t *testing.T) {
	db, _ := openTemp(t, Options{})
	if err := db.Update(context.Background(), func(tx *Tx) error {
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
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.CreateTree("t", TreeConfig{})
		if err != nil {
			return err
		}
		return tr.Put([]byte("a"), []byte("1"))
	}); err != nil {
		t.Fatal(err)
	}
	err := db.Update(context.Background(), func(tx *Tx) error {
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
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.CreateTree("z", TreeConfig{})
		if err != nil {
			return err
		}
		return tr.Load(loadSource(keys, func(k string) string { return "v-" + k }))
	}); err != nil {
		t.Fatal(err)
	}
	retiredBefore := db.Stats().RetiredUnits
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.Tree("z")
		if err != nil {
			return err
		}
		return tr.DeleteRange([]byte("zone03/"), []byte("zone04/"))
	}); err != nil {
		t.Fatal(err)
	}
	if db.Stats().RetiredUnits == retiredBefore {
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
	db2, err := openOrCreate(path, Options{})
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

// TestScopedParallelDifferential: the same closure population applied
// through blocking serial Updates and through concurrently submitted
// scoped updates (which batch and apply in parallel) produces
// identical tree contents — the serial engine as the parallel apply's
// differential oracle. Closures write disjoint key sets so every
// arrival order is equivalent.
func TestScopedParallelDifferential(t *testing.T) {
	const trees, closures, keysPer = 6, 120, 25
	type op struct {
		tree string
		keys []string
	}
	ops := make([]op, closures)
	for i := range ops {
		tr := fmt.Sprintf("t%02d", i%trees)
		o := op{tree: tr}
		for k := 0; k < keysPer; k++ {
			o.keys = append(o.keys, fmt.Sprintf("c%03d/k%03d", i, k))
		}
		ops[i] = o
	}
	apply := func(tx *Tx, o op) error {
		tr, err := tx.Tree(o.tree)
		if err != nil {
			return err
		}
		for _, k := range o.keys {
			if err := tr.Put([]byte(k), []byte("v-"+k)); err != nil {
				return err
			}
		}
		return nil
	}
	setup := func(db *DB) {
		if err := db.Update(context.Background(), func(tx *Tx) error {
			for i := 0; i < trees; i++ {
				if _, err := tx.CreateTree(fmt.Sprintf("t%02d", i), TreeConfig{}); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	// Serial reference.
	ref, _ := openTemp(t, Options{})
	setup(ref)
	for _, o := range ops {
		o := o
		if err := ref.Update(context.Background(), func(tx *Tx) error { return apply(tx, o) }); err != nil {
			t.Fatal(err)
		}
	}
	// Parallel: concurrent scoped submissions batch arbitrarily.
	par, _ := openTemp(t, Options{})
	setup(par)
	var wg sync.WaitGroup
	errs := make([]error, len(ops))
	for i, o := range ops {
		wg.Add(1)
		go func(i int, o op) {
			defer wg.Done()
			errs[i] = par.UpdateScoped(context.Background(), []string{o.tree}, func(tx *Tx) error { return apply(tx, o) })
		}(i, o)
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatalf("scoped update %d: %v", i, err)
		}
	}
	// Content equality per tree.
	for i := 0; i < trees; i++ {
		name := fmt.Sprintf("t%02d", i)
		var want, got []string
		collect := func(db *DB, out *[]string) error {
			return db.View(func(tx *Tx) error {
				tr, err := tx.Tree(name)
				if err != nil {
					return err
				}
				c := tr.Cursor()
				for ok := c.First(); ok; ok = c.Next() {
					v, err := c.Value()
					if err != nil {
						return err
					}
					*out = append(*out, string(c.Key())+"="+string(v))
				}
				return c.Err()
			})
		}
		if err := collect(ref, &want); err != nil {
			t.Fatal(err)
		}
		if err := collect(par, &got); err != nil {
			t.Fatal(err)
		}
		if len(want) != len(got) {
			t.Fatalf("tree %s: %d entries parallel vs %d serial", name, len(got), len(want))
		}
		for j := range want {
			if want[j] != got[j] {
				t.Fatalf("tree %s diverges at %d: %q vs %q", name, j, got[j], want[j])
			}
		}
	}
	ref.Close()
	par.Close()
}

// incrCounter returns a closure incrementing the "n" key of the named
// counter tree — the RMW shape the order-witness tests share.
func incrCounter(name string) func(*Tx) error {
	return func(tx *Tx) error {
		tr, err := tx.Tree(name)
		if err != nil {
			return err
		}
		v, _, err := tr.Get([]byte("n"))
		if err != nil {
			return err
		}
		var n int
		fmt.Sscanf(string(v), "%d", &n)
		return tr.Put([]byte("n"), []byte(fmt.Sprintf("%d", n+1)))
	}
}

// TestScopedOrderWitness: closures with INTERSECTING scopes keep their
// arrival order — a read-modify-write counter incremented by many
// concurrent scoped updates never loses an increment, which only
// holds if same-scope closures serialize.
func TestScopedOrderWitness(t *testing.T) {
	db, _ := openTemp(t, Options{})
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.CreateTree("ctr", TreeConfig{})
		if err != nil {
			return err
		}
		return tr.Put([]byte("n"), []byte("0"))
	}); err != nil {
		t.Fatal(err)
	}
	const workers = 40
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := db.UpdateScoped(context.Background(), []string{"ctr"}, incrCounter("ctr")); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	if err := db.View(func(tx *Tx) error {
		tr, err := tx.Tree("ctr")
		if err != nil {
			return err
		}
		v, _, err := tr.Get([]byte("n"))
		if err != nil {
			return err
		}
		if string(v) != fmt.Sprintf("%d", workers) {
			return fmt.Errorf("counter %s after %d ordered increments", v, workers)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	db.Close()
}

// TestScopedRegistryIsAReader pins a worker group's registry shape:
// the group transaction's registry is a reader over the committed
// root, so a registry mutation that escaped the intent path — a
// dropped guard, a direct write — is refused by the tree's own
// read-only guard instead of landing under a worker root that is
// never published; the committed registry is untouched after the
// attempts. Groups form only when concurrent scoped updates with
// disjoint scopes share a batch, so the closures race in rounds
// until one runs grouped (the serial fallback's registry is a writer
// by design: nothing is deferred there).
func TestScopedRegistryIsAReader(t *testing.T) {
	db, _ := openTemp(t, Options{})
	const trees = 8
	if err := db.Update(context.Background(), func(tx *Tx) error {
		for i := 0; i < trees; i++ {
			if _, err := tx.CreateTree(fmt.Sprintf("t%d", i), TreeConfig{}); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	var grouped, refused atomic.Int64
	var escaped atomic.Value // the first unexpected outcome of a direct write
	for round := 0; round < 200 && grouped.Load() == 0; round++ {
		var wg sync.WaitGroup
		for i := 0; i < trees; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				name := fmt.Sprintf("t%d", i)
				err := db.UpdateScoped(context.Background(), []string{name}, func(tx *Tx) error {
					if tx.deferRegistry {
						grouped.Add(1)
						if err := tx.reg().Put([]byte("escaped"), []byte("x")); errors.Is(err, tree.ErrReadOnly) {
							refused.Add(1)
						} else {
							escaped.CompareAndSwap(nil, fmt.Sprintf("direct registry write in a grouped closure: %v", err))
						}
					}
					tr, err := tx.Tree(name)
					if err != nil {
						return err
					}
					return tr.Put([]byte(fmt.Sprintf("r%d", round)), []byte("v"))
				})
				if err != nil {
					escaped.CompareAndSwap(nil, fmt.Sprintf("scoped update failed: %v", err))
				}
			}(i)
		}
		wg.Wait()
	}
	if msg := escaped.Load(); msg != nil {
		t.Fatal(msg)
	}
	if grouped.Load() == 0 {
		t.Fatal("premise: no scoped closure ran in a worker group in 200 rounds")
	}
	if refused.Load() != grouped.Load() {
		t.Fatalf("%d grouped closures, %d refused", grouped.Load(), refused.Load())
	}
	if err := db.View(func(tx *Tx) error {
		if _, ok, err := tx.reg().Get([]byte("escaped")); err != nil || ok {
			return fmt.Errorf("the escaped registry key is visible: ok=%v err=%v", ok, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// TestScopedRefusalAndIsolation: an out-of-scope write is refused with
// ErrOutOfScope and does not poison the closure's other work; a
// failing closure in one group leaves sibling groups' effects
// untouched; a panicking scoped closure resurfaces at its caller with
// its effects rolled back while the concurrent group publishes.
func TestScopedRefusalAndIsolation(t *testing.T) {
	db, _ := openTemp(t, Options{})
	if err := db.Update(context.Background(), func(tx *Tx) error {
		for _, n := range []string{"a", "b"} {
			if _, err := tx.CreateTree(n, TreeConfig{}); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	// Refusal without poison.
	if err := db.UpdateScoped(context.Background(), []string{"a"}, func(tx *Tx) error {
		ta, err := tx.Tree("a")
		if err != nil {
			return err
		}
		tb, err := tx.Tree("b") // reading is fine
		if err != nil {
			return err
		}
		// The rendered refusals are public API surface: each entry
		// point hands the shared gate its verb and the tree's name —
		// pin the exact string every one of the six sites renders.
		if err := tb.Put([]byte("x"), []byte("v")); !errors.Is(err, ErrOutOfScope) || !strings.HasSuffix(err.Error(), `write "b"`) {
			return fmt.Errorf("out-of-scope write: %v", err)
		}
		if err := tb.Load(func() ([]byte, []byte, bool, error) { return nil, nil, false, nil }); !errors.Is(err, ErrOutOfScope) || !strings.HasSuffix(err.Error(), `write "b"`) {
			return fmt.Errorf("out-of-scope load: %v", err)
		}
		if err := tb.DeleteRange(nil, nil); !errors.Is(err, ErrOutOfScope) || !strings.HasSuffix(err.Error(), `write "b"`) {
			return fmt.Errorf("out-of-scope delete-range: %v", err)
		}
		if _, err := tb.Delete([]byte("x")); !errors.Is(err, ErrOutOfScope) || !strings.HasSuffix(err.Error(), `write "b"`) {
			return fmt.Errorf("out-of-scope delete: %v", err)
		}
		if _, err := tx.CreateTree("c", TreeConfig{}); !errors.Is(err, ErrOutOfScope) || !strings.HasSuffix(err.Error(), `create "c"`) {
			return fmt.Errorf("out-of-scope create: %v", err)
		}
		if err := tx.DropTree("b"); !errors.Is(err, ErrOutOfScope) || !strings.HasSuffix(err.Error(), `drop "b"`) {
			return fmt.Errorf("out-of-scope drop: %v", err)
		}
		return ta.Put([]byte("ok"), []byte("1"))
	}); err != nil {
		t.Fatal(err)
	}
	// Concurrent groups: one fails, one panics, one succeeds.
	var wg sync.WaitGroup
	var failErr, okErr error
	panicked := make(chan any, 1)
	wg.Add(3)
	go func() {
		defer wg.Done()
		failErr = db.UpdateScoped(context.Background(), []string{"a"}, func(tx *Tx) error {
			tr, _ := tx.Tree("a")
			_ = tr.Put([]byte("doomed"), []byte("x"))
			return fmt.Errorf("boom")
		})
	}()
	go func() {
		defer wg.Done()
		defer func() { panicked <- recover() }()
		_ = db.UpdateScoped(context.Background(), []string{"b"}, func(tx *Tx) error {
			tr, _ := tx.Tree("b")
			_ = tr.Put([]byte("doomed2"), []byte("x"))
			panic("kaboom")
		})
	}()
	go func() {
		defer wg.Done()
		okErr = db.UpdateScoped(context.Background(), []string{"a"}, func(tx *Tx) error {
			tr, err := tx.Tree("a")
			if err != nil {
				return err
			}
			return tr.Put([]byte("kept"), []byte("v"))
		})
	}()
	wg.Wait()
	if failErr == nil || okErr != nil {
		t.Fatalf("failErr=%v okErr=%v", failErr, okErr)
	}
	if p := <-panicked; p == nil {
		t.Fatal("panic did not resurface")
	}
	if err := db.View(func(tx *Tx) error {
		ta, _ := tx.Tree("a")
		tb, _ := tx.Tree("b")
		if _, ok, _ := ta.Get([]byte("doomed")); ok {
			return fmt.Errorf("failed closure's write visible")
		}
		if _, ok, _ := tb.Get([]byte("doomed2")); ok {
			return fmt.Errorf("panicked closure's write visible")
		}
		if _, ok, _ := ta.Get([]byte("kept")); !ok {
			return fmt.Errorf("sibling's write lost")
		}
		if _, ok, _ := ta.Get([]byte("ok")); !ok {
			return fmt.Errorf("refusal poisoned the closure's own work")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	db.Close()
}

// TestScopedCreateDropIntents: trees created and dropped inside scoped
// closures register through the leader's replay — visible after the
// batch, durable after reopen, and an empty created tree registers
// too.
func TestScopedCreateDropIntents(t *testing.T) {
	db, path := openTemp(t, Options{})
	var wg sync.WaitGroup
	errs := make([]error, 3)
	for i := 0; i < 3; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			name := fmt.Sprintf("zone%d", i)
			errs[i] = db.UpdateScoped(context.Background(), []string{name}, func(tx *Tx) error {
				tr, err := tx.CreateTree(name, TreeConfig{})
				if err != nil {
					return err
				}
				if i == 2 {
					return nil // created empty: must still register
				}
				return tr.Put([]byte("k"), []byte(fmt.Sprintf("v%d", i)))
			})
		}(i)
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatalf("create %d: %v", i, err)
		}
	}
	if err := db.UpdateScoped(context.Background(), []string{"zone1"}, func(tx *Tx) error {
		if err := tx.DropTree("zone1"); err != nil {
			return err
		}
		if _, err := tx.Tree("zone1"); !errors.Is(err, ErrTreeNotFound) {
			return fmt.Errorf("dropped tree still resolvable: %v", err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	db.Close()
	db2, err := openOrCreate(path, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	if err := db2.View(func(tx *Tx) error {
		if tr, err := tx.Tree("zone0"); err != nil {
			return err
		} else if v, ok, _ := tr.Get([]byte("k")); !ok || string(v) != "v0" {
			return fmt.Errorf("zone0 content wrong")
		}
		if _, err := tx.Tree("zone2"); err != nil {
			return fmt.Errorf("empty created tree lost: %v", err)
		}
		if _, err := tx.Tree("zone1"); !errors.Is(err, ErrTreeNotFound) {
			return fmt.Errorf("dropped tree survived reopen: %v", err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// TestScopedMixedWithUnscoped: a batch holding any unscoped update
// runs fully serial — the unscoped closure is ordered against
// everything, so a shared counter incremented by a mix of scoped and
// unscoped closures never loses an increment.
func TestScopedMixedWithUnscoped(t *testing.T) {
	db, _ := openTemp(t, Options{})
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.CreateTree("ctr", TreeConfig{})
		if err != nil {
			return err
		}
		return tr.Put([]byte("n"), []byte("0"))
	}); err != nil {
		t.Fatal(err)
	}
	incr := incrCounter("ctr")
	// A second counter tree so scoped closures CAN partition into two
	// groups — the unscoped closures write both trees, so a batch
	// holding one must serialize whole or lose increments.
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.CreateTree("ctr2", TreeConfig{})
		if err != nil {
			return err
		}
		return tr.Put([]byte("n"), []byte("0"))
	}); err != nil {
		t.Fatal(err)
	}
	incr2 := incrCounter("ctr2")
	const workers = 30
	var wg sync.WaitGroup
	want1, want2 := 0, 0
	for i := 0; i < workers; i++ {
		wg.Add(1)
		switch i % 3 {
		case 0: // unscoped, writes BOTH counters
			want1++
			want2++
			go func() {
				defer wg.Done()
				if err := db.Update(context.Background(), func(tx *Tx) error {
					if err := incr(tx); err != nil {
						return err
					}
					return incr2(tx)
				}); err != nil {
					t.Error(err)
				}
			}()
		case 1:
			want1++
			go func() {
				defer wg.Done()
				if err := db.UpdateScoped(context.Background(), []string{"ctr"}, incr); err != nil {
					t.Error(err)
				}
			}()
		case 2:
			want2++
			go func() {
				defer wg.Done()
				if err := db.UpdateScoped(context.Background(), []string{"ctr2"}, incr2); err != nil {
					t.Error(err)
				}
			}()
		}
	}
	wg.Wait()
	if err := db.View(func(tx *Tx) error {
		t1, _ := tx.Tree("ctr")
		v1, _, _ := t1.Get([]byte("n"))
		t2, _ := tx.Tree("ctr2")
		v2, _, _ := t2.Get([]byte("n"))
		if string(v1) != fmt.Sprintf("%d", want1) || string(v2) != fmt.Sprintf("%d", want2) {
			return fmt.Errorf("counters %s/%s after %d/%d mixed increments", v1, v2, want1, want2)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	db.Close()
}

// TestScopedFailureRetiresShardPages: a failed scoped closure's shard
// allocations retire (published with the surviving sibling's commit),
// never leak. Retries until the batch actually partitions — the
// witness is only meaningful on the parallel path.
func TestScopedFailureRetiresShardPages(t *testing.T) {
	db, _ := openTemp(t, Options{})
	defer db.Close()
	if err := db.Update(context.Background(), func(tx *Tx) error {
		for _, n := range []string{"a", "b"} {
			if _, err := tx.CreateTree(n, TreeConfig{}); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	before := db.Stats().RetiredUnits
	if !runCoScoped(t, db, []func() error{
		func() error {
			err := db.UpdateScoped(context.Background(), []string{"a"}, func(tx *Tx) error {
				tr, err := tx.Tree("a")
				if err != nil {
					return err
				}
				big := bytes.Repeat([]byte{0xAB}, 4096*20) // ~20 extent pages
				for i := 0; i < 5; i++ {
					if err := tr.Put([]byte(fmt.Sprintf("k%d", i)), big); err != nil {
						return err
					}
				}
				return fmt.Errorf("deliberate failure after allocating")
			})
			if err == nil {
				return fmt.Errorf("the failing closure succeeded")
			}
			return nil
		},
		func() error {
			return db.UpdateScoped(context.Background(), []string{"b"}, func(tx *Tx) error {
				tr, err := tx.Tree("b")
				if err != nil {
					return err
				}
				return tr.Put([]byte("x"), []byte("v"))
			})
		},
	}) {
		t.Fatal("scoped updates did not partition")
	}
	// The failed closure allocated >=100 pages; rollback converts
	// them to retires, published with the sibling's commit.
	if got := db.Stats().RetiredUnits - before; got < 100 {
		t.Fatalf("failed scoped closure retired %d pages, want >= 100 (rolled-back shard allocations must retire, not leak)", got)
	}
}

// runCoBatched queues fns behind a stalled committer one at a time,
// waiting until each enters db.writeq before starting the next so all
// fns land in a single batch in exact arrival order.
func runCoBatched(t *testing.T, db *DB, fns []func() error) {
	t.Helper()
	if len(fns) > cap(db.writeq) {
		t.Fatalf("runCoBatched: %d closures exceeds writeq capacity %d", len(fns), cap(db.writeq))
	}
	batches := db.Stats().Batches
	release, stalled := stallCommitter(db)
	defer func() {
		release()
		<-stalled
	}()
	var wg sync.WaitGroup
	wg.Add(len(fns))
	for i, fn := range fns {
		go func(fn func() error) {
			defer wg.Done()
			if err := fn(); err != nil {
				t.Error(err)
			}
		}(fn)
		deadline := time.Now().Add(5 * time.Second)
		for len(db.writeq) < i+1 {
			if time.Now().After(deadline) {
				t.Fatalf("runCoBatched: timed out waiting for closure %d/%d to enter writeq (len=%d)", i+1, len(fns), len(db.writeq))
			}
			runtime.Gosched()
		}
	}
	release()
	<-stalled
	wg.Wait()
	if got := db.Stats().Batches - batches; got != 2 {
		t.Fatalf("runCoBatched: expected 2 batches (1 stall + 1 co-batched), got %d", got)
	}
}

// runCoScoped queues the given scoped updates so they land in one
// batch in exact arrival order via runCoBatched, returning true when
// the batch partitioned into parallel worker groups.
func runCoScoped(t *testing.T, db *DB, fns []func() error) bool {
	t.Helper()
	pb := db.Stats().ParallelBatches
	runCoBatched(t, db, fns)
	return db.Stats().ParallelBatches > pb
}

// TestScopedFailedDropRollsBack: a scoped closure that drops a tree
// and then fails must leave no trace — the drop intent is closure
// state and dies with the rollback. Parallel shape: the failed drop
// must not reach the leader's registry replay (committed tree loss).
// Serial shape: a later update in the same batch must still see the
// tree (no false not-found from a stale drop record).
func TestScopedFailedDropRollsBack(t *testing.T) {
	t.Run("parallel", func(t *testing.T) {
		db, _ := openTemp(t, Options{})
		defer db.Close()
		if err := db.Update(context.Background(), func(tx *Tx) error {
			for _, n := range []string{"a", "b"} {
				tr, err := tx.CreateTree(n, TreeConfig{})
				if err != nil {
					return err
				}
				if err := tr.Put([]byte("k"), []byte(n)); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if !runCoScoped(t, db, []func() error{
			func() error {
				err := db.UpdateScoped(context.Background(), []string{"a"}, func(tx *Tx) error {
					if err := tx.DropTree("a"); err != nil {
						return err
					}
					return fmt.Errorf("deliberate failure after drop")
				})
				if err == nil {
					return fmt.Errorf("failing closure succeeded")
				}
				return nil
			},
			func() error {
				return db.UpdateScoped(context.Background(), []string{"b"}, func(tx *Tx) error {
					tr, err := tx.Tree("b")
					if err != nil {
						return err
					}
					return tr.Put([]byte("k2"), []byte("v2"))
				})
			},
		}) {
			t.Fatal("scoped updates did not partition")
		}
		if err := db.View(func(tx *Tx) error {
			tr, err := tx.Tree("a")
			if err != nil {
				return fmt.Errorf("tree lost to a rolled-back drop: %w", err)
			}
			v, ok, err := tr.Get([]byte("k"))
			if err != nil || !ok || string(v) != "a" {
				return fmt.Errorf("tree content lost: %v %v %q", err, ok, v)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("serial", func(t *testing.T) {
		db, _ := openTemp(t, Options{})
		defer db.Close()
		if err := db.Update(context.Background(), func(tx *Tx) error {
			_, err := tx.CreateTree("a", TreeConfig{})
			return err
		}); err != nil {
			t.Fatal(err)
		}
		var readErr error
		runCoBatched(t, db, []func() error{
			func() error {
				err := db.UpdateScoped(context.Background(), []string{"a"}, func(tx *Tx) error {
					if err := tx.DropTree("a"); err != nil {
						return err
					}
					return fmt.Errorf("deliberate failure after drop")
				})
				if err == nil {
					return fmt.Errorf("failing closure succeeded")
				}
				return nil
			},
			func() error {
				// Unscoped: forces the whole batch serial behind the dropper.
				readErr = db.Update(context.Background(), func(tx *Tx) error {
					_, err := tx.Tree("a")
					return err
				})
				return nil
			},
		})
		if readErr != nil {
			t.Fatalf("stale drop record poisoned a later update in the batch: %v", readErr)
		}
	})
}

// TestScopedEmptyScope: a declared empty scope is write-nothing, not
// unscoped — reads work, every mutation refuses, and the batch may
// still partition around it.
func TestScopedEmptyScope(t *testing.T) {
	db, _ := openTemp(t, Options{})
	defer db.Close()
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.CreateTree("a", TreeConfig{})
		if err != nil {
			return err
		}
		return tr.Put([]byte("k"), []byte("v"))
	}); err != nil {
		t.Fatal(err)
	}
	err := db.UpdateScoped(context.Background(), nil, func(tx *Tx) error {
		tr, err := tx.Tree("a")
		if err != nil {
			return err
		}
		if v, ok, err := tr.Get([]byte("k")); err != nil || !ok || string(v) != "v" {
			return fmt.Errorf("read through empty scope: %v %v %q", err, ok, v)
		}
		if err := tr.Put([]byte("x"), []byte("y")); !errors.Is(err, ErrOutOfScope) {
			return fmt.Errorf("put under empty scope: %v, want ErrOutOfScope", err)
		}
		if _, err := tx.CreateTree("new", TreeConfig{}); !errors.Is(err, ErrOutOfScope) {
			return fmt.Errorf("create under empty scope: %v, want ErrOutOfScope", err)
		}
		if err := tx.DropTree("a"); !errors.Is(err, ErrOutOfScope) {
			return fmt.Errorf("drop under empty scope: %v, want ErrOutOfScope", err)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

// TestScopedDropRecreate: drop-then-recreate of the same tree inside
// one scoped closure — Tree must resolve the fresh handle after the
// recreate, and the fold's registry replay (delete then put) must
// publish the new tree's content.
func TestScopedDropRecreate(t *testing.T) {
	db, _ := openTemp(t, Options{})
	defer db.Close()
	if err := db.Update(context.Background(), func(tx *Tx) error {
		for _, n := range []string{"a", "b"} {
			tr, err := tx.CreateTree(n, TreeConfig{})
			if err != nil {
				return err
			}
			if err := tr.Put([]byte("old"), []byte("stale")); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	recreate := func(tx *Tx) error {
		if err := tx.DropTree("a"); err != nil {
			return err
		}
		if _, err := tx.CreateTree("a", TreeConfig{}); err != nil {
			return err
		}
		tr, err := tx.Tree("a") // must resolve the NEW handle
		if err != nil {
			return fmt.Errorf("recreated tree unresolvable: %w", err)
		}
		return tr.Put([]byte("new"), []byte("fresh"))
	}
	check := func() error {
		return db.View(func(tx *Tx) error {
			tr, err := tx.Tree("a")
			if err != nil {
				return err
			}
			if _, ok, _ := tr.Get([]byte("old")); ok {
				return fmt.Errorf("stale content survived the recreate")
			}
			v, ok, err := tr.Get([]byte("new"))
			if err != nil || !ok || string(v) != "fresh" {
				return fmt.Errorf("recreated content missing: %v %v %q", err, ok, v)
			}
			return nil
		})
	}
	// Serial shape.
	if err := db.Update(context.Background(), recreate); err != nil {
		t.Fatal(err)
	}
	if err := check(); err != nil {
		t.Fatalf("serial: %v", err)
	}
	// Parallel shape: the fold replays the registry intents.
	if !runCoScoped(t, db, []func() error{
		func() error { return db.UpdateScoped(context.Background(), []string{"a"}, recreate) },
		func() error {
			return db.UpdateScoped(context.Background(), []string{"b"}, func(tx *Tx) error {
				tr, err := tx.Tree("b")
				if err != nil {
					return err
				}
				return tr.Put([]byte("k"), []byte("v"))
			})
		},
	}) {
		t.Fatal("scoped updates did not partition")
	}
	if err := check(); err != nil {
		t.Fatalf("parallel: %v", err)
	}
}

// TestScopedConcurrentReadIsolation: a scoped closure reading a tree
// another group is writing mid-batch sees the start-of-batch state —
// never the sibling's uncommitted writes.
func TestScopedConcurrentReadIsolation(t *testing.T) {
	db, _ := openTemp(t, Options{})
	defer db.Close()
	if err := db.Update(context.Background(), func(tx *Tx) error {
		for _, n := range []string{"a", "b"} {
			tr, err := tx.CreateTree(n, TreeConfig{})
			if err != nil {
				return err
			}
			if err := tr.Put([]byte("k"), []byte("start")); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	for attempt := 0; attempt < 20; attempt++ {
		// Capture the committed start-of-batch value and write a value
		// unique to this attempt, so a prior attempt's committed write
		// can never be mistaken for a mid-batch leak (or vice versa).
		var start string
		if err := db.View(func(tx *Tx) error {
			tr, err := tx.Tree("b")
			if err != nil {
				return err
			}
			v, _, err := tr.Get([]byte("k"))
			start = string(v)
			return err
		}); err != nil {
			t.Fatal(err)
		}
		midBatch := fmt.Sprintf("mid-batch-%d", attempt)
		wrote := make(chan struct{})
		var got string
		var sawSignal atomic.Bool
		// The verdict is decided OUTSIDE the closures: if the pair
		// straddles a batch boundary, the writer's batch commits and a
		// later read of midBatch is legitimate — only a co-batched
		// attempt (ok below) may judge the value it saw.
		ok := runCoScoped(t, db, []func() error{
			func() error {
				return db.UpdateScoped(context.Background(), []string{"b"}, func(tx *Tx) error {
					tr, err := tx.Tree("b")
					if err != nil {
						return err
					}
					if err := tr.Put([]byte("k"), []byte(midBatch)); err != nil {
						return err
					}
					close(wrote)
					return nil
				})
			},
			func() error {
				return db.UpdateScoped(context.Background(), []string{"a"}, func(tx *Tx) error {
					select {
					case <-wrote:
						sawSignal.Store(true)
					case <-time.After(500 * time.Millisecond):
						// Not co-batched: the read below proves nothing;
						// the attempt doesn't count as a witness.
					}
					tr, err := tx.Tree("b") // read-only: out of scope for writes only
					if err != nil {
						return err
					}
					v, found, err := tr.Get([]byte("k"))
					if err != nil || !found {
						return fmt.Errorf("cross-group read failed: %v %v", err, found)
					}
					got = string(v)
					return nil
				})
			},
		})
		if !ok {
			continue
		}
		// Co-batched: the two updates were the batch's only groups, so
		// the read ran concurrently with the write.
		if got == midBatch {
			t.Fatalf("scoped read observed a sibling group's uncommitted write %q", got)
		}
		if sawSignal.Load() {
			if got != start {
				t.Fatalf("scoped read saw %q, want the start-of-batch %q", got, start)
			}
			return // witnessed: signal received mid-batch, start value read
		}
	}
	t.Fatal("the cross-group read was never witnessed mid-batch in 20 attempts")
}

// TestBatchPriorWriteSurvivesFailedDrop: a closure that drops a tree
// and fails must not erase a PRIOR successful closure's writes to it
// in the same batch — the rolled-back drop rebuilds the handle it
// destroyed, restoring the earlier closure's root. Both scheduling
// shapes, plus the drop-then-recreate-then-fail sub-shape where the
// destroyed handle was replaced by a different tree.
func TestBatchPriorWriteSurvivesFailedDrop(t *testing.T) {
	setup := func(t *testing.T) *DB {
		t.Helper()
		db, _ := openTemp(t, Options{})
		if err := db.Update(context.Background(), func(tx *Tx) error {
			for _, n := range []string{"x", "other"} {
				tr, err := tx.CreateTree(n, TreeConfig{})
				if err != nil {
					return err
				}
				if err := tr.Put([]byte("k"), []byte("committed")); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		return db
	}
	check := func(db *DB) error {
		return db.View(func(tx *Tx) error {
			tr, err := tx.Tree("x")
			if err != nil {
				return fmt.Errorf("tree lost: %w", err)
			}
			v, ok, err := tr.Get([]byte("k2"))
			if err != nil || !ok || string(v) != "prior" {
				return fmt.Errorf("prior closure's write lost: %v %v %q", err, ok, v)
			}
			return nil
		})
	}
	shapes := []struct {
		name string
		fail func(tx *Tx) error
	}{
		{"drop", func(tx *Tx) error {
			if err := tx.DropTree("x"); err != nil {
				return err
			}
			return fmt.Errorf("deliberate failure after drop")
		}},
		{"drop-recreate", func(tx *Tx) error {
			if err := tx.DropTree("x"); err != nil {
				return err
			}
			if _, err := tx.CreateTree("x", TreeConfig{Leaf: LeafSegregated}); err != nil {
				return err
			}
			return fmt.Errorf("deliberate failure after recreate")
		}},
	}
	for _, shape := range shapes {
		t.Run("serial/"+shape.name, func(t *testing.T) {
			db := setup(t)
			defer db.Close()
			runCoBatched(t, db, []func() error{
				func() error { // arrives first: the successful writer
					return db.Update(context.Background(), func(tx *Tx) error {
						tr, err := tx.Tree("x")
						if err != nil {
							return err
						}
						return tr.Put([]byte("k2"), []byte("prior"))
					})
				},
				func() error { // arrives second: the failing dropper
					if err := db.Update(context.Background(), shape.fail); err == nil {
						return fmt.Errorf("failing closure succeeded")
					}
					return nil
				},
			})
			if err := check(db); err != nil {
				t.Fatal(err)
			}
		})
		t.Run("parallel/"+shape.name, func(t *testing.T) {
			db := setup(t)
			defer db.Close()
			ok := runCoScoped(t, db, []func() error{
				func() error { // same group, enqueued first
					return db.UpdateScoped(context.Background(), []string{"x"}, func(tx *Tx) error {
						tr, err := tx.Tree("x")
						if err != nil {
							return err
						}
						return tr.Put([]byte("k2"), []byte("prior"))
					})
				},
				func() error { // same group, enqueued second behind the writer
					if err := db.UpdateScoped(context.Background(), []string{"x"}, shape.fail); err == nil {
						return fmt.Errorf("failing closure succeeded")
					}
					return nil
				},
				func() error { // disjoint group: forces partitioning
					return db.UpdateScoped(context.Background(), []string{"other"}, func(tx *Tx) error {
						tr, err := tx.Tree("other")
						if err != nil {
							return err
						}
						return tr.Put([]byte("k2"), []byte("v"))
					})
				},
			})
			if !ok {
				t.Fatal("scoped updates did not partition")
			}
			if err := check(db); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// TestScopedNoUnionLeak: a closure's writable set is exactly its own
// declaration — never the union of its worker group's scopes. u1
// declares {a,b}, u2 declares {a}; they share a group (intersect on
// a), yet u2 writing b must refuse.
func TestScopedNoUnionLeak(t *testing.T) {
	db, _ := openTemp(t, Options{})
	defer db.Close()
	if err := db.Update(context.Background(), func(tx *Tx) error {
		for _, n := range []string{"a", "b", "c"} {
			if _, err := tx.CreateTree(n, TreeConfig{}); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	var leak error
	ok := runCoScoped(t, db, []func() error{
		func() error {
			return db.UpdateScoped(context.Background(), []string{"a", "b"}, func(tx *Tx) error {
				tr, err := tx.Tree("a")
				if err != nil {
					return err
				}
				return tr.Put([]byte("k"), []byte("v"))
			})
		},
		func() error {
			// Enqueued second via runCoBatched so the {a,b} group-mate is ahead
			// in arrival order and this closure lands in the same group behind it.
			err := db.UpdateScoped(context.Background(), []string{"a"}, func(tx *Tx) error {
				tr, err := tx.Tree("b")
				if err != nil {
					return err
				}
				return tr.Put([]byte("k"), []byte("leak"))
			})
			if !errors.Is(err, ErrOutOfScope) {
				leak = fmt.Errorf("write outside own scope: err=%v, want ErrOutOfScope", err)
			}
			return nil
		},
		func() error { // disjoint group: forces partitioning
			return db.UpdateScoped(context.Background(), []string{"c"}, func(tx *Tx) error {
				tr, err := tx.Tree("c")
				if err != nil {
					return err
				}
				return tr.Put([]byte("k"), []byte("v"))
			})
		},
	})
	if !ok {
		t.Fatal("scoped updates did not partition")
	}
	if leak != nil {
		t.Fatal(leak)
	}
}

// TestScopedCheckpointRider: a checkpoint co-batched with a
// partitioned batch rides its publication.
func TestScopedCheckpointRider(t *testing.T) {
	db, _ := openTemp(t, Options{})
	defer db.Close()
	if err := db.Update(context.Background(), func(tx *Tx) error {
		for _, n := range []string{"a", "b"} {
			if _, err := tx.CreateTree(n, TreeConfig{}); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	put := func(name string) func() error {
		return func() error {
			return db.UpdateScoped(context.Background(), []string{name}, func(tx *Tx) error {
				tr, err := tx.Tree(name)
				if err != nil {
					return err
				}
				return tr.Put([]byte("k"), []byte("v"))
			})
		}
	}
	if !runCoScoped(t, db, []func() error{
		put("a"), put("b"),
		func() error { return db.Checkpoint(context.Background()) },
	}) {
		t.Fatal("checkpoint did not ride a partitioned batch")
	}
}

// TestFlushPolicyPublic: flush-policy knobs persist per tree through
// the registry record — a reopened database honors the created
// policy — and non-buffered branch layouts refuse them.
func TestFlushPolicyPublic(t *testing.T) {
	db, path := openTemp(t, Options{})
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.CreateTree("pol", TreeConfig{
			Branch:               BranchBuffered,
			BufferFence:          true,
			BufferReservePercent: 75,
			SidecarDepth:         1,
			Drain:                DrainFullest,
		})
		if err != nil {
			return err
		}
		for i := 0; i < 5000; i++ {
			if err := tr.Put([]byte(fmt.Sprintf("k/%08d", i%1500)), []byte(fmt.Sprintf("v%d", i))); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	// Refusals: policy without the buffered branch layout.
	for _, cfg := range []TreeConfig{
		{BufferFence: true},
		{BufferReservePercent: 75},
		{Branch: BranchSegregated, BufferReservePercent: 5},
		{Branch: BranchBuffered, BufferReservePercent: 73},
		{Branch: BranchBuffered, BufferReservePercent: 100},
		{SidecarDepth: 1},
		{Drain: DrainFullest},
		{Branch: BranchBuffered, Drain: DrainPolicy(9)},
	} {
		if err := db.Update(context.Background(), func(tx *Tx) error {
			_, err := tx.CreateTree("bad", cfg)
			return err
		}); err == nil {
			t.Fatalf("config %+v accepted, want refusal", cfg)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db2, err := openOrCreate(path, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	// The reopened tree reads its content back and keeps buffering
	// under the persisted policy (writes + reads still correct).
	if err := db2.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.Tree("pol")
		if err != nil {
			return err
		}
		for i := 0; i < 3000; i++ {
			if err := tr.Put([]byte(fmt.Sprintf("k/%08d", i%700)), []byte(fmt.Sprintf("w%d", i))); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := db2.View(func(tx *Tx) error {
		tr, err := tx.Tree("pol")
		if err != nil {
			return err
		}
		// The record→runtime seam, pinned directly: the persisted
		// policy byte carries both flags and the reserve, and nodeConfig activates
		// them — value correctness alone would hold under ANY policy,
		// so it cannot witness the plumbing.
		wantPol := tree.PolicyFence | tree.PolicyDrainFullest | 15<<2
		if tr.ent.rec.Policy != wantPol || tr.ent.rec.SpillDepth != 1 {
			return fmt.Errorf("reopened record policy %#x depth %d, want %#x depth 1", tr.ent.rec.Policy, tr.ent.rec.SpillDepth, wantPol)
		}
		nc := tx.db.nodeConfig(tr.ent.rec)
		if !nc.BufferFence || nc.SpillDepth != 1 || !nc.DrainFullest || nc.BufferReserve != 3072 || tr.Config().BufferReservePercent != 75 {
			return fmt.Errorf("nodeConfig dropped policy knobs: %+v", nc)
		}
		for _, probe := range []struct{ k, want string }{
			{"k/00000699", "w2799"}, // rewritten after reopen
			{"k/00000900", "v3900"}, // untouched since the first open
		} {
			v, ok, err := tr.Get([]byte(probe.k))
			if err != nil || !ok || string(v) != probe.want {
				return fmt.Errorf("%s = %q,%v,%v want %q", probe.k, v, ok, err, probe.want)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	// Observable activation in the committed file: the post-reopen
	// churn must have armed at least one sidecar page and stamped the
	// fence flag on at least one buffered branch.
	sidecars, fenced := 0, 0
	for id := node.UnitID(2); ; id++ {
		b := db2.p.Run(id, 1)
		if b == nil {
			break
		}
		switch node.TypeOf(b) {
		case node.PageBufferSidecar:
			sidecars++
		case node.PageBranchSegBuffer:
			if node.FenceCarrying(b) {
				fenced++
			}
		}
	}
	if sidecars == 0 || fenced == 0 {
		t.Fatalf("policy inactive in the committed file: %d sidecar pages, %d fenced branches", sidecars, fenced)
	}
}

// TestOpenWithMapHints: the advisory hint path must not disturb
// anything observable — open with every hint on (real filesystem, so
// the madvise calls actually run on Linux), write, read, reopen.
func TestOpenWithMapHints(t *testing.T) {
	path := t.TempDir() + "/hints.pando"
	hints := MapHints{Populate: true, Cold: true}
	db, err := openOrCreate(path, Options{Hints: hints})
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
	db2, err := openOrCreate(path, Options{Hints: hints})
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	if err := db2.View(func(tx *Tx) error {
		tr, err := tx.Tree("t")
		if err != nil {
			return err
		}
		v, ok, err := tr.Get([]byte("k"))
		if err != nil || !ok || string(v) != "v" {
			return fmt.Errorf("get after hinted reopen: %q %v %v", v, ok, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// TestWriteBacklogCountsApplying: the write-pressure signal counts
// the batch the committer currently holds, not only the channel — a
// backlog that dropped to zero the moment updates were collected
// would under-report exactly at saturation.
func TestWriteBacklogCountsApplying(t *testing.T) {
	db, _ := openTemp(t, Options{})
	defer db.Close()
	saw := uint64(0)
	if err := db.Update(context.Background(), func(tx *Tx) error {
		saw = db.Stats().WriteBacklog
		tr, err := tx.CreateTree("t", TreeConfig{})
		if err != nil {
			return err
		}
		return tr.Put([]byte("k"), []byte("v"))
	}); err != nil {
		t.Fatal(err)
	}
	if saw == 0 {
		t.Fatal("an applying update was invisible to WriteBacklog")
	}
	// The clear before the wake: the batch clears its applying count
	// after publishing and before any caller wakes, so an update that
	// has returned never reads itself in the backlog — asserted at
	// once, repeatedly, so a clear that slipped after the wake would
	// show in some iteration's race.
	for i := 0; i < 1000; i++ {
		if err := db.Update(context.Background(), func(tx *Tx) error {
			tr, err := tx.Tree("t")
			if err != nil {
				return err
			}
			return tr.Put([]byte("k"), []byte{byte(i)})
		}); err != nil {
			t.Fatal(err)
		}
		if got := db.Stats().WriteBacklog; got != 0 {
			t.Fatalf("a returned update reads a backlog of %d (iteration %d)", got, i)
		}
	}
}

// TestWriteBacklogCountsCollectedBatch: the collect loop's own
// accounting — a batch of N collected in one round must be visible as
// N for the whole apply, not as 1 (the first receive) with the rest
// silently in hand. Deterministic: a pinned first update lets N more
// queue, so the next collect necessarily takes all N in one batch;
// the closures run inside that batch and sample the signal.
func TestWriteBacklogCountsCollectedBatch(t *testing.T) {
	db, _ := openTemp(t, Options{})
	defer db.Close()
	if err := db.Update(context.Background(), func(tx *Tx) error {
		_, err := tx.CreateTree("t", TreeConfig{})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	const n = 4
	gate := make(chan struct{})
	pinned := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		_ = db.Update(context.Background(), func(tx *Tx) error {
			close(pinned)
			<-gate
			return nil
		})
	}()
	<-pinned
	var maxSeen atomic.Uint64
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_ = db.Update(context.Background(), func(tx *Tx) error {
				b := db.Stats().WriteBacklog
				for {
					cur := maxSeen.Load()
					if b <= cur || maxSeen.CompareAndSwap(cur, b) {
						break
					}
				}
				tr, err := tx.Tree("t")
				if err != nil {
					return err
				}
				return tr.Put([]byte{byte(i)}, []byte("v"))
			})
		}(i)
	}
	for i := 0; i < 1000000 && len(db.writeq) < n; i++ {
		runtime.Gosched()
	}
	if len(db.writeq) < n {
		t.Fatal("updates never queued behind the pinned batch")
	}
	close(gate)
	wg.Wait()
	if maxSeen.Load() < 2 {
		t.Fatalf("collected batch invisible: max WriteBacklog seen %d", maxSeen.Load())
	}
}

// TestOpenUnitSizeGate pins the engine tier's fixed 4 KiB unit gate
// (REQ-format-units): Create stamps 4096, and Open refuses any store
// whose meta slot carries a non-4096 UnitSize with ErrStructure.
func TestOpenUnitSizeGate(t *testing.T) {
	db, err := openOrCreate(filepath.Join(t.TempDir(), "db"), Options{})
	if err != nil {
		t.Fatal(err)
	}
	if got := db.p.UnitSize(); got != 4096 {
		t.Fatalf("pager adopted %d, want 4096", got)
	}
	db.Close()

	for _, us := range []uint32{1024, 2048, 3000, 8192} {
		path := filepath.Join(t.TempDir(), fmt.Sprintf("db-%d", us))
		raw := make([]byte, 8192)
		file.EncodeMeta(raw[:file.SlotSize], file.Meta{
			Version:   file.FormatVersion,
			UnitSize:  us,
			Seq:       1,
			HighWater: 2,
			Flags:     file.FlagChecksums,
		})
		if err := os.WriteFile(path, raw, 0o644); err != nil {
			t.Fatal(err)
		}
		if db, err := Open(path, Options{}); err == nil {
			db.Close()
			t.Fatalf("unit %d: Open accepted a non-4096 meta slot", us)
		} else if !errors.Is(err, ErrCorrupt) || !errors.Is(err, ErrStructure) {
			t.Fatalf("unit %d: Open = %v, want ErrCorrupt/ErrStructure", us, err)
		}
	}
}

// TestOpenPropagatesPagerError pins the error path out of Open: a
// file the pager refuses (garbage where the meta slots must be)
// surfaces as an error, never a half-built database.
func TestOpenPropagatesPagerError(t *testing.T) {
	path := filepath.Join(t.TempDir(), "garbage")
	junk := make([]byte, 8192)
	for i := range junk {
		junk[i] = 0xFF
	}
	if err := os.WriteFile(path, junk, 0o644); err != nil {
		t.Fatal(err)
	}
	db, err := openOrCreate(path, Options{})
	if err == nil {
		db.Close()
		t.Fatal("Open accepted a file with no valid meta slot")
	}
	if db != nil {
		t.Fatal("Open returned a database alongside its error")
	}
	if !errors.Is(err, file.ErrNoValidMeta) {
		t.Fatalf("Open error %v, want the pager's no-valid-meta sentinel", err)
	}
}

type injectedErr string

func (e injectedErr) Error() string { return string(e) }

// errInjected is the root fault seam's sentinel.
const errInjected injectedErr = "injected fault"

// faultVFS wraps the OS seam with a switchable sync failure; lacking
// the optional window capability, window writes fall back to slabs.
type faultVFS struct {
	pager.VFS
	failSync  atomic.Bool
	syncDelay atomic.Int64 // optional nanoseconds to sleep in Sync for deterministic coarse-clock tests
	// failWrites makes every write refuse as a full disk; failSyncSpace
	// makes the barrier refuse so (a delayed-allocation filesystem's
	// answer), after skipSyncs barriers pass.
	failWrites    atomic.Bool
	failSyncSpace atomic.Bool
	// skipWrites writes pass before failWrites takes effect: aiming
	// a refusal at a later write. failTruncate refuses the file's
	// resizing as a full disk.
	skipWrites    atomic.Int64
	failTruncate  atomic.Bool
	skipTruncates atomic.Int64 // resizings that pass before failTruncate takes effect
	// skipSyncs barriers pass before failSync takes effect: the way to
	// aim a failure at a commit's slot barrier from outside the pager.
	skipSyncs atomic.Int64
	// failRemove refuses the creation's undo — the file stays.
	// failInstallBarrier refuses the install's directory barrier
	// after its rename succeeded: the store is at its path, its name
	// not durable.
	failRemove         atomic.Bool
	failInstallBarrier atomic.Bool
}

func (f *faultVFS) Install() error {
	if err := f.VFS.Install(); err != nil {
		return err
	}
	if f.failInstallBarrier.Load() {
		return fmt.Errorf("injected: %w", syscall.ENOSPC)
	}
	return nil
}

func (f *faultVFS) Remove() error {
	if f.failRemove.Load() {
		return fmt.Errorf("injected: %w", errInjected)
	}
	return f.VFS.Remove()
}

func (f *faultVFS) Pwrite(b []byte, off int64) error {
	if f.failWrites.Load() {
		if f.skipWrites.Load() > 0 {
			f.skipWrites.Add(-1)
			return f.VFS.Pwrite(b, off)
		}
		return fmt.Errorf("injected: %w", syscall.ENOSPC)
	}
	return f.VFS.Pwrite(b, off)
}

func (f *faultVFS) Truncate(size int64) error {
	if f.failTruncate.Load() {
		if f.skipTruncates.Load() > 0 {
			f.skipTruncates.Add(-1)
			return f.VFS.Truncate(size)
		}
		return fmt.Errorf("injected: %w", syscall.ENOSPC)
	}
	return f.VFS.Truncate(size)
}

func (f *faultVFS) Sync() error {
	if d := f.syncDelay.Load(); d > 0 {
		time.Sleep(time.Duration(d))
	}
	if f.failSync.Load() || f.failSyncSpace.Load() {
		if f.skipSyncs.Load() > 0 {
			f.skipSyncs.Add(-1)
			return f.VFS.Sync()
		}
		if f.failSyncSpace.Load() {
			return fmt.Errorf("injected: %w", syscall.ENOSPC)
		}
		return errInjected
	}
	return f.VFS.Sync()
}

// TestRunBatchStatsAndAbortPaths pins the batch loop's accounting and
// its two non-publish exits: counters move with real work, a
// closure that writes nothing aborts without a commit, and a failing
// commit routes its error to the caller, publishes nothing, and
// leaves the engine ready for the next successful commit.
func TestRunBatchStatsAndAbortPaths(t *testing.T) {
	path := filepath.Join(t.TempDir(), "db")
	osv, err := pager.CreateOSVFS(path)
	if err != nil {
		t.Fatal(err)
	}
	fv := &faultVFS{VFS: osv}
	db, err := openOrCreateWithVFS(path, Options{}, fv)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.CreateTree("t", TreeConfig{})
		if err != nil {
			return err
		}
		return tr.Put([]byte("k1"), []byte("v1"))
	}); err != nil {
		t.Fatal(err)
	}
	// Churn a value so a batch retires pages, and ensure at least one monotonic
	// clock tick elapses inside both apply and sync so coarse Windows timers
	// record ApplyNanos > 0 and SyncNanos > 0 deterministically.
	fv.syncDelay.Store(int64(time.Millisecond))
	if err := db.Update(context.Background(), func(tx *Tx) error {
		time.Sleep(time.Millisecond)
		tr, err := tx.Tree("t")
		if err != nil {
			return err
		}
		return tr.Put([]byte("k1"), []byte("v2"))
	}); err != nil {
		t.Fatal(err)
	}
	fv.syncDelay.Store(0)
	st := db.Stats()
	if st.Commits < 2 || st.Updates < 2 || st.Batches < st.Commits {
		t.Fatalf("counters did not move: %+v", st)
	}
	if st.ApplyNanos == 0 || st.SyncNanos == 0 {
		t.Fatalf("timing counters flat: apply=%d sync=%d", st.ApplyNanos, st.SyncNanos)
	}
	if st.RetiredUnits == 0 {
		t.Fatal("the churned batch retired nothing")
	}
	// Nothing dirty: the batch aborts, no commit is minted.
	preCommits := db.Stats().Commits
	if err := db.Update(context.Background(), func(tx *Tx) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if got := db.Stats().Commits; got != preCommits {
		t.Fatalf("a write-nothing update minted a commit (%d -> %d)", preCommits, got)
	}
	// A failing commit: the error reaches the caller, nothing
	// publishes, and the batch state resets for the retry.
	fv.failSync.Store(true)
	preFail := db.Stats()
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.Tree("t")
		if err != nil {
			return err
		}
		return tr.Put([]byte("k1"), []byte("v3"))
	}); !errors.Is(err, errInjected) {
		t.Fatalf("commit failure surfaced as %v, want the injected fault", err)
	}
	postFail := db.Stats()
	if postFail.Commits != preFail.Commits || postFail.Batches != preFail.Batches+1 {
		t.Fatalf("failed commit's accounting: commits %d->%d batches %d->%d, want commits flat and one batch",
			preFail.Commits, postFail.Commits, preFail.Batches, postFail.Batches)
	}
	if err := db.View(func(tx *Tx) error {
		tr, err := tx.Tree("t")
		if err != nil {
			return err
		}
		v, ok, err := tr.Get([]byte("k1"))
		if err != nil || !ok {
			return fmt.Errorf("get: %v ok=%v", err, ok)
		}
		if string(v) != "v2" {
			return fmt.Errorf("failed commit published: k1=%q", v)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	fv.failSync.Store(false)
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.Tree("t")
		if err != nil {
			return err
		}
		return tr.Put([]byte("k1"), []byte("v4"))
	}); err != nil {
		t.Fatalf("the engine did not recover from the failed commit: %v", err)
	}
	if err := db.View(func(tx *Tx) error {
		tr, _ := tx.Tree("t")
		v, ok, err := tr.Get([]byte("k1"))
		if err != nil || !ok || string(v) != "v4" {
			return fmt.Errorf("post-recovery read = (%q, %v, %v)", v, ok, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// TestLoadGuards pins Tree.Load's two refusals: a read-only
// transaction and an out-of-scope write both refuse with their
// sentinel errors before touching the tree.
func TestLoadGuards(t *testing.T) {
	db, _ := openTemp(t, Options{})
	if err := db.Update(context.Background(), func(tx *Tx) error {
		_, err := tx.CreateTree("t", TreeConfig{})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	feed := func() (key, val []byte, ok bool, err error) { return nil, nil, false, nil }
	if err := db.View(func(tx *Tx) error {
		tr, err := tx.Tree("t")
		if err != nil {
			return err
		}
		if err := tr.Load(feed); !errors.Is(err, ErrReadOnly) {
			return fmt.Errorf("read-only Load = %v, want ErrReadOnly", err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.UpdateScoped(context.Background(), []string{"other"}, func(tx *Tx) error {
		if _, err := tx.CreateTree("other", TreeConfig{}); err != nil {
			return err
		}
		tr, err := tx.Tree("t")
		if err != nil {
			return err
		}
		if err := tr.Load(feed); !errors.Is(err, ErrOutOfScope) {
			return fmt.Errorf("out-of-scope Load = %v, want ErrOutOfScope", err)
		}
		// The guard refusal is a clean error, not a poison: the
		// closure handled it, and the in-scope work commits.
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.View(func(tx *Tx) error {
		_, err := tx.Tree("other")
		return err
	}); err != nil {
		t.Fatalf("the in-scope creation did not commit: %v", err)
	}
}

// TestUnservedGeometryRefusals pins the geometry rejection point END
// TO END: a record whose node size leaves the 64 KiB offset domain
// for this database's unit refuses as corrupt at resolve, scrub
// records it as one fault and continues, the reachability-acting
// sweep aborts rather than treating the tree's pages as unreachable —
// while a domain-valid multi-unit record (exactly 64 KiB included)
// SERVES.
func TestUnservedGeometryRefusals(t *testing.T) {
	db, _ := openTemp(t, Options{})
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.CreateTree("ok", TreeConfig{})
		if err != nil {
			return err
		}
		return tr.Put([]byte("k"), []byte("v"))
	}); err != nil {
		t.Fatal(err)
	}
	// The units reachable with only the registry and the served tree
	// on record, counted by the reachability walk, not the scrub: the
	// oracle for "continued" below.
	want := reachableFrameUnits(t, db)
	// Exponent 5 leaves the 0..4 (4..64 KiB) domain — corrupt on the
	// wire. Planted directly at byte 15 (NodeSizeExp): CreateTree and
	// EncodeRegRecord refuse to produce it. The name sorts BEFORE the
	// served tree so the scrub's continuation past the refused record
	// is what verifies the served tree.
	raw := tree.EncodeRegRecord(tree.RegRecord{
		GroupTarget: 16,
		LeafType:    node.PageLeafInterleaved,
		BranchType:  node.PageBranchPlain,
	})
	raw[15] = 5
	if err := db.Update(context.Background(), func(tx *Tx) error {
		return tx.reg().Put([]byte("0geo"), raw)
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.View(func(tx *Tx) error { _, e := tx.Tree("0geo"); return e }); !errors.Is(err, tree.ErrCorrupt) {
		t.Fatalf("resolve of a beyond-domain record = %v, want ErrCorrupt", err)
	}
	rep, err := db.Scrub(context.Background())
	if !errors.Is(err, ErrCorrupt) || !errors.Is(err, ErrStructure) {
		t.Fatalf("scrub over unservable tree err = %v, want ErrCorrupt+ErrStructure", err)
	}
	if len(rep.Faults) != 1 || !errors.Is(rep.Faults[0].Err, tree.ErrCorrupt) {
		t.Fatalf("scrub faults %v: want exactly one, the unservable tree's corruption class", rep.Faults)
	}
	// The planted record adds no frame of its own (the registry leaf
	// is rewritten, not grown): a scrub that continued past it
	// verifies exactly the reachable units; one that stopped at it,
	// or skipped the served tree, verifies the registry alone.
	if rep.Units != want {
		t.Fatalf("scrub verified %d units after the unservable record, want the %d reachable: the pass did not continue over the served tree", rep.Units, want)
	}
	if _, err := db.SweepLeaked(context.Background()); err == nil {
		t.Fatal("the reachability-acting sweep proceeded past an unservable tree")
	}
	// Exactly 64 KiB is domain-VALID ("at most 64 KiB"): exponent 4
	// at unit 4096 serves.
	if cfg, err := db.geometryConfig(tree.RegRecord{GroupTarget: 16, NodeSizeExp: 4}); err != nil || cfg.PageSize != 65536 {
		t.Fatalf("exactly-64KiB geometry = %v %v, want a served 65536-byte frame", cfg.PageSize, err)
	}
	// A servable record whose STRUCTURE cannot be walked must also
	// abort the reachability-acting sweep: a swallowed walk error
	// would read a partially-walked tree's pages as unreachable.
	db2, _ := openTemp(t, Options{})
	if err := db2.Update(context.Background(), func(tx *Tx) error {
		if _, err := tx.CreateTree("ok", TreeConfig{}); err != nil {
			return err
		}
		broken := tree.RegRecord{GroupTarget: 16, LeafType: node.PageLeafInterleaved,
			BranchType: node.PageBranchPlain, Root: 1 << 40}
		return tx.reg().Put([]byte("broken"), tree.EncodeRegRecord(broken))
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := db2.SweepLeaked(context.Background()); err == nil {
		t.Fatal("the sweep proceeded past a tree whose walk failed")
	}
}

// TestNodeConfigGeometryDerivation pins the ONE site where a registry
// record's exponent becomes a node size: PageSize = UnitSize x 2^exp
// (REQ-format-node-geometry), asserted ahead of node-run serving so
// the rule cannot drift while the guard still refuses such records.
func TestNodeConfigGeometryDerivation(t *testing.T) {
	db, _ := openTemp(t, Options{})
	unit := db.p.UnitSize()
	for _, exp := range []uint8{0, 1, 3} {
		cfg := db.nodeConfig(tree.RegRecord{GroupTarget: 16, NodeSizeExp: exp})
		if cfg.PageSize != unit<<exp {
			t.Fatalf("exponent %d derives node size %d, want %d", exp, cfg.PageSize, unit<<exp)
		}
	}
}

// TestScopedIntersectingApplyInArrivalOrder pins the ORDER half of
// REQ-batch-scope-order: closures whose scopes intersect apply in
// arrival order, not merely one at a time. A counter oracle cannot
// see order (increments commute), so each closure appends its own
// arrival index to its scope's value, and each value must read back
// as that scope's arrival subsequence. Two disjoint scopes interleave
// so the batch partitions and the parallel path — where group order
// is a separate mechanism from batch order — is the one exercised.
// Arrival is made deterministic by feeding the write queue directly
// while a gate closure holds the committer, so every closure lands
// in one batch in a known order.
func TestScopedIntersectingApplyInArrivalOrder(t *testing.T) {
	db, _ := openTemp(t, Options{})
	defer db.Close()
	scopes := []string{"even", "odd"}
	if err := db.Update(context.Background(), func(tx *Tx) error {
		for _, n := range scopes {
			if _, err := tx.CreateTree(n, TreeConfig{}); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	gateIn, gateOut := make(chan struct{}), make(chan struct{})
	go func() {
		_ = db.Update(context.Background(), func(tx *Tx) error {
			close(gateIn)
			<-gateOut
			return nil
		})
	}()
	<-gateIn
	const n = 16
	ups := make([]*update, n)
	want := map[string]string{}
	for i := 0; i < n; i++ {
		i := i
		name := scopes[i%2]
		want[name] += fmt.Sprintf("%d,", i)
		ups[i] = &update{scope: []string{name}, done: make(chan struct{}), fn: func(tx *Tx) error {
			tr, err := tx.Tree(name)
			if err != nil {
				return err
			}
			v, _, err := tr.Get([]byte("seq"))
			if err != nil {
				return err
			}
			return tr.Put([]byte("seq"), append(append([]byte{}, v...), fmt.Sprintf("%d,", i)...))
		}}
		db.writeq <- ups[i] // buffered send: arrival order is i
	}
	close(gateOut)
	for _, u := range ups {
		<-u.done
		if u.err != nil {
			t.Fatal(u.err)
		}
	}
	if db.Stats().ParallelBatches == 0 {
		t.Fatal("the batch did not partition; the parallel path went unexercised")
	}
	if err := db.View(func(tx *Tx) error {
		for _, name := range scopes {
			tr, err := tx.Tree(name)
			if err != nil {
				return err
			}
			v, _, err := tr.Get([]byte("seq"))
			if err != nil {
				return err
			}
			if string(v) != want[name] {
				return fmt.Errorf("scope %s applied as %q, want arrival order %q", name, v, want[name])
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// TestViewReleasesPinOnUnwind pins REQ-reclaim-pin-release over
// every way a read closure can exit: a returned error, a panic, and
// runtime.Goexit. A pin released only on the return path leaks the
// snapshot on the other two — silently, since the close gate's
// unlock IS deferred — and reclamation never passes it. The handles
// the closure opened must be poisoned on those exits too: retained
// past the unwind, an unpoisoned handle would read pages the released
// pin no longer protects.
func TestViewReleasesPinOnUnwind(t *testing.T) {
	db, _ := openTemp(t, Options{})
	defer db.Close()
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.CreateTree("t", TreeConfig{})
		if err != nil {
			return err
		}
		return tr.Put([]byte("k"), []byte("v"))
	}); err != nil {
		t.Fatal(err)
	}
	pins := func() uint64 { return db.Stats().OpenPins }
	mustPanic := func(what string, f func()) {
		t.Helper()
		defer func() {
			if recover() == nil {
				t.Fatalf("%s did not panic", what)
			}
		}()
		f()
	}
	// Return path.
	if err := db.View(func(*Tx) error { return errors.New("x") }); err == nil {
		t.Fatal("error not returned")
	}
	if n := pins(); n != 0 {
		t.Fatalf("%d pins after an erroring View", n)
	}
	// Panic path: the panic resurfaces at the caller, the pin is gone,
	// and a handle kept across the unwind is dead.
	var kept *Tree
	mustPanic("the closure's panic", func() {
		_ = db.View(func(tx *Tx) error {
			var err error
			if kept, err = tx.Tree("t"); err != nil {
				return err
			}
			panic("closure")
		})
	})
	if n := pins(); n != 0 {
		t.Fatalf("%d pins after a panicking View", n)
	}
	mustPanic("a handle retained across the unwind", func() { _, _, _ = kept.Get([]byte("k")) })
	// Goexit path: only deferred calls run on the unwind.
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = db.View(func(*Tx) error { runtime.Goexit(); return nil })
	}()
	<-done
	if n := pins(); n != 0 {
		t.Fatalf("%d pins after a Goexit inside View", n)
	}
	// Over a long-lived Snapshot: its pin is the snapshot's own, held
	// exactly once across a panicking View (neither leaked nor
	// double-released), the snapshot still serves afterwards, and the
	// retained handle is dead here too.
	sn, err := db.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sn.Close() }()
	mustPanic("the snapshot closure's panic", func() {
		_ = sn.View(func(tx *Tx) error {
			var err error
			if kept, err = tx.Tree("t"); err != nil {
				return err
			}
			panic("closure")
		})
	})
	if n := pins(); n != 1 {
		t.Fatalf("%d pins with one open snapshot after its View panicked", n)
	}
	mustPanic("a handle retained across a snapshot View's unwind", func() { _, _, _ = kept.Get([]byte("k")) })
	if err := sn.View(func(tx *Tx) error {
		tr, err := tx.Tree("t")
		if err != nil {
			return err
		}
		if v, ok, err := tr.Get([]byte("k")); err != nil || !ok || string(v) != "v" {
			return fmt.Errorf("snapshot read after the panic: %q %v %v", v, ok, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := sn.Close(); err != nil {
		t.Fatal(err)
	}
	if n := pins(); n != 0 {
		t.Fatalf("%d pins after the snapshot closed", n)
	}
}

// TestNestedAcquisitionUnderPendingCloseRefuses pins
// REQ-reclaim-close-drain's refusal for an acquisition issued from
// INSIDE a live View while a Close is pending: the inner View and the
// inner Update return ErrClosed at once. A blocking gate take would
// wait on the pending Close, which waits on the outer View, which is
// the goroutine issuing the inner call — a deadlock Close never
// returns from, which is the timeout arm below.
func TestNestedAcquisitionUnderPendingCloseRefuses(t *testing.T) {
	db, _ := openTemp(t, Options{})
	if err := db.Update(context.Background(), func(tx *Tx) error {
		_, err := tx.CreateTree("t", TreeConfig{})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	started, gate := make(chan struct{}), make(chan struct{})
	var gateOnce sync.Once
	releaseGate := func() { gateOnce.Do(func() { close(gate) }) }
	defer releaseGate()
	var innerView, innerUpdate error
	outerDone := make(chan error, 1)
	go func() {
		outerDone <- db.View(func(tx *Tx) error {
			close(started)
			<-gate
			// Close is pending or about to be: loop until the refusal
			// arrives (each nil result means the Close had not yet
			// reached the gate); a blocking take never returns from
			// the first call made under the pending Close.
			deadline := time.Now().Add(5 * time.Second)
			for innerView == nil {
				innerView = db.View(func(*Tx) error { return nil })
				if innerView == nil && time.Now().After(deadline) {
					return errors.New("the Close never became pending")
				}
			}
			innerUpdate = db.Update(context.Background(), func(*Tx) error { return nil })
			return nil
		})
	}()
	<-started
	closeDone := make(chan error, 1)
	go func() { closeDone <- db.Close() }()
	// Let the Close reach the gate before the inner calls start.
	time.Sleep(20 * time.Millisecond)
	releaseGate()
	select {
	case err := <-closeDone:
		if err != nil {
			t.Fatalf("Close: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("a nested acquisition deadlocked against the pending Close")
	}
	if err := <-outerDone; err != nil {
		t.Fatal(err)
	}
	if !errors.Is(innerView, ErrClosed) {
		t.Fatalf("nested View under a pending Close = %v, want ErrClosed", innerView)
	}
	if !errors.Is(innerUpdate, ErrClosed) {
		t.Fatalf("nested Update under a pending Close = %v, want ErrClosed", innerUpdate)
	}
}

// TestNestedSnapshotAcquisitionsUnderPendingCloseRefuse pins the same
// refusal on the two snapshot-side gates: DB.Snapshot issued from
// inside a live View while DB.Close is pending, and Snapshot.View
// issued from inside a live Snapshot.View while that snapshot's Close
// is pending. Each returns its closed error at once; the timeout arms
// are what a blocking take fails.
func TestNestedSnapshotAcquisitionsUnderPendingCloseRefuse(t *testing.T) {
	// Snapshot.View nested under a pending Snapshot.Close.
	db, _ := openTemp(t, Options{})
	sn, err := db.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sn.Close() }()
	started, gate := make(chan struct{}), make(chan struct{})
	var gateOnce1 sync.Once
	releaseGate1 := func() { gateOnce1.Do(func() { close(gate) }) }
	defer releaseGate1()
	var inner error
	outerDone := make(chan error, 1)
	go func() {
		outerDone <- sn.View(func(*Tx) error {
			close(started)
			<-gate
			deadline := time.Now().Add(5 * time.Second)
			for inner == nil {
				inner = sn.View(func(*Tx) error { return nil })
				if inner == nil && time.Now().After(deadline) {
					return errors.New("the snapshot Close never became pending")
				}
			}
			return nil
		})
	}()
	<-started
	closeDone := make(chan error, 1)
	go func() { closeDone <- sn.Close() }()
	time.Sleep(20 * time.Millisecond)
	releaseGate1()
	select {
	case err := <-closeDone:
		if err != nil {
			t.Fatalf("Snapshot.Close: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("a nested Snapshot.View deadlocked against the pending Snapshot.Close")
	}
	if err := <-outerDone; err != nil {
		t.Fatal(err)
	}
	if !errors.Is(inner, ErrSnapshotClosed) {
		t.Fatalf("nested Snapshot.View under a pending Close = %v, want ErrSnapshotClosed", inner)
	}

	// DB.Snapshot issued from inside a View under a pending DB.Close.
	started, gate2 := make(chan struct{}), make(chan struct{})
	var gateOnce2 sync.Once
	releaseGate2 := func() { gateOnce2.Do(func() { close(gate2) }) }
	defer releaseGate2()
	var acquire error
	outerDone = make(chan error, 1)
	go func() {
		outerDone <- db.View(func(*Tx) error {
			close(started)
			<-gate2
			deadline := time.Now().Add(5 * time.Second)
			for acquire == nil {
				var got *Snapshot
				got, acquire = db.Snapshot()
				if acquire == nil {
					got.Close() // the Close had not reached the gate yet
					if time.Now().After(deadline) {
						return errors.New("the Close never became pending")
					}
				}
			}
			return nil
		})
	}()
	<-started
	closeDone = make(chan error, 1)
	go func() { closeDone <- db.Close() }()
	time.Sleep(20 * time.Millisecond)
	releaseGate2()
	select {
	case err := <-closeDone:
		if err != nil {
			t.Fatalf("Close: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("a nested Snapshot acquisition deadlocked against the pending Close")
	}
	if err := <-outerDone; err != nil {
		t.Fatal(err)
	}
	if !errors.Is(acquire, ErrClosed) {
		t.Fatalf("Snapshot() under a pending Close = %v, want ErrClosed", acquire)
	}
}

// TestFailedBarrierRefusesUntilReopen pins REQ-format-failed-barrier at
// the public surface: after a checkpoint's barrier fails in anchored
// sync, Checkpoint, Update, View, and Snapshot refuse with ErrFaulted,
// Close reports it, and a reopen serves the last anchor again.
func TestFailedBarrierRefusesUntilReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "db")
	osv, err := pager.CreateOSVFS(path)
	if err != nil {
		t.Fatal(err)
	}
	fv := &faultVFS{VFS: osv}
	db, err := openOrCreateWithVFS(path, Options{Anchored: true}, fv)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.CreateTree("t", TreeConfig{})
		if err != nil {
			return err
		}
		return tr.Put([]byte("k"), []byte("anchored"))
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Checkpoint(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.Tree("t")
		if err != nil {
			return err
		}
		return tr.Put([]byte("k"), []byte("unanchored"))
	}); err != nil {
		t.Fatal(err)
	}
	fv.failSync.Store(true)
	if err := db.Checkpoint(context.Background()); !errors.Is(err, ErrFaulted) {
		t.Fatalf("checkpoint under the fault = %v, want ErrFaulted", err)
	}
	fv.failSync.Store(false)
	for name, op := range map[string]func() error{
		"checkpoint": func() error { return db.Checkpoint(context.Background()) },
		"update":     func() error { return db.Update(context.Background(), func(*Tx) error { return nil }) },
		"view":       func() error { return db.View(func(*Tx) error { return nil }) },
		"snapshot":   func() error { _, err := db.Snapshot(); return err },
	} {
		if err := op(); !errors.Is(err, ErrFaulted) {
			t.Fatalf("%s after the fault = %v, want ErrFaulted", name, err)
		}
	}
	if err := db.Close(); !errors.Is(err, ErrFaulted) {
		t.Fatalf("close after the fault = %v, want ErrFaulted", err)
	}
	db, err = openOrCreate(path, Options{Anchored: true})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer db.Close()
	if err := db.View(func(tx *Tx) error {
		tr, err := tx.Tree("t")
		if err != nil {
			return err
		}
		v, ok, err := tr.Get([]byte("k"))
		if err != nil || !ok || string(v) != "anchored" {
			return fmt.Errorf("reopened state k = %q,%v,%v want the anchor's value", v, ok, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// TestFailedSlotBarrierRefusesQueuedUpdates pins REQ-format-failed-barrier
// at the public surface in every-commit sync, and the batch-level
// refusal: a commit's slot barrier fails while further Updates are
// already queued behind it; the faulting commit's caller gets
// ErrFaulted, the queued closures never run (they would read pages the
// failed writeback dropped), every later admission refuses, and Close
// reports the fault.
func TestFailedSlotBarrierRefusesQueuedUpdates(t *testing.T) {
	path := filepath.Join(t.TempDir(), "db")
	osv, err := pager.CreateOSVFS(path)
	if err != nil {
		t.Fatal(err)
	}
	fv := &faultVFS{VFS: osv}
	db, err := openOrCreateWithVFS(path, Options{}, fv)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Update(context.Background(), func(tx *Tx) error {
		_, err := tx.CreateTree("t", TreeConfig{})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	// The faulting batch holds the committer at a gate while two more
	// Updates queue behind it; then its data barrier passes and its
	// slot barrier fails.
	gateIn, gateOut := make(chan struct{}), make(chan struct{})
	var closeGateOnce sync.Once
	releaseGateOut := func() { closeGateOnce.Do(func() { close(gateOut) }) }
	defer releaseGateOut()
	faulting := make(chan error, 1)
	go func() {
		faulting <- db.Update(context.Background(), func(tx *Tx) error {
			tr, err := tx.Tree("t")
			if err != nil {
				return err
			}
			close(gateIn)
			<-gateOut
			return tr.Put([]byte("k"), []byte("faulting"))
		})
	}()
	<-gateIn
	var ran atomic.Int32
	queued := make(chan error, 2)
	for i := 0; i < 2; i++ {
		go func() {
			queued <- db.Update(context.Background(), func(*Tx) error { ran.Add(1); return nil })
		}()
	}
	// Both are in the queue before the gate opens: the committer is
	// inside the faulting closure, so nothing else can drain it. The
	// backlog counts the faulting batch itself (applying), so two
	// queued Updates read as three.
	backlogDeadline := time.Now().Add(5 * time.Second)
	for db.Stats().WriteBacklog < 3 {
		if time.Now().After(backlogDeadline) {
			t.Fatalf("timed out waiting for WriteBacklog >= 3 (got %d)", db.Stats().WriteBacklog)
		}
		time.Sleep(time.Millisecond)
	}
	fv.skipSyncs.Store(1)
	fv.failSync.Store(true)
	releaseGateOut()
	if err := <-faulting; !errors.Is(err, ErrFaulted) {
		t.Fatalf("the faulting commit = %v, want ErrFaulted", err)
	}
	for i := 0; i < 2; i++ {
		if err := <-queued; !errors.Is(err, ErrFaulted) {
			t.Fatalf("queued update = %v, want ErrFaulted", err)
		}
	}
	if n := ran.Load(); n != 0 {
		t.Fatalf("%d queued closures ran over the faulted engine", n)
	}
	fv.failSync.Store(false)
	if err := db.View(func(*Tx) error { return nil }); !errors.Is(err, ErrFaulted) {
		t.Fatalf("view after the fault = %v, want ErrFaulted", err)
	}
	if err := db.Close(); !errors.Is(err, ErrFaulted) {
		t.Fatalf("close after the fault = %v, want ErrFaulted", err)
	}
	db, err = openOrCreate(path, Options{})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer db.Close()
	if err := db.View(func(tx *Tx) error {
		tr, err := tx.Tree("t")
		if err != nil {
			return err
		}
		// The faulting commit's data barrier returned and the reopen
		// made its slot durable: its state is what serves.
		v, ok, err := tr.Get([]byte("k"))
		if err != nil || !ok || string(v) != "faulting" {
			return fmt.Errorf("reopened state k = %q,%v,%v", v, ok, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// TestScopedCreatesFoldFromEveryWorker pins the group transaction's
// registry posture: a tree created inside a scoped closure reaches
// the registry through the leader — as a create intent when it stays
// empty, through the root fold when it was written — from every
// worker of a partitioned batch, never through a worker's own
// registry.
func TestScopedCreatesFoldFromEveryWorker(t *testing.T) {
	db, _ := openTemp(t, Options{})
	defer db.Close()
	if err := db.Update(context.Background(), func(tx *Tx) error {
		for _, n := range []string{"a", "b"} {
			if _, err := tx.CreateTree(n, TreeConfig{}); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	na, nb := "a0", "b0"
	// One worker writes into its new tree (registered by the root
	// fold), the other leaves it empty (registered by the create
	// intent alone): both paths must reach the leader.
	create := func(scope, name string, write bool) func() error {
		return func() error {
			return db.UpdateScoped(context.Background(), []string{scope, name}, func(tx *Tx) error {
				tr, err := tx.CreateTree(name, TreeConfig{})
				if err != nil || !write {
					return err
				}
				return tr.Put([]byte("k"), []byte(name))
			})
		}
	}
	if !runCoScoped(t, db, []func() error{create("a", na, true), create("b", nb, false)}) {
		t.Fatal("scoped creates did not partition")
	}
	if err := db.View(func(tx *Tx) error {
		for _, n := range []string{na, nb} {
			tr, err := tx.Tree(n)
			if err != nil {
				return fmt.Errorf("%s after its scoped create: %w", n, err)
			}
			v, ok, err := tr.Get([]byte("k"))
			if err != nil || ok != (n == na) || (ok && string(v) != n) {
				return fmt.Errorf("%s = %q,%v,%v", n, v, ok, err)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// TestScopedReadsVerifyExtentRuns pins the worker shard's overflow-run
// verification: a scoped closure reading a value it wrote in the same
// closure reads it back whole (the run is the shard's own, not yet
// digested), and a scoped closure reading a committed run whose
// follower rotted on disk gets ErrCorrupt — the shard verifies a
// committed run once, through the pager's shared dedup, and serves
// nothing it has not verified.
func TestScopedReadsVerifyExtentRuns(t *testing.T) {
	db, path := openTemp(t, Options{})
	big := bytes.Repeat([]byte{0xd7}, 2*4096+33)
	fresh := bytes.Repeat([]byte{0xd8}, 2*4096+33)
	if err := db.Update(context.Background(), func(tx *Tx) error {
		for _, n := range []string{"t", "u"} {
			if _, err := tx.CreateTree(n, TreeConfig{}); err != nil {
				return err
			}
		}
		tr, err := tx.Tree("t")
		if err != nil {
			return err
		}
		return tr.Put([]byte("big"), big)
	}); err != nil {
		t.Fatal(err)
	}
	var readErr error
	var wrote []byte
	if !runCoScoped(t, db, []func() error{
		func() error {
			return db.UpdateScoped(context.Background(), []string{"t"}, func(tx *Tx) error {
				tr, err := tx.Tree("t")
				if err != nil {
					return err
				}
				v, ok, err := tr.Get([]byte("big"))
				if err != nil || !ok {
					readErr = fmt.Errorf("committed extent through the shard: %v %v", ok, err)
					return nil
				}
				wrote = append([]byte(nil), v...)
				return nil
			})
		},
		func() error {
			return db.UpdateScoped(context.Background(), []string{"u"}, func(tx *Tx) error {
				tr, err := tx.Tree("u")
				if err != nil {
					return err
				}
				if err := tr.Put([]byte("fresh"), fresh); err != nil {
					return err
				}
				v, ok, err := tr.Get([]byte("fresh"))
				if err != nil || !ok || !bytes.Equal(v, fresh) {
					readErr = fmt.Errorf("own fresh extent through the shard: %v %v", ok, err)
				}
				return nil
			})
		},
	}) {
		t.Fatal("scoped updates did not partition")
	}
	if readErr != nil || !bytes.Equal(wrote, big) {
		t.Fatalf("scoped reads: %v (committed value read back %d bytes)", readErr, len(wrote))
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	rotOverflowFollower(t, path, 0xd7)
	db2, err := openOrCreate(path, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	if err := db2.Update(context.Background(), func(tx *Tx) error {
		_, err := tx.CreateTree("w", TreeConfig{})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	readErr = nil
	if !runCoScoped(t, db2, []func() error{
		func() error {
			return db2.UpdateScoped(context.Background(), []string{"t"}, func(tx *Tx) error {
				tr, err := tx.Tree("t")
				if err != nil {
					return err
				}
				_, _, readErr = tr.Get([]byte("big"))
				return nil
			})
		},
		func() error {
			return db2.UpdateScoped(context.Background(), []string{"w"}, func(tx *Tx) error {
				tr, err := tx.Tree("w")
				if err != nil {
					return err
				}
				return tr.Put([]byte("k"), []byte("v"))
			})
		},
	}) {
		t.Fatal("scoped updates did not partition")
	}
	if !errors.Is(readErr, ErrCorrupt) || !errors.Is(readErr, ErrDigest) {
		t.Fatalf("rotten follower through the shard: %v, want ErrCorrupt with the digest kind", readErr)
	}
}

// rotOverflowFollower corrupts one byte in the second follower of the
// closed-or-open store's overflow run whose first follower begins with fill —
// the run holding a value of that byte — in place through the file so the
// shared mapping sees the rot and the run's digest fails on a fresh open.
func rotOverflowFollower(t *testing.T, path string, fill byte) {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	const ps = 4096
	for off := 2 * ps; off+3*ps <= len(raw); off += ps {
		if node.TypeOf(raw[off:off+ps]) == node.PageOverflowHead && raw[off+ps] == fill {
			rotAt(t, path, node.UnitID(off/ps+2), 70, []byte{raw[off+2*ps+70] ^ 0xff})
			return
		}
	}
	t.Fatalf("no overflow run holding %#x found", fill)
}

// TestRetainedGroupHandleRefusesForever pins REQ-batch-handle-lifetime
// on partitioned scoped updates: a tree handle kept out of a group
// closure is nil-poisoned when the group's transaction releases after
// the fold, so post-closure use panics until a later parallel batch
// reuses the pooled handle (and panics deterministically forever under
// -race, where handles are never pooled).
func TestRetainedGroupHandleRefusesForever(t *testing.T) {
	db, _ := openTemp(t, Options{})
	defer db.Close()
	if err := db.Update(context.Background(), func(tx *Tx) error {
		for _, n := range []string{"a", "b"} {
			if _, err := tx.CreateTree(n, TreeConfig{}); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	var kept *Tree
	if !runCoScoped(t, db, []func() error{
		func() error {
			return db.UpdateScoped(context.Background(), []string{"a"}, func(tx *Tx) error {
				tr, err := tx.Tree("a")
				if err != nil {
					return err
				}
				kept = tr
				return tr.Put([]byte("k"), []byte("v"))
			})
		},
		func() error {
			return db.UpdateScoped(context.Background(), []string{"b"}, func(tx *Tx) error {
				tr, err := tx.Tree("b")
				if err != nil {
					return err
				}
				return tr.Put([]byte("k"), []byte("v"))
			})
		},
	}) || kept == nil {
		t.Fatal("scoped updates did not partition")
	}
	// A later batch, so the kept handle's refusal is observed after
	// the engine moved on, not only at the fold.
	if err := db.Update(context.Background(), func(*Tx) error { return nil }); err != nil {
		t.Fatal(err)
	}
	for _, op := range []struct {
		name string
		fn   func()
	}{
		{"Get", func() { _, _, _ = kept.Get([]byte("k")) }},
		{"Put", func() { _ = kept.Put([]byte("k"), []byte("w")) }},
		{"Cursor", func() { kept.Cursor().First() }},
	} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("%s on a handle kept out of a group closure did not refuse", op.name)
				}
			}()
			op.fn()
		}()
	}
}

// TestPublicationFailureFailsEveryClosureOfTheBatch pins
// REQ-batch-publication-failure over the real pager: the registry
// leaf verified this open whose data end rots past the content
// afterwards — the registry's readers parse it, the write that
// publishes a batch is refused when it takes the leaf's copy. The
// serial arm: one update, refused at the registry flush. The
// partitioned arm: two scoped closures co-batched, each successful
// on its own shard, refused at the leader's fold — both told of the
// failure, nothing of either published. On a checksummed store the
// copy's digest answers (ErrDigest); without checksums its structure
// (ErrStructure). Nothing latches: a read serves the state before
// the batch, and the next batch is admitted and judged on its own.
func TestPublicationFailureFailsEveryClosureOfTheBatch(t *testing.T) {
	for _, store := range []struct {
		name string
		opt  Options
		kind error
	}{
		{"checksummed", Options{}, ErrDigest},
		{"no-checksums", Options{NoChecksums: true}, ErrStructure},
	} {
		for _, arm := range []string{"flush", "fold"} {
			t.Run(store.name+"/"+arm, func(t *testing.T) {
				db, path := openTemp(t, store.opt)
				defer db.Close()
				if err := db.Update(context.Background(), func(tx *Tx) error {
					for _, n := range []string{"a", "b"} {
						tr, err := tx.CreateTree(n, TreeConfig{})
						if err != nil {
							return err
						}
						if err := tr.Put([]byte("k"), []byte("old")); err != nil {
							return err
						}
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				commits := db.Stats().Commits
				// The registry leaf's data end rotted past the page after
				// its commit verified it: the readers parse it, the
				// publishing write's copy is refused.
				regLeaf := db.committed.Load().Root()
				var sound [2]byte
				if err := db.View(func(tx *Tx) error {
					copy(sound[:], tx.r.Run(regLeaf, 1)[6:8])
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				rotAt(t, path, regLeaf, 6, []byte{0xFF, 0xFF})
				put := func(name string) func(tx *Tx) error {
					return func(tx *Tx) error {
						tr, err := tx.Tree(name)
						if err != nil {
							return err
						}
						return tr.Put([]byte("k"), []byte("new"))
					}
				}
				var errA, errB, errCkpt error
				switch arm {
				case "flush":
					// The update and a checkpoint co-batched — the stall
					// batch and then exactly one more, so the rider shared
					// the refused batch — the update refused at the flush,
					// the rider judged on its own.
					runCoBatched(t, db, []func() error{
						func() error { errA = db.Update(context.Background(), put("a")); return nil },
						func() error { errCkpt = db.Checkpoint(context.Background()); return nil },
					})
					errB = db.Update(context.Background(), put("b"))
				case "fold":
					// The two scoped closures and a checkpoint co-batched:
					// the batch partitioned, and it was the stall batch's
					// one successor, so the rider shared it.
					if !runCoScoped(t, db, []func() error{
						func() error { errA = db.UpdateScoped(context.Background(), []string{"a"}, put("a")); return nil },
						func() error { errB = db.UpdateScoped(context.Background(), []string{"b"}, put("b")); return nil },
						func() error { errCkpt = db.Checkpoint(context.Background()); return nil },
					}) {
						t.Fatal("the scoped updates and the checkpoint did not partition")
					}
				}
				verdictIs(t, "closure a of the refused batch", errA, store.kind)
				verdictIs(t, "closure b of the refused batch", errB, store.kind)
				// The riding checkpoint is judged on its own: the failed
				// batch left it nothing to cover, nothing is latched, so
				// it covers what was accepted before it and succeeds.
				if errCkpt != nil {
					t.Fatalf("the checkpoint riding the refused batch = %v, want nil: it covers every commit accepted before it", errCkpt)
				}
				if got := db.Stats().Commits; got != commits {
					t.Fatalf("the refused batch published: commits %d -> %d", commits, got)
				}
				if err := db.p.Faulted(); err != nil {
					t.Fatalf("the refused publication latched: %v", err)
				}
				if err := db.View(func(tx *Tx) error {
					for _, n := range []string{"a", "b"} {
						tr, err := tx.Tree(n)
						if err != nil {
							return err
						}
						v, ok, err := tr.Get([]byte("k"))
						if err != nil || !ok || string(v) != "old" {
							return fmt.Errorf("tree %s after the refused batch: %q %v %v", n, v, ok, err)
						}
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				// The medium healed: the next batch is admitted and
				// commits over a pager the refused batch left clean — no
				// page of the refused batch outlives it (the leak sweep
				// over the committed state finds nothing) and no
				// retirement of its does (the scrub finds every page
				// sound and referenced).
				rotAt(t, path, regLeaf, 6, sound[:])
				if err := db.Update(context.Background(), put("a")); err != nil {
					t.Fatalf("the batch after the heal: %v", err)
				}
				if err := db.View(func(tx *Tx) error {
					for n, want := range map[string]string{"a": "new", "b": "old"} {
						tr, err := tx.Tree(n)
						if err != nil {
							return err
						}
						v, ok, err := tr.Get([]byte("k"))
						if err != nil || !ok || string(v) != want {
							return fmt.Errorf("tree %s after the healed commit: %q %v %v, want %q", n, v, ok, err, want)
						}
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				if swept, err := db.SweepLeaked(context.Background()); err != nil || swept != 0 {
					t.Fatalf("the refused batch leaked %d units (err %v): an abandoned batch must release every page it allocated", swept, err)
				}
				// A retirement of the refused batch — b's leaf, retired by
				// its closure's shadow — would be served to the churn
				// below while b still references it; b reads through.
				for i := 0; i < 4; i++ {
					if err := db.Update(context.Background(), func(tx *Tx) error {
						tr, err := tx.Tree("a")
						if err != nil {
							return err
						}
						return tr.Put([]byte(fmt.Sprintf("churn-%d", i)), bytes.Repeat([]byte{'c'}, 1500))
					}); err != nil {
						t.Fatalf("churn %d after the refused batch: %v", i, err)
					}
				}
				if err := db.View(func(tx *Tx) error {
					tr, err := tx.Tree("b")
					if err != nil {
						return err
					}
					v, ok, err := tr.Get([]byte("k"))
					if err != nil || !ok || string(v) != "old" {
						return fmt.Errorf("tree b after churn over the refused batch's retirements: %q %v %v", v, ok, err)
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				if _, err := db.Scrub(context.Background()); err != nil {
					t.Fatalf("the scrub after the refused batch: %v", err)
				}
				if st := db.Stats(); st.ScrubFaults != 0 {
					t.Fatalf("the scrub after the refused batch found %d faults", st.ScrubFaults)
				}
			})
		}
	}
}

// TestOfflineCopyOpensToTheClosedState pins REQ-core-offline-copy in
// both sync modes: a byte-for-byte copy of a closed store file opens
// to the state the source was closed at — the file is the whole
// store, the lock leaves nothing in it, Close's checkpoint carries
// the un-checkpointed commits — and the source opens unchanged
// beside it.
func TestOfflineCopyOpensToTheClosedState(t *testing.T) {
	for _, mode := range []struct {
		name string
		opt  Options
	}{{"every-commit", Options{}}, {"anchored", Options{Anchored: true}}} {
		t.Run(mode.name, func(t *testing.T) { offlineCopyOpensToTheClosedState(t, mode.opt) })
	}
}

// offlineCopyOpensToTheClosedState is the pin's body: under anchored
// sync the last commits are never checkpointed before Close, so
// Close's own checkpoint is what the copy must carry.
func offlineCopyOpensToTheClosedState(t *testing.T, opt Options) {
	db, path := openTemp(t, opt)
	for i := 0; i < 3; i++ {
		if err := db.Update(context.Background(), func(tx *Tx) error {
			tr, err := tx.CreateTree(fmt.Sprintf("t%d", i), TreeConfig{})
			if err != nil {
				return err
			}
			for k := 0; k < 200; k++ {
				if err := tr.Put([]byte(fmt.Sprintf("k%04d", k)), bytes.Repeat([]byte{byte('a' + i)}, 50)); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.Tree("t1")
		if err != nil {
			return err
		}
		return tr.DeleteRange([]byte("k0050"), []byte("k0150"))
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	src, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	copyPath := filepath.Join(t.TempDir(), "copy.pando")
	if err := os.WriteFile(copyPath, src, 0o644); err != nil {
		t.Fatal(err)
	}
	read := func(t *testing.T, p string) map[string]int {
		db, err := openOrCreate(p, Options{})
		if err != nil {
			t.Fatalf("open %s: %v", p, err)
		}
		defer db.Close()
		out := map[string]int{}
		if err := db.View(func(tx *Tx) error {
			for i := 0; i < 3; i++ {
				name := fmt.Sprintf("t%d", i)
				tr, err := tx.Tree(name)
				if err != nil {
					return err
				}
				c := tr.Cursor()
				for ok := c.First(); ok; ok = c.Next() {
					out[name]++
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		return out
	}
	want := map[string]int{"t0": 200, "t1": 100, "t2": 200}
	if got := read(t, copyPath); !reflect.DeepEqual(got, want) {
		t.Fatalf("the copy opened to %v, want the closed state %v", got, want)
	}
	if got := read(t, path); !reflect.DeepEqual(got, want) {
		t.Fatalf("the source after the copy opened to %v, want %v", got, want)
	}
}

// windowCountingVFS forwards the OS vfs's map-write window capability
// and counts the windows opened through it; cow makes it report a
// copy-on-write allocation. Embedding the VFS interface hides the OS
// vfs's advisory hint capability, which this test does not need.
type windowCountingVFS struct {
	pager.VFS
	w interface {
		OSPageSize() int64
		WindowOpen(m []byte, off, length int64) error
		WindowClose(m []byte, off, length int64) error
	}
	cow   bool
	opens atomic.Int64
}

func (v *windowCountingVFS) OSPageSize() int64             { return v.w.OSPageSize() }
func (v *windowCountingVFS) AllocationIsCopyOnWrite() bool { return v.cow }
func (v *windowCountingVFS) WindowOpen(m []byte, off, length int64) error {
	v.opens.Add(1)
	return v.w.WindowOpen(m, off, length)
}
func (v *windowCountingVFS) WindowClose(m []byte, off, length int64) error {
	return v.w.WindowClose(m, off, length)
}

// TestWindowPolicySelectsThePath pins Options.WriteWindows
// (REQ-reclaim-space-edges): a bulk load and a large value, which
// write through map-write windows where the platform offers them,
// open windows under WriteWindowsAuto on this filesystem and under
// WriteWindowsOn over a vfs reporting copy-on-write allocation, and none
// under WriteWindowsAuto over that vfs or under WriteWindowsOff anywhere; the
// store reads back identical either way.
func TestWindowPolicySelectsThePath(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("OS write windows require Linux mprotect")
	}
	load := func(t *testing.T, policy WriteWindowPolicy, cow bool) (loadOpens, putOpens int64, got map[string]int) {
		path := filepath.Join(t.TempDir(), "db.pando")
		osv, err := pager.CreateOSVFS(path)
		if err != nil {
			t.Fatal(err)
		}
		v := &windowCountingVFS{VFS: osv, cow: cow}
		v.w = any(osv).(interface {
			OSPageSize() int64
			WindowOpen(m []byte, off, length int64) error
			WindowClose(m []byte, off, length int64) error
		})
		db, err := openOrCreateWithVFS(path, Options{WriteWindows: policy}, v)
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		if err := db.Update(context.Background(), func(tx *Tx) error {
			tr, err := tx.CreateTree("bulk", TreeConfig{})
			if err != nil {
				return err
			}
			i := 0
			if err := tr.Load(func() ([]byte, []byte, bool, error) {
				if i == 4000 {
					return nil, nil, false, nil
				}
				i++
				return []byte(fmt.Sprintf("k%06d", i)), bytes.Repeat([]byte{'v'}, 100), true, nil
			}); err != nil {
				return err
			}
			loadOpens = v.opens.Load()
			big, err := tx.CreateTree("big", TreeConfig{})
			if err != nil {
				return err
			}
			if err := big.Put([]byte("k"), bytes.Repeat([]byte{'b'}, 256<<10)); err != nil {
				return err
			}
			putOpens = v.opens.Load() - loadOpens
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		got = map[string]int{}
		if err := db.View(func(tx *Tx) error {
			tr, err := tx.Tree("bulk")
			if err != nil {
				return err
			}
			c := tr.Cursor()
			for ok := c.First(); ok; ok = c.Next() {
				got["bulk"]++
			}
			big, err := tx.Tree("big")
			if err != nil {
				return err
			}
			val, ok, err := big.Get([]byte("k"))
			if err != nil || !ok {
				return fmt.Errorf("big: %v %v", ok, err)
			}
			got["big"] = len(val)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		return loadOpens, putOpens, got
	}
	var want map[string]int
	for _, arm := range []struct {
		name     string
		policy   WriteWindowPolicy
		cow      bool
		windowed bool
	}{
		{"auto on this filesystem", WriteWindowsAuto, false, true},
		{"auto over copy-on-write allocation", WriteWindowsAuto, true, false},
		{"off", WriteWindowsOff, false, false},
		{"on over copy-on-write allocation", WriteWindowsOn, true, true},
	} {
		t.Run(arm.name, func(t *testing.T) {
			loadOpens, putOpens, got := load(t, arm.policy, arm.cow)
			if arm.windowed && (loadOpens == 0 || putOpens == 0) {
				t.Fatalf("the windowed path opened %d windows for the bulk load and %d for the large value, want both above zero", loadOpens, putOpens)
			}
			if !arm.windowed && loadOpens+putOpens != 0 {
				t.Fatalf("the slab path opened %d windows for the bulk load and %d for the large value, want none", loadOpens, putOpens)
			}
			if want == nil {
				want = got
			} else if !reflect.DeepEqual(got, want) {
				t.Fatalf("read back %v, the first arm %v", got, want)
			}
		})
	}
}

// TestOpenRefusesAnUnknownWindowPolicy pins Options.WriteWindows' domain:
// a value outside the three policies is refused at Open and creates
// nothing — never defaulted to the window path, the unsafe direction
// on the filesystems the policy exists to refuse.
func TestOpenRefusesAnUnknownWindowPolicy(t *testing.T) {
	path := filepath.Join(t.TempDir(), "db.pando")
	if _, err := openOrCreate(path, Options{WriteWindows: WriteWindowPolicy(3)}); err == nil || !strings.Contains(err.Error(), "unknown window policy 3") {
		t.Fatalf("Open with an unknown window policy = %v, want a refusal naming it", err)
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the refused open left %v", err)
	}
}

// TestRetainedCursorPanicsAfterReleaseAndDrop verifies REQ-batch-handle-lifetime
// on Cursor handles: a Cursor retained past View, Update, or DropTree panics
// immediately on use rather than reading unpinned snapshot memory.
func TestRetainedCursorPanicsAfterReleaseAndDrop(t *testing.T) {
	mustPanic := func(name string, fn func()) {
		t.Helper()
		defer func() {
			if recover() == nil {
				t.Fatalf("%s: retained cursor did not panic", name)
			}
		}()
		fn()
	}

	db, _ := openTemp(t, Options{})
	defer db.Close()
	if err := db.Update(context.Background(), func(tx *Tx) error {
		for _, name := range []string{"t", "dropme"} {
			tr, err := tx.CreateTree(name, TreeConfig{})
			if err != nil {
				return err
			}
			for i := 0; i < 16; i++ {
				if err := tr.Put([]byte(fmt.Sprintf("k%02d", i)), []byte("v")); err != nil {
					return err
				}
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	var leakedView *Cursor
	var leakedTree *Tree
	if err := db.View(func(tx *Tx) error {
		tr, err := tx.Tree("t")
		if err != nil {
			return err
		}
		leakedTree = tr
		leakedView = tr.Cursor()
		if !leakedView.First() {
			t.Fatal("expected entry")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	mustPanic("post-View Key", func() { _ = leakedView.Key() })
	mustPanic("post-View Next", func() { _ = leakedView.Next() })
	mustPanic("post-View SeekGE", func() { _ = leakedView.SeekGE([]byte("k01")) })
	mustPanic("post-View SetSuffixBounds", func() { leakedView.SetSuffixBounds(nil, nil) })
	mustPanic("post-View EstimateSpan", func() { _, _ = leakedTree.EstimateSpan([]byte("z"), []byte("a")) })

	var leakedUpdate *Cursor
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.Tree("dropme")
		if err != nil {
			return err
		}
		droppedCur := tr.Cursor()
		if !droppedCur.First() {
			t.Fatal("expected entry before drop")
		}
		if err := tx.DropTree("dropme"); err != nil {
			return err
		}
		mustPanic("post-DropTree Valid", func() { _ = droppedCur.Valid() })
		mustPanic("post-DropTree First", func() { _ = droppedCur.First() })

		tr2, err := tx.Tree("t")
		if err != nil {
			return err
		}
		leakedUpdate = tr2.Cursor()
		_ = leakedUpdate.First()
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	mustPanic("post-Update Value", func() { _, _ = leakedUpdate.Value() })
}

// TestWarmViewZeroAllocs verifies that warm View point reads, correlated
// leaf-hint reads, and cursor scans/seeks allocate 0 B/op across plain,
// buffered, and sidecar-buffered trees when handle pooling is active (!race).
func TestWarmViewZeroAllocs(t *testing.T) {
	if freshHandles {
		t.Skip("handle pooling intentionally disabled under -race")
	}
	db, _ := openTemp(t, Options{})
	defer db.Close()

	shapes := []struct {
		name string
		cfg  TreeConfig
		n    int
	}{
		{"plain-ivl", TreeConfig{SuffixWidth: 8, Leaf: LeafInterleaved, Branch: BranchPlain}, 600},
		{"plain-seg", TreeConfig{SuffixWidth: 8, Leaf: LeafSegregated, Branch: BranchSegregated}, 600},
		{"buffered", TreeConfig{SuffixWidth: 8, Leaf: LeafSegregated, Branch: BranchBuffered, BufferFence: true}, 600},
		{"buffered-sidecar", TreeConfig{SuffixWidth: 8, Leaf: LeafSegregated, Branch: BranchBuffered, BufferFence: true, SidecarDepth: 2}, 1500},
	}
	for _, s := range shapes {
		if err := db.Update(context.Background(), func(tx *Tx) error {
			tr, err := tx.CreateTree(s.name, s.cfg)
			if err != nil {
				return err
			}
			for i := 0; i < s.n; i++ {
				for v := 1; v <= 2; v++ {
					k := fmt.Sprintf("key/%06d\x00\x00\x00\x00\x00\x00\x00%c", i, byte(v))
					if err := tr.Put([]byte(k), []byte("value-payload-bytes")); err != nil {
						return err
					}
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}

	probeA := []byte("key/000050\x00\x00\x00\x00\x00\x00\x00\x01")
	probeB := []byte("key/000051\x00\x00\x00\x00\x00\x00\x00\x01")
	sfxMin := []byte("\x00\x00\x00\x00\x00\x00\x00\x02")
	sfxMax := []byte("\x00\x00\x00\x00\x00\x00\x00\x02")
	for _, s := range shapes {
		t.Run(s.name, func(t *testing.T) {
			allocs := testing.AllocsPerRun(50, func() {
				if err := db.View(func(tx *Tx) error {
					tr, err := tx.Tree(s.name)
					if err != nil {
						return err
					}
					if _, err := tr.EstimateSpan(probeA, probeB); err != nil {
						return err
					}
					if _, ok, err := tr.Get(probeA); err != nil || !ok {
						return fmt.Errorf("Get A: %v, %v", ok, err)
					}
					if _, ok, err := tr.Get(probeB); err != nil || !ok {
						return fmt.Errorf("Get B: %v, %v", ok, err)
					}
					c := tr.Cursor()
					if !c.SeekGE(probeA) {
						return fmt.Errorf("SeekGE missed")
					}
					// Cross multiple restart groups, leaves, window widenings,
					// and buffered child frontiers.
					for step := 0; step < 200 && c.Valid(); step++ {
						_ = c.Key()
						if _, err := c.Value(); err != nil {
							return err
						}
						c.Next()
					}
					if !c.SeekGE(probeA) {
						return fmt.Errorf("SeekGE NextLogical missed")
					}
					for step := 0; step < 60 && c.Valid(); step++ {
						_ = c.Key()
						c.NextLogical()
					}
					c.SetSuffixBounds(sfxMin, sfxMax)
					if !c.SeekGE(probeA) {
						return fmt.Errorf("SeekGE suffix missed")
					}
					for step := 0; step < 60 && c.Valid(); step++ {
						_ = c.Key()
						c.Next()
					}
					c.SetSuffixBounds(nil, nil)
					c.SetPrefix(probeA[:7])
					for ok := c.First(); ok; ok = c.Next() {
						_ = c.Key()
					}
					c.SetBounds(probeA, probeB)
					for ok := c.First(); ok; ok = c.Next() {
						_ = c.Key()
					}
					c.SetBounds(nil, nil)
					if !c.First() || !c.Last() || !c.SeekLT(probeB) {
						return fmt.Errorf("reverse positioning failed")
					}
					for step := 0; step < 40 && c.Valid(); step++ {
						_ = c.Key()
						c.Prev()
					}
					return c.Err()
				}); err != nil {
					t.Fatal(err)
				}
			})
			if allocs != 0 {
				t.Fatalf("%s warm View allocs = %v, want 0", s.name, allocs)
			}
		})
	}
}

func TestEstimateSpanAndSuffixBoundsPublic(t *testing.T) {
	db, _ := openTemp(t, Options{})
	defer db.Close()

	const w = 13
	sfx := func(v byte) []byte {
		b := make([]byte, w)
		b[w-1] = v
		return b
	}
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.CreateTree("mvcc", TreeConfig{SuffixWidth: w, Leaf: LeafSegregated, Branch: BranchBuffered, BufferFence: true, SidecarDepth: 1})
		if err != nil {
			return err
		}
		if est, err := tr.EstimateSpan(nil, nil); err != nil || est != 0 {
			return fmt.Errorf("empty EstimateSpan = (%v, %v), want (0, nil)", est, err)
		}
		for i := 0; i < 400; i++ {
			k := append([]byte(fmt.Sprintf("k/%06d/", i)), sfx(byte(i%5))...)
			if err := tr.Put(k, []byte("val")); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	if err := db.View(func(tx *Tx) error {
		tr, err := tx.Tree("mvcc")
		if err != nil {
			return err
		}
		full, err := tr.EstimateSpan(nil, nil)
		if err != nil || full != 1 {
			return fmt.Errorf("full EstimateSpan = (%v, %v), want (1, nil)", full, err)
		}
		q1, err := tr.EstimateSpan([]byte("k/000100/"), []byte("k/000200/"))
		if err != nil {
			return err
		}
		q2, err := tr.EstimateSpan([]byte("k/000050/"), []byte("k/000350/"))
		if err != nil {
			return err
		}
		if q1 <= 0 || q1 > q2 || q2 > 1 {
			return fmt.Errorf("monotonicity failed: q1=%v q2=%v", q1, q2)
		}

		c := tr.Cursor()
		c.SetSuffixBounds(sfx(3), sfx(3))
		n := 0
		for ok := c.First(); ok; ok = c.Next() {
			n++
		}
		if c.Err() != nil || n != 80 {
			return fmt.Errorf("SetSuffixBounds(3, 3) count=%d err=%v, want 80 nil", n, c.Err())
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
