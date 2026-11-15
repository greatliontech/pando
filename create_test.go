package pando

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/greatliontech/pando/internal/file"
	"github.com/greatliontech/pando/internal/pager"
)

// slotsOf decodes both meta slots of the file at path: valid or not,
// and the meta each holds.
func slotsOf(t *testing.T, path string) (a, b file.Meta, okA, okB bool) {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(raw) < file.SlotBOffset+file.SlotSize {
		t.Fatalf("the file is %d bytes, shorter than its meta region", len(raw))
	}
	a, okA = file.DecodeMeta(raw[:file.SlotSize])
	b, okB = file.DecodeMeta(raw[file.SlotBOffset : file.SlotBOffset+file.SlotSize])
	return
}

func readKey(t *testing.T, db *DB, tree, key string) (string, bool) {
	t.Helper()
	var got string
	var ok bool
	if err := db.View(func(tx *Tx) error {
		tr, err := tx.Tree(tree)
		if err != nil {
			return err
		}
		v, found, err := tr.Get([]byte(key))
		if err != nil {
			return err
		}
		got, ok = string(v), found
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return got, ok
}

func putInit(tree, key, value string) func(*Tx) error {
	return func(tx *Tx) error {
		tr, err := tx.CreateTree(tree, TreeConfig{})
		if err != nil {
			return err
		}
		return tr.Put([]byte(key), []byte(value))
	}
}

// TestCreateRunsTheInitializerAsTheFirstCommit: the handle Create
// returns serves the initializer's state as the store's first commit
// — one commit, in slot A, slot B never written, durable when Create
// returns in both sync modes — and a reopen recovers it
// (REQ-core-create).
func TestCreateRunsTheInitializerAsTheFirstCommit(t *testing.T) {
	for _, anchored := range []bool{false, true} {
		t.Run(fmt.Sprintf("anchored=%v", anchored), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "db.pando")
			db, err := Create(path, Options{Anchored: anchored}, putInit("t", "k", "v"))
			if err != nil {
				t.Fatal(err)
			}
			if v, ok := readKey(t, db, "t", "k"); !ok || v != "v" {
				t.Fatalf("the returned handle reads %q %v, want the initializer's write", v, ok)
			}
			if s := db.Stats(); s.Commits != 1 {
				t.Fatalf("Commits after Create = %d, want the initializing commit alone", s.Commits)
			}
			// Durable at return: slot A names the initializing commit
			// on the platter while the handle is still open.
			a, _, okA, okB := slotsOf(t, path)
			if !okA || a.Seq != 1 || a.Root == 0 {
				t.Fatalf("slot A after Create = %+v valid=%v, want the initializing commit at seq 1", a, okA)
			}
			if okB {
				t.Fatal("slot B holds a valid meta: the creation wrote a slot of its own")
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			db, err = Open(path, Options{Anchored: anchored})
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			if v, ok := readKey(t, db, "t", "k"); !ok || v != "v" {
				t.Fatalf("the reopened store reads %q %v", v, ok)
			}
		})
	}
}

// TestCreateWithNoInitializerPublishesTheEmptyStore: a nil
// initializer, or one that writes nothing, still gets the first
// commit — the file is a store Open accepts, its one slot naming the
// empty state.
func TestCreateWithNoInitializerPublishesTheEmptyStore(t *testing.T) {
	for _, arm := range []struct {
		name string
		init func(*Tx) error
	}{
		{"nil", nil},
		{"writes-nothing", func(*Tx) error { return nil }},
	} {
		t.Run(arm.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "db.pando")
			db, err := Create(path, Options{}, arm.init)
			if err != nil {
				t.Fatal(err)
			}
			if s := db.Stats(); s.Commits != 1 {
				t.Fatalf("Commits = %d, want the empty first commit", s.Commits)
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			a, _, okA, okB := slotsOf(t, path)
			if !okA || a.Seq != 1 || a.Root != 0 || okB {
				t.Fatalf("slots after the empty creation: A %+v valid=%v, B valid=%v", a, okA, okB)
			}
			db, err = Open(path, Options{})
			if err != nil {
				t.Fatalf("Open of the empty store: %v", err)
			}
			db.Close()
		})
	}
}

// TestCreateRefusesAnExistingPath: whatever the path holds — a store,
// an empty file, a directory — Create refuses with fs.ErrExist and
// touches nothing: the bytes are the same after, and the store still
// opens.
func TestCreateRefusesAnExistingPath(t *testing.T) {
	dir := t.TempDir()
	store := filepath.Join(dir, "store")
	if db, err := Create(store, Options{}, putInit("t", "k", "v")); err != nil {
		t.Fatal(err)
	} else if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	empty := filepath.Join(dir, "empty")
	if err := os.WriteFile(empty, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	sub := filepath.Join(dir, "sub")
	if err := os.Mkdir(sub, 0o755); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{store, empty, sub} {
		before, _ := os.ReadFile(path)
		info, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		ran := false
		db, err := Create(path, Options{}, func(tx *Tx) error {
			ran = true
			return putInit("t", "k", "other")(tx)
		})
		if ran {
			t.Fatalf("Create over %s ran the initializer: refused before anything is written", filepath.Base(path))
		}
		noTemporaries(t, path)
		if !errors.Is(err, fs.ErrExist) {
			if db != nil {
				db.Close()
			}
			t.Fatalf("Create over %s = %v, want fs.ErrExist", filepath.Base(path), err)
		}
		after, _ := os.ReadFile(path)
		if !bytes.Equal(before, after) {
			t.Fatalf("Create over %s changed its bytes", filepath.Base(path))
		}
		if now, err := os.Stat(path); err != nil || now.IsDir() != info.IsDir() || now.Size() != info.Size() {
			t.Fatalf("Create over %s changed it: %v %v", filepath.Base(path), now, err)
		}
	}
	db, err := Open(store, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if v, ok := readKey(t, db, "t", "k"); !ok || v != "v" {
		t.Fatalf("the store after a refused Create reads %q %v", v, ok)
	}
}

// TestOpenNeverCreates: a missing path is refused with fs.ErrNotExist
// and stays missing; a file that is not a store — empty, or bytes
// that were never a store — is refused with the structure verdict
// and left as it was.
func TestOpenNeverCreates(t *testing.T) {
	dir := t.TempDir()
	missing := filepath.Join(dir, "missing")
	if db, err := Open(missing, Options{}); !errors.Is(err, fs.ErrNotExist) {
		if db != nil {
			db.Close()
		}
		t.Fatalf("Open of a missing path = %v, want fs.ErrNotExist", err)
	}
	if _, err := os.Stat(missing); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("Open of a missing path left %v", err)
	}
	for _, arm := range []struct {
		name  string
		bytes []byte
	}{
		{"empty", nil},
		{"never-a-store", bytes.Repeat([]byte{0xA5}, 3*4096)},
	} {
		t.Run(arm.name, func(t *testing.T) {
			path := filepath.Join(dir, arm.name)
			if err := os.WriteFile(path, arm.bytes, 0o644); err != nil {
				t.Fatal(err)
			}
			db, err := Open(path, Options{})
			if !errors.Is(err, ErrCorrupt) || !errors.Is(err, ErrStructure) {
				if db != nil {
					db.Close()
				}
				t.Fatalf("Open of a non-store = %v, want the structure verdict", err)
			}
			after, err := os.ReadFile(path)
			if err != nil || !bytes.Equal(after, arm.bytes) {
				t.Fatalf("Open changed the non-store: %d bytes %v", len(after), err)
			}
		})
	}
}

// TestCreateInitializerFailureLeavesNoFile: an initializer that
// fails — an error, or a panic, in either sync mode — undoes the
// creation: the error (or the panic) reaches the caller, the path is
// absent, and a retry is refused by nothing.
func TestCreateInitializerFailureLeavesNoFile(t *testing.T) {
	errInit := errors.New("the initializer refused")
	for _, anchored := range []bool{false, true} {
		t.Run(fmt.Sprintf("error/anchored=%v", anchored), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "db.pando")
			db, err := Create(path, Options{Anchored: anchored}, func(tx *Tx) error {
				if _, err := tx.CreateTree("t", TreeConfig{}); err != nil {
					return err
				}
				return errInit
			})
			if !errors.Is(err, errInit) {
				if db != nil {
					db.Close()
				}
				t.Fatalf("Create with a failing initializer = %v, want its error", err)
			}
			if _, err := os.Stat(path); !errors.Is(err, fs.ErrNotExist) {
				t.Fatalf("a failed creation left %v", err)
			}
			noTemporaries(t, path)
			db, err = Create(path, Options{Anchored: anchored}, putInit("t", "k", "v"))
			if err != nil {
				t.Fatalf("the retry: %v", err)
			}
			defer db.Close()
			if v, ok := readKey(t, db, "t", "k"); !ok || v != "v" {
				t.Fatalf("the retried store reads %q %v", v, ok)
			}
		})
	}
	t.Run("publishes-nothing", func(t *testing.T) {
		// A failed initializer's batch publishes nothing: no slot
		// write precedes the removal (REQ-batch-failure-isolation).
		path := filepath.Join(t.TempDir(), "db.pando")
		osv, err := pager.CreateOSVFS(path)
		if err != nil {
			t.Fatal(err)
		}
		wv := &slotWatchVFS{VFS: osv}
		db, err := createWithVFS(path, Options{}, wv, func(tx *Tx) error {
			if _, err := tx.CreateTree("t", TreeConfig{}); err != nil {
				return err
			}
			return errInit
		})
		if !errors.Is(err, errInit) {
			if db != nil {
				db.Close()
			}
			t.Fatalf("Create with a failing initializer = %v, want its error", err)
		}
		if w := wv.snapshot(); len(w) != 0 {
			t.Fatalf("a failed initializer's batch wrote %v", w)
		}
		if _, err := os.Stat(path); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("a failed creation left %v", err)
		}
	})
	t.Run("panic", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "db.pando")
		var recovered any
		func() {
			defer func() { recovered = recover() }()
			Create(path, Options{}, func(tx *Tx) error {
				if _, err := tx.CreateTree("t", TreeConfig{}); err != nil {
					return err
				}
				panic("the initializer panicked")
			})
		}()
		if recovered != "the initializer panicked" {
			t.Fatalf("the panic reached the caller as %v", recovered)
		}
		if _, err := os.Stat(path); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("a panicked creation left %v", err)
		}
		noTemporaries(t, path)
		db, err := Create(path, Options{}, putInit("t", "k", "v"))
		if err != nil {
			t.Fatalf("the retry: %v", err)
		}
		db.Close()
	})
}

// TestCreateUndoneWhenPublicationFails: the disk refusing the
// initializing commit — a page write, or the data barrier — fails
// the creation as ErrNoSpace and removes the file: nothing a later
// create is refused by, nothing a later open accepts.
func TestCreateUndoneWhenPublicationFails(t *testing.T) {
	for _, arm := range []struct {
		name   string
		refuse func(fv *faultVFS)
	}{
		{"page-write", func(fv *faultVFS) { fv.failWrites.Store(true) }},
		{"data-barrier", func(fv *faultVFS) { fv.failSyncSpace.Store(true) }},
	} {
		t.Run(arm.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "db.pando")
			osv, err := pager.CreateOSVFS(path)
			if err != nil {
				t.Fatal(err)
			}
			fv := &faultVFS{VFS: osv}
			db, err := createWithVFS(path, Options{}, fv, func(tx *Tx) error {
				arm.refuse(fv)
				return putInit("t", "k", "v")(tx)
			})
			if !errors.Is(err, ErrNoSpace) {
				if db != nil {
					db.Close()
				}
				t.Fatalf("Create under a refused publication = %v, want ErrNoSpace", err)
			}
			if _, err := os.Stat(path); !errors.Is(err, fs.ErrNotExist) {
				t.Fatalf("a creation the disk refused left %v", err)
			}
			noTemporaries(t, path)
		})
	}
}

// slotWatchVFS records every write's offset, in order, over the OS
// vfs — the witness that a creation writes no slot before its
// initializing commit.
type slotWatchVFS struct {
	pager.VFS
	mu     sync.Mutex
	writes []int64
}

func (v *slotWatchVFS) Pwrite(b []byte, off int64) error {
	v.mu.Lock()
	v.writes = append(v.writes, off)
	v.mu.Unlock()
	return v.VFS.Pwrite(b, off)
}

func (v *slotWatchVFS) snapshot() []int64 {
	v.mu.Lock()
	defer v.mu.Unlock()
	return append([]int64(nil), v.writes...)
}

// TestCreateWritesNoSlotBeforeTheInitializingCommit: nothing is
// written to the file before the initializer runs — no slot, no
// byte — and the initializing commit writes slot A once, never slot
// B, in both sync modes.
func TestCreateWritesNoSlotBeforeTheInitializingCommit(t *testing.T) {
	for _, anchored := range []bool{false, true} {
		t.Run(fmt.Sprintf("anchored=%v", anchored), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "db.pando")
			osv, err := pager.CreateOSVFS(path)
			if err != nil {
				t.Fatal(err)
			}
			wv := &slotWatchVFS{VFS: osv}
			var atInit []int64
			db, err := createWithVFS(path, Options{Anchored: anchored}, wv, func(tx *Tx) error {
				atInit = wv.snapshot()
				return putInit("t", "k", "v")(tx)
			})
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			if len(atInit) != 0 {
				t.Fatalf("writes before the initializer ran: %v", atInit)
			}
			slotA, slotB := 0, 0
			for _, off := range wv.snapshot() {
				switch off {
				case 0:
					slotA++
				case file.SlotBOffset:
					slotB++
				}
			}
			if slotA != 1 || slotB != 0 {
				t.Fatalf("slot writes by Create's return: A %d, B %d; want A once, B never", slotA, slotB)
			}
		})
	}
}

// noTemporaries fails when a creation's temporary is left beside path.
func noTemporaries(t *testing.T, path string) {
	t.Helper()
	left, _ := filepath.Glob(pager.TempGlob(path))
	if len(left) != 0 {
		t.Fatalf("a creation left its temporary: %v", left)
	}
}

// TestOpenDuringCreateFindsThePathAbsent: the path names nothing
// until the created store is installed — while the initializer
// runs, an Open of the path is refused with fs.ErrNotExist, never a
// corruption verdict on a file not yet a store; once Create returned
// the store is there and held, so an Open is refused with ErrLocked
// until the handle closes, after which the store opens.
func TestOpenDuringCreateFindsThePathAbsent(t *testing.T) {
	path := filepath.Join(t.TempDir(), "db.pando")
	entered := make(chan struct{})
	release := make(chan struct{})
	type result struct {
		db  *DB
		err error
	}
	done := make(chan result, 1)
	go func() {
		db, err := Create(path, Options{}, func(tx *Tx) error {
			close(entered)
			<-release
			return putInit("t", "k", "v")(tx)
		})
		done <- result{db, err}
	}()
	<-entered
	if db, err := Open(path, Options{}); !errors.Is(err, fs.ErrNotExist) {
		if db != nil {
			db.Close()
		}
		t.Fatalf("Open during a creation = %v, want fs.ErrNotExist", err)
	}
	close(release)
	r := <-done
	if r.err != nil {
		t.Fatal(r.err)
	}
	if db, err := Open(path, Options{}); !errors.Is(err, ErrLocked) {
		if db != nil {
			db.Close()
		}
		t.Fatalf("Open of a held created store = %v, want ErrLocked", err)
	}
	if err := r.db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err := Open(path, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if v, ok := readKey(t, db, "t", "k"); !ok || v != "v" {
		t.Fatalf("the store after the creation reads %q %v", v, ok)
	}
	noTemporaries(t, path)
}

// TestOpenRacingACreationNeverSeesCorruption: an Open hammering the
// path while a creation runs — the documented composition after
// fs.ErrExist — sees only fs.ErrNotExist (not yet installed) or
// ErrLocked (installed and held), never a corruption verdict, and
// the creation always serves.
func TestOpenRacingACreationNeverSeesCorruption(t *testing.T) {
	for round := 0; round < 50; round++ {
		path := filepath.Join(t.TempDir(), fmt.Sprintf("db%d", round))
		created := make(chan struct{})
		var opens, absent, locked atomic.Int64
		var bad atomic.Pointer[error]
		go func() {
			for {
				select {
				case <-created:
					return
				default:
				}
				db, err := Open(path, Options{})
				opens.Add(1)
				switch {
				case errors.Is(err, fs.ErrNotExist):
					absent.Add(1)
				case errors.Is(err, ErrLocked):
					locked.Add(1)
				default:
					if db != nil {
						db.Close()
					}
					e := fmt.Errorf("round %d: Open racing a creation = %v", round, err)
					bad.CompareAndSwap(nil, &e)
					return
				}
			}
		}()
		db, err := Create(path, Options{}, putInit("t", "k", "v"))
		if err != nil {
			t.Fatalf("round %d: the creation: %v", round, err)
		}
		close(created)
		db.Close()
		if e := bad.Load(); e != nil {
			t.Fatal(*e)
		}
		if round == 0 {
			t.Logf("round 0: %d opens, %d absent, %d locked", opens.Load(), absent.Load(), locked.Load())
		}
	}
}

// TestConcurrentCreatesExactlyOneServes: of concurrent creates of one
// path exactly one serves; every other is refused with fs.ErrExist,
// and the store holds the winner's initializer alone.
func TestConcurrentCreatesExactlyOneServes(t *testing.T) {
	path := filepath.Join(t.TempDir(), "db.pando")
	const n = 8
	var wg sync.WaitGroup
	var served atomic.Int64
	var winner atomic.Int64
	refused := make([]error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			db, err := Create(path, Options{}, putInit("t", "owner", fmt.Sprint(i)))
			if err != nil {
				refused[i] = err
				return
			}
			served.Add(1)
			winner.Store(int64(i))
			if err := db.Close(); err != nil {
				t.Error(err)
			}
		}(i)
	}
	wg.Wait()
	if served.Load() != 1 {
		t.Fatalf("%d creates served, want exactly one", served.Load())
	}
	for i, err := range refused {
		if int64(i) == winner.Load() {
			continue
		}
		if !errors.Is(err, fs.ErrExist) {
			t.Fatalf("loser %d: %v, want fs.ErrExist", i, err)
		}
	}
	db, err := Open(path, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if v, ok := readKey(t, db, "t", "owner"); !ok || v != fmt.Sprint(winner.Load()) {
		t.Fatalf("the store holds owner %q %v, want the winner %d", v, ok, winner.Load())
	}
	noTemporaries(t, path)
}

// TestCreateStartsTheLoopAfterTheFirstCommit: with the maintenance
// loop asked for, the loop is not live while the initializer runs —
// nothing of the engine's can precede the initializing commit — and
// it ticks once Create has returned. (A tick's counters cannot
// witness the order: a step queued behind the initializer counts
// after it, and on a store with no commit a tick has nothing to
// publish; the loop's liveness inside the initializer is the
// witness.)
func TestCreateStartsTheLoopAfterTheFirstCommit(t *testing.T) {
	path := filepath.Join(t.TempDir(), "db.pando")
	opt := Options{Maintenance: &MaintenanceOptions{Interval: time.Millisecond}}
	var loopLive bool
	db, err := Create(path, opt, func(tx *Tx) error {
		time.Sleep(30 * time.Millisecond)
		loopLive = tx.db.maint != nil
		return putInit("t", "k", "v")(tx)
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if loopLive {
		t.Fatal("the maintenance loop was live while the initializer ran")
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		if s := db.Stats(); s.MaintSteps+s.MaintSkips > 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("the loop never ticked after Create returned")
		}
		time.Sleep(time.Millisecond)
	}
}
