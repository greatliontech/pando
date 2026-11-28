package pando

import (
	"bytes"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// stallCommitter occupies the committer with an update that waits
// for release: everything submitted after it queues behind it.
// Returns once the stall is running; stalled closes when the stall
// update has returned.
func stallCommitter(db *DB) (release func(), stalled <-chan struct{}) {
	started := make(chan struct{})
	gate := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = db.Update(func(*Tx) error {
			close(started)
			<-gate
			return nil
		})
	}()
	<-started
	var once sync.Once
	return func() { once.Do(func() { close(gate) }) }, done
}

// TestCloseStopsMaintenance pins Close's shutdown of the engine-owned
// loop: after Close no loop is registered — a loop outliving Close
// would tick against a closed pager. (The stop joins the loop's
// goroutine before clearing the registration; the join itself is
// the stop's own and the registration is what this test can see.)
func TestCloseStopsMaintenance(t *testing.T) {
	db, _ := openTemp(t, Options{Maintenance: &MaintenanceOptions{Interval: time.Millisecond}})
	if db.maint == nil {
		t.Fatal("open with maintenance registered no loop")
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if db.maint != nil {
		t.Fatal("Close left the maintenance loop registered")
	}
}

// TestCloseResolvesQueuedUpdates pins the committer's shutdown
// contract: every update queued when Close begins returns — applied
// by a batch that drained before the stop was observed, or refused
// with ErrClosed — and Close itself returns; nothing queued is left
// waiting on a committer that exited. Which of the two the committer
// observes first is the runtime's choice, so the scenario repeats:
// a shutdown that strands queued updates fails one of the repeats.
func TestCloseResolvesQueuedUpdates(t *testing.T) {
	for attempt := 0; attempt < 8; attempt++ {
		closeWithQueuedUpdates(t)
	}
}

func closeWithQueuedUpdates(t *testing.T) {
	t.Helper()
	db, _ := openTemp(t, Options{})
	const queued = 16
	release, stalled := stallCommitter(db)
	defer release()
	results := make(chan error, queued)
	for i := 0; i < queued; i++ {
		go func() { results <- db.Update(func(*Tx) error { return nil }) }()
	}
	deadline := time.Now().Add(10 * time.Second)
	for db.Stats().WriteBacklog < queued+1 {
		if time.Now().After(deadline) {
			t.Fatalf("backlog %d: the updates never queued behind the stalled batch", db.Stats().WriteBacklog)
		}
		time.Sleep(time.Millisecond)
	}
	closed := make(chan error, 1)
	go func() { closed <- db.Close() }()
	<-db.closing // Close has shut the gate: the queue is final
	release()
	timeout := time.After(10 * time.Second)
	for i := 0; i < queued; i++ {
		select {
		case err := <-results:
			if err != nil && !errors.Is(err, ErrClosed) {
				t.Fatalf("queued update %d = %v, want nil or ErrClosed", i, err)
			}
		case <-timeout:
			t.Fatalf("%d of %d queued updates never returned after Close", queued-i, queued)
		}
	}
	select {
	case err := <-closed:
		if err != nil {
			t.Fatal(err)
		}
	case <-timeout:
		t.Fatal("Close never returned")
	}
	<-stalled
	if err := db.Update(func(*Tx) error { return nil }); !errors.Is(err, ErrClosed) {
		t.Fatal(fmt.Errorf("update after Close = %v, want ErrClosed", err))
	}
}

// TestCloseUpdateRace: Close racing concurrent Updates never strands a
// waiter — every Update returns (committed or ErrClosed) and Close
// returns. Regression for the buffered-send-after-drain hang.
func TestCloseUpdateRace(t *testing.T) {
	for round := 0; round < 20; round++ {
		db, _ := openTemp(t, Options{})
		if err := db.Update(func(tx *Tx) error {
			_, err := tx.CreateTree("t", TreeConfig{})
			return err
		}); err != nil {
			t.Fatal(err)
		}
		var wg sync.WaitGroup
		for w := 0; w < 4; w++ {
			wg.Add(1)
			go func(w int) {
				defer wg.Done()
				for i := 0; ; i++ {
					err := db.Update(func(tx *Tx) error {
						tr, err := tx.Tree("t")
						if err != nil {
							return err
						}
						return tr.Put([]byte(fmt.Sprintf("w%d-%d", w, i)), []byte("v"))
					})
					if errors.Is(err, ErrClosed) {
						return
					}
					if err != nil {
						t.Errorf("update: %v", err)
						return
					}
				}
			}(w)
		}
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
		wg.Wait() // hangs here if a waiter was stranded (test timeout catches it)
		if err := db.Close(); !errors.Is(err, ErrClosed) {
			t.Fatalf("second close: %v", err)
		}
	}
}

// TestCloseWaitsForViews: Close must not unmap while a View holds
// borrowed mapping slices — it blocks until live Views return.
func TestCloseWaitsForViews(t *testing.T) {
	db, _ := openTemp(t, Options{})
	if err := db.Update(func(tx *Tx) error {
		tr, err := tx.CreateTree("t", TreeConfig{})
		if err != nil {
			return err
		}
		return tr.Put([]byte("k"), []byte("v"))
	}); err != nil {
		t.Fatal(err)
	}
	inView := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseView := func() { releaseOnce.Do(func() { close(release) }) }
	defer releaseView()
	viewDone := make(chan struct{})
	go func() {
		defer close(viewDone)
		_ = db.View(func(tx *Tx) error {
			tr, err := tx.Tree("t")
			if err != nil {
				return err
			}
			v, _, _ := tr.Get([]byte("k"))
			close(inView)
			<-release
			if string(v) != "v" { // borrowed slice still alive under a pending Close
				t.Errorf("borrowed value changed under pending close: %q", v)
			}
			return nil
		})
	}()
	<-inView
	closed := make(chan struct{})
	go func() { db.Close(); close(closed) }()
	deadline := time.Now().Add(5 * time.Second)
	for !db.gate.closing.Load() {
		if time.Now().After(deadline) {
			t.Fatal("Close never armed db.gate.closing")
		}
		time.Sleep(time.Millisecond)
	}
	select {
	case <-closed:
		t.Fatal("Close returned under a live View")
	case <-time.After(100 * time.Millisecond):
	}
	// While Close is blocked waiting on the outer View's stripe, repeated
	// nested/concurrent View attempts across all stripes must refuse with
	// ErrClosed immediately via TryRLock / closing without deadlocking!
	for attempt := 0; attempt < 256; attempt++ {
		if err := db.View(func(*Tx) error { return nil }); !errors.Is(err, ErrClosed) {
			t.Fatalf("View under pending Close = %v, want ErrClosed", err)
		}
	}
	releaseView()
	<-viewDone
	select {
	case <-closed:
	case <-time.After(2 * time.Second):
		t.Fatal("Close did not complete after the View returned")
	}
	if err := db.View(func(tx *Tx) error { return nil }); !errors.Is(err, ErrClosed) {
		t.Fatalf("View after close: %v", err)
	}
}

// TestCloseWaitsForTheApplyingBatch pins Close's join on the
// committer: while a batch is still applying, Close does not return —
// it closes nothing under a batch that is about to publish — and it
// returns once that batch is through.
func TestCloseWaitsForTheApplyingBatch(t *testing.T) {
	db, _ := openTemp(t, Options{})
	release, stalled := stallCommitter(db)
	defer release()
	closed := make(chan error, 1)
	go func() { closed <- db.Close() }()
	<-db.closing // Close has shut the gate and signalled the committer
	select {
	case err := <-closed:
		t.Fatalf("Close returned (%v) while a batch was still applying", err)
	case <-time.After(200 * time.Millisecond):
	}
	release()
	<-stalled
	select {
	case err := <-closed:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Close never returned after the batch finished")
	}
}

// TestStatsAfterCloseReturnsTheFinalSnapshot pins
// REQ-batch-stats-after-close: Stats on a closed engine returns the
// counters as Close left them — monotonic counts final, load counts
// zero, levels as at the last published state — never faulting;
// under anchored sync the close-time checkpoint's own bytes are in
// them; Stats racing Close returns on every call with each count
// whole (the race build the torn-read oracle, the monotonic counts
// Close never moves the per-call oracle); a closed engine serves
// Stats again after a refused second Close.
func TestStatsAfterCloseReturnsTheFinalSnapshot(t *testing.T) {
	for _, mode := range []struct {
		name string
		opt  Options
	}{
		{"every-commit", Options{}},
		{"anchored", Options{Anchored: true}},
	} {
		t.Run(mode.name, func(t *testing.T) {
			db, _ := openTemp(t, mode.opt)
			for i := 0; i < 3; i++ {
				if err := db.Update(func(tx *Tx) error {
					tr, err := tx.CreateTree(fmt.Sprintf("t%d", i), TreeConfig{})
					if err != nil {
						return err
					}
					for k := 0; k < 300; k++ {
						if err := tr.Put([]byte(fmt.Sprintf("k%06d", k)), bytes.Repeat([]byte{'v'}, 100)); err != nil {
							return err
						}
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
			}
			// Churn: retired units list a reclaim backlog — a level, not
			// a load count, that Close leaves standing.
			if err := db.Update(func(tx *Tx) error {
				tr, err := tx.Tree("t0")
				if err != nil {
					return err
				}
				return tr.DeleteRange([]byte("k000100"), []byte("k000250"))
			}); err != nil {
				t.Fatal(err)
			}
			if err := db.Update(func(tx *Tx) error { return fmt.Errorf("a refused closure") }); err == nil {
				t.Fatal("the failing closure succeeded")
			}
			before := db.Stats()
			if before.Commits == 0 || before.UpdateErrors != 1 || len(before.TreeUnits) != 3 || before.ReclaimBacklogUnits == 0 {
				t.Fatalf("fixture: %+v", before)
			}
			// Stats racing Close: every call returns, and the monotonic
			// counts Close never moves read whole and final on each.
			stop := make(chan struct{})
			var torn atomic.Int32
			var wg sync.WaitGroup
			var stopOnce sync.Once
			stopSpinners := func() {
				stopOnce.Do(func() {
					close(stop)
					wg.Wait()
				})
			}
			defer stopSpinners()
			for g := 0; g < 4; g++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for {
						select {
						case <-stop:
							return
						default:
							st := db.Stats()
							if st.Commits != before.Commits || st.Batches != before.Batches || st.Updates != before.Updates || st.RetiredUnits != before.RetiredUnits {
								torn.Add(1)
							}
						}
					}
				}()
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			stopSpinners()
			if n := torn.Load(); n != 0 {
				t.Fatalf("%d Stats calls racing Close read a monotonic count Close never moves at another value", n)
			}
			after := db.Stats()
			again := db.Stats()
			if !reflect.DeepEqual(after, again) {
				t.Fatalf("two Stats after Close differ:\n%+v\n%+v", after, again)
			}
			want := before
			if mode.opt.Anchored {
				// Close's own checkpoint wrote a slot: its bytes are in
				// the final count, and a release it applied in the units.
				if after.WrittenBytes <= before.WrittenBytes {
					t.Fatalf("WrittenBytes after an anchored Close = %d, want above the pre-Close %d: the close-time checkpoint's slot", after.WrittenBytes, before.WrittenBytes)
				}
				want.WrittenBytes, want.ReleasedUnits = after.WrittenBytes, after.ReleasedUnits
			}
			// Every other field — the monotonic counts, the levels, the
			// load counts (zero before, an idle engine) — as Close left
			// them.
			if !reflect.DeepEqual(after, want) {
				t.Fatalf("Stats after Close:\n got %+v\nwant %+v", after, want)
			}
			if after.WriteBacklog != 0 || after.WriteWaiters != 0 || after.OpenPins != 0 || after.PinnedStates != 0 || after.OldestPinnedSeq != 0 {
				t.Fatalf("a load count after Close is not zero: %+v", after)
			}
			if err := db.Close(); !errors.Is(err, ErrClosed) {
				t.Fatalf("a second Close = %v, want ErrClosed", err)
			}
			if third := db.Stats(); !reflect.DeepEqual(third, after) {
				t.Fatalf("Stats after a refused second Close changed:\n%+v\n%+v", third, after)
			}
		})
	}
}
