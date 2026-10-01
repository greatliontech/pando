package pando

import (
	"errors"
	"fmt"
	"sync"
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
	select {
	case <-closed:
		t.Fatal("Close returned under a live View")
	case <-time.After(100 * time.Millisecond):
	}
	close(release)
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
