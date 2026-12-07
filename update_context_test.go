package pando

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestCloseSaturatedWriteQueueDoesNotDeadlock pins the shutdown contract when
// more callers than writeq capacity (256) are blocked on admission (both in
// single-process mode and in CrossProcess mode while a peer process holds
// <path>.lock's exclusive writer grant): Close must release full-queue waiters
// and abort unstarted writer-lock waits with ErrClosed rather than deadlocking
// stripedCloseGate.shut against enqueue or AcquireWriterDirect.
func TestCloseSaturatedWriteQueueDoesNotDeadlock(t *testing.T) {
	t.Run("single-process", func(t *testing.T) {
		db, _ := openTemp(t, Options{})
		release, stalled := stallCommitter(db)
		defer release()

		const total = defaultWriteQueueDepth + 8
		results := make(chan error, total)
		for i := 0; i < total; i++ {
			go func() {
				results <- db.Update(context.Background(), func(*Tx) error { return nil })
			}()
		}

		deadline := time.Now().Add(5 * time.Second)
		for db.WritePressure().Waiters < 4 {
			if time.Now().After(deadline) {
				t.Fatalf("waiters = %d, want >= 4 saturating writeq", db.WritePressure().Waiters)
			}
			time.Sleep(time.Millisecond)
		}

		closed := make(chan error, 1)
		go func() { closed <- db.Close() }()

		// db.closing only closes AFTER stripedCloseGate.shut drains every stripe:
		// if full-queue waiters held stripe RLock across db.writeq <- u without
		// honoring db.waitClose, <-db.closing would never become ready while the
		// committer remained stalled.
		select {
		case <-db.closing:
		case <-time.After(3 * time.Second):
			release()
			t.Fatal("Close deadlocked in stripedCloseGate.shut while writeq was saturated")
		}

		release()
		<-stalled
		select {
		case err := <-closed:
			if err != nil {
				t.Fatalf("Close: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("Close never completed after releasing stalled committer")
		}
		for i := 0; i < total; i++ {
			err := <-results
			if err != nil && !errors.Is(err, ErrClosed) {
				t.Fatalf("update %d = %v, want nil or ErrClosed", i, err)
			}
		}
	})

	t.Run("cross-process-peer-writer-held", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "sat-cp.pando")
		cpOpt := Options{
			CrossProcess:  &CrossProcessOptions{MaxReaders: 16, RetryInterval: 50 * time.Millisecond},
			writeQueueCap: 8,
		}
		peer, err := Create(path, cpOpt, func(tx *Tx) error {
			_, err := tx.CreateTree("kv", TreeConfig{})
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
		defer peer.Close()

		victim, err := Open(path, cpOpt)
		if err != nil {
			t.Fatal(err)
		}
		defer victim.Close()

		// Hold <path>.lock's exclusive writer grant on peer so victim's committer
		// parks inside AcquireWriterDirect on its first batch.
		peerEntered := make(chan struct{})
		peerRelease := make(chan struct{})
		peerDone := make(chan error, 1)
		var once sync.Once
		releasePeer := func() { once.Do(func() { close(peerRelease) }) }
		defer releasePeer()
		go func() {
			peerDone <- peer.Update(context.Background(), func(tx *Tx) error {
				close(peerEntered)
				<-peerRelease
				tr, err := tx.Tree("kv")
				if err != nil {
					return err
				}
				return tr.Put([]byte("peer"), []byte("1"))
			})
		}()
		<-peerEntered

		// batch holds at most writeQueueCap (8) and writeq holds 8, so 24 updates
		// deterministically park at least 8 callers in WriteWaiters regardless of
		// how many items the first batch swept before blocking on <path>.lock.
		const total = 24
		var ran atomic.Int32
		results := make(chan error, total)
		for i := 0; i < total; i++ {
			go func() {
				results <- victim.Update(context.Background(), func(*Tx) error {
					ran.Add(1)
					return nil
				})
			}()
		}

		deadline := time.Now().Add(5 * time.Second)
		for victim.WritePressure().Waiters < 4 {
			if time.Now().After(deadline) {
				t.Fatalf("victim waiters = %d, want >= 4", victim.WritePressure().Waiters)
			}
			time.Sleep(time.Millisecond)
		}

		// Close victim WHILE peer still holds <path>.lock!
		closed := make(chan error, 1)
		go func() { closed <- victim.Close() }()
		select {
		case err := <-closed:
			if err != nil {
				t.Fatalf("victim.Close: %v", err)
			}
		case <-time.After(3 * time.Second):
			releasePeer()
			t.Fatal("victim.Close deadlocked while peer held <path>.lock and writeq was saturated")
		}

		for i := 0; i < total; i++ {
			if err := <-results; !errors.Is(err, ErrClosed) {
				t.Fatalf("victim update %d = %v, want ErrClosed", i, err)
			}
		}
		if got := ran.Load(); got != 0 {
			t.Fatalf("victim ran %d closures without acquiring writer lock", got)
		}

		releasePeer()
		if err := <-peerDone; err != nil {
			t.Fatalf("peer Update: %v", err)
		}
	})
}

func TestSingleProcessWaitCommitWakesDuringActiveViewOnClose(t *testing.T) {
	db, _ := openTemp(t, Options{})
	viewEntered := make(chan struct{})
	waitRes := make(chan error, 1)
	viewRes := make(chan error, 1)

	go func() {
		viewRes <- db.View(func(*Tx) error {
			close(viewEntered)
			select {
			case werr := <-waitRes:
				if !errors.Is(werr, ErrClosed) {
					return fmt.Errorf("WaitCommit = %v, want ErrClosed", werr)
				}
				return nil
			case <-time.After(500 * time.Millisecond):
				return fmt.Errorf("single-process WaitCommit did not wake during active View after Close began")
			}
		})
	}()

	<-viewEntered
	go func() {
		_, werr := db.WaitCommit(context.Background(), 1)
		waitRes <- werr
	}()

	deadline := time.Now().Add(2 * time.Second)
	for db.waitCh.Load() == nil {
		if time.Now().After(deadline) {
			_ = db.Close()
			t.Fatal("timed out waiting for single-process WaitCommit to park")
		}
		time.Sleep(time.Millisecond)
	}

	closed := make(chan error, 1)
	go func() { closed <- db.Close() }()

	if err := <-viewRes; err != nil {
		t.Fatal(err)
	}
	if err := <-closed; err != nil {
		t.Fatalf("Close: %v", err)
	}
}

// TestUpdateContextAndScopedContext pins REQ-batch-exactly-once,
// REQ-batch-scope-write, and REQ-batch-serial-equivalence across UpdateContext
// and UpdateScopedContext: pre-canceled refusal, saturated-queue cancellation,
// queued pre-execution cancellation (both serial and parallel scoped shards),
// truthful commit reporting when ctx cancels mid-closure, and cross-process
// writer-lock cancellation.
func TestUpdateContextAndScopedContext(t *testing.T) {
	db, _ := openTemp(t, Options{})
	if err := db.Update(nil, func(tx *Tx) error { //nolint:staticcheck // intentional nil-ctx check
		for _, name := range []string{"a", "b", "c"} {
			if _, err := tx.CreateTree(name, TreeConfig{}); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	// 1. Pre-canceled contexts never invoke fn.
	called := atomic.Int32{}
	neverFn := func(*Tx) error {
		called.Add(1)
		return nil
	}
	cctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := db.Update(cctx, neverFn); !errors.Is(err, context.Canceled) {
		t.Fatalf("pre-canceled UpdateContext = %v, want Canceled", err)
	}
	dctx, dcancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	dcancel()
	if err := db.UpdateScoped(dctx, []string{"a"}, neverFn); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("pre-expired UpdateScopedContext = %v, want DeadlineExceeded", err)
	}
	if called.Load() != 0 {
		t.Fatalf("pre-canceled closure called %d times", called.Load())
	}

	// 2. Scope enforcement under UpdateScopedContext with live context.
	liveCtx, liveCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer liveCancel()
	if err := db.UpdateScoped(liveCtx, []string{"a"}, func(tx *Tx) error {
		trB, err := tx.Tree("b")
		if err != nil {
			return err
		}
		return trB.Put([]byte("bad"), []byte("1"))
	}); !errors.Is(err, ErrOutOfScope) {
		t.Fatalf("out-of-scope UpdateScopedContext = %v, want ErrOutOfScope", err)
	}

	// 3. Queued pre-execution cancellation (serial + parallel scoped) returns
	// immediately while committer is stalled, never runs canceled closures,
	// and commits uncanceled siblings cleanly without corrupting updatePool.
	release, stalled := stallCommitter(db)
	qCtx, qCancel := context.WithCancel(context.Background())
	qDone := make(chan error, 1)
	go func() {
		qDone <- db.Update(qCtx, neverFn)
	}()

	scCtxCancel, scCancel := context.WithCancel(context.Background())
	scCancelDone := make(chan error, 1)
	go func() {
		scCancelDone <- db.UpdateScoped(scCtxCancel, []string{"a"}, neverFn)
	}()

	scSiblingDone := make(chan error, 1)
	go func() {
		scSiblingDone <- db.UpdateScoped(liveCtx, []string{"b"}, func(tx *Tx) error {
			tr, err := tx.Tree("b")
			if err != nil {
				return err
			}
			return tr.Put([]byte("survived"), []byte("yes"))
		})
	}()

	deadline := time.Now().Add(5 * time.Second)
	for db.WritePressure().Backlog < 4 {
		if time.Now().After(deadline) {
			release()
			t.Fatalf("backlog = %d, want >= 4", db.WritePressure().Backlog)
		}
		time.Sleep(time.Millisecond)
	}

	qCancel()
	scCancel()
	for name, ch := range map[string]<-chan error{"UpdateContext": qDone, "UpdateScopedContext": scCancelDone} {
		select {
		case err := <-ch:
			if !errors.Is(err, context.Canceled) {
				release()
				t.Fatalf("queued %s = %v, want Canceled", name, err)
			}
		case <-time.After(time.Second):
			release()
			t.Fatalf("queued %s did not return promptly while committer was stalled", name)
		}
	}

	release()
	<-stalled
	if err := <-scSiblingDone; err != nil {
		t.Fatalf("sibling UpdateScopedContext: %v", err)
	}
	if called.Load() != 0 {
		t.Fatalf("canceled queued closure ran %d times", called.Load())
	}

	// Parallel scoped shard batch where one shard's closure cancels right before claim.
	rel2, stalled2 := stallCommitter(db)
	pCtxA, pCancelA := context.WithCancel(context.Background())
	pDoneA := make(chan error, 1)
	pDoneB := make(chan error, 1)
	pDoneC := make(chan error, 1)
	go func() { pDoneA <- db.UpdateScoped(pCtxA, []string{"a"}, neverFn) }()
	go func() {
		pDoneB <- db.UpdateScoped(liveCtx, []string{"b"}, func(tx *Tx) error {
			tr, _ := tx.Tree("b")
			return tr.Put([]byte("par-b"), []byte("ok"))
		})
	}()
	go func() {
		pDoneC <- db.UpdateScoped(liveCtx, []string{"c"}, func(tx *Tx) error {
			tr, _ := tx.Tree("c")
			return tr.Put([]byte("par-c"), []byte("ok"))
		})
	}()
	deadline = time.Now().Add(5 * time.Second)
	for db.WritePressure().Backlog < 4 {
		if time.Now().After(deadline) {
			rel2()
			t.Fatalf("parallel backlog = %d, want >= 4", db.WritePressure().Backlog)
		}
		time.Sleep(time.Millisecond)
	}
	pCancelA()
	if err := <-pDoneA; !errors.Is(err, context.Canceled) {
		rel2()
		t.Fatalf("parallel canceled UpdateScopedContext = %v, want Canceled", err)
	}
	rel2()
	<-stalled2
	if err := <-pDoneB; err != nil {
		t.Fatalf("parallel shard B: %v", err)
	}
	if err := <-pDoneC; err != nil {
		t.Fatalf("parallel shard C: %v", err)
	}
	if called.Load() != 0 {
		t.Fatalf("parallel canceled closure ran %d times", called.Load())
	}

	// 4. Saturated writeq cancellation wakes immediately and restores WriteWaiters to 0.
	rel3, stalled3 := stallCommitter(db)
	fillerStop := make(chan struct{})
	var fillerWG sync.WaitGroup
	for i := 0; i < defaultWriteQueueDepth; i++ {
		fillerWG.Add(1)
		fctx, fcancel := context.WithCancel(context.Background())
		go func() {
			defer fillerWG.Done()
			_ = db.Update(fctx, func(*Tx) error { return nil })
		}()
		go func() {
			<-fillerStop
			fcancel()
		}()
	}
	deadline = time.Now().Add(5 * time.Second)
	for db.WritePressure().Backlog < defaultWriteQueueDepth+1 {
		if time.Now().After(deadline) {
			close(fillerStop)
			rel3()
			t.Fatalf("backlog = %d, failed to fill writeq", db.WritePressure().Backlog)
		}
		time.Sleep(time.Millisecond)
	}
	satCtx, satCancel := context.WithCancel(context.Background())
	satDone := make(chan error, 1)
	go func() { satDone <- db.Update(satCtx, neverFn) }()
	deadline = time.Now().Add(5 * time.Second)
	for db.WritePressure().Waiters < 1 {
		if time.Now().After(deadline) {
			satCancel()
			close(fillerStop)
			rel3()
			t.Fatal("saturated UpdateContext never incremented WriteWaiters")
		}
		time.Sleep(time.Millisecond)
	}
	satCancel()
	select {
	case err := <-satDone:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("saturated UpdateContext = %v, want Canceled", err)
		}
	case <-time.After(time.Second):
		t.Fatal("saturated UpdateContext did not wake on ctx cancel")
	}
	if got := db.WritePressure().Waiters; got != 0 {
		t.Fatalf("WriteWaiters after cancel = %d, want 0", got)
	}
	close(fillerStop)
	rel3()
	<-stalled3
	fillerWG.Wait()

	// 5. Context canceling mid-closure MUST still report committed nil outcome!
	midCtx, midCancel := context.WithCancel(context.Background())
	if err := db.Update(midCtx, func(tx *Tx) error {
		tr, err := tx.Tree("a")
		if err != nil {
			return err
		}
		if err := tr.Put([]byte("committed-despite-cancel"), []byte("durable")); err != nil {
			return err
		}
		midCancel()
		time.Sleep(2 * time.Millisecond)
		return nil
	}); err != nil {
		t.Fatalf("mid-execution canceled UpdateContext returned %v, want nil for committed write", err)
	}

	// Verify state and exercise updatePool reuse across 64 subsequent updates.
	for i := 0; i < 64; i++ {
		uc, ucancel := context.WithTimeout(context.Background(), 5*time.Second)
		err := db.Update(uc, func(tx *Tx) error {
			tr, err := tx.Tree("a")
			if err != nil {
				return err
			}
			return tr.Put([]byte(fmt.Sprintf("pool-%d", i)), []byte("v"))
		})
		ucancel()
		if err != nil {
			t.Fatalf("pool reuse UpdateContext %d: %v", i, err)
		}
	}
	if err := db.View(func(tx *Tx) error {
		trA, err := tx.Tree("a")
		if err != nil {
			return err
		}
		if v, ok, err := trA.Get([]byte("committed-despite-cancel")); err != nil || !ok || string(v) != "durable" {
			return fmt.Errorf("committed-despite-cancel = (%q, %v, %v)", v, ok, err)
		}
		trB, err := tx.Tree("b")
		if err != nil {
			return err
		}
		if v, ok, err := trB.Get([]byte("survived")); err != nil || !ok || string(v) != "yes" {
			return fmt.Errorf("survived = (%q, %v, %v)", v, ok, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestCrossProcessUpdateContextCancelsWriterLockWait(t *testing.T) {
	path := filepath.Join(t.TempDir(), "cp-uctx.pando")
	cpOpt := Options{CrossProcess: &CrossProcessOptions{MaxReaders: 16, RetryInterval: 50 * time.Millisecond}}
	dbA, err := Create(path, cpOpt, func(tx *Tx) error {
		_, err := tx.CreateTree("kv", TreeConfig{})
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	defer dbA.Close()

	dbB, err := Open(path, cpOpt)
	if err != nil {
		t.Fatal(err)
	}
	defer dbB.Close()

	entered := make(chan struct{})
	release := make(chan struct{})
	doneA := make(chan error, 1)
	var once sync.Once
	releaseA := func() { once.Do(func() { close(release) }) }
	defer releaseA()

	go func() {
		doneA <- dbA.Update(context.Background(), func(tx *Tx) error {
			close(entered)
			<-release
			tr, err := tx.Tree("kv")
			if err != nil {
				return err
			}
			return tr.Put([]byte("from-a"), []byte("1"))
		})
	}()
	<-entered

	var ran atomic.Int32
	neverFn := func(*Tx) error {
		ran.Add(1)
		return nil
	}

	// Single-item batch cancellation while waiting on <path>.lock.
	ctx1, cancel1 := context.WithTimeout(context.Background(), 25*time.Millisecond)
	defer cancel1()
	t0 := time.Now()
	if err := dbB.Update(ctx1, neverFn); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("contended UpdateContext = %v, want DeadlineExceeded", err)
	}
	if elapsed := time.Since(t0); elapsed > 2*time.Second {
		t.Fatalf("contended UpdateContext took %v", elapsed)
	}

	// Multi-item distinct-context batch cancellation while waiting on <path>.lock.
	ctx2, cancel2 := context.WithCancel(context.Background())
	ctx3, cancel3 := context.WithTimeout(context.Background(), 35*time.Millisecond)
	defer cancel3()
	res2 := make(chan error, 1)
	res3 := make(chan error, 1)
	go func() { res2 <- dbB.Update(ctx2, neverFn) }()
	go func() { res3 <- dbB.UpdateScoped(ctx3, []string{"kv"}, neverFn) }()
	time.Sleep(10 * time.Millisecond)
	cancel2()
	if err := <-res2; !errors.Is(err, context.Canceled) {
		t.Fatalf("res2 = %v, want Canceled", err)
	}
	if err := <-res3; !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("res3 = %v, want DeadlineExceeded", err)
	}
	if ran.Load() != 0 {
		t.Fatalf("canceled cross-process closures ran %d times", ran.Load())
	}

	// Once dbA releases <path>.lock, dbB immediately commits cleanly.
	releaseA()
	if err := <-doneA; err != nil {
		t.Fatalf("dbA Update: %v", err)
	}
	okCtx, okCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer okCancel()
	if err := dbB.Update(okCtx, func(tx *Tx) error {
		tr, err := tx.Tree("kv")
		if err != nil {
			return err
		}
		v, ok, err := tr.Get([]byte("from-a"))
		if err != nil || !ok || !bytes.Equal(v, []byte("1")) {
			return fmt.Errorf("adopted from-a = (%q, %v, %v)", v, ok, err)
		}
		return tr.Put([]byte("from-b"), []byte("2"))
	}); err != nil {
		t.Fatalf("post-release dbB UpdateContext: %v", err)
	}
}

// TestMultiTreeInlineAndOverflowCatalogAndRollback exercises Tx.open0/Tx.openRest
// (1..32 trees) and overflow to Tx.open + catalog.m (>32 trees), including
// per-closure savepoint rollback of newly opened, mutated, and dropped trees
// and warm catalog.m cloning across pure-data commits.
func TestMultiTreeInlineAndOverflowCatalogAndRollback(t *testing.T) {
	db, _ := openTemp(t, Options{})
	const nTrees = 36
	if err := db.Update(context.Background(), func(tx *Tx) error {
		for i := 0; i < nTrees; i++ {
			tr, err := tx.CreateTree(fmt.Sprintf("t%02d", i), TreeConfig{})
			if err != nil {
				return err
			}
			if err := tr.Put([]byte("k0"), fmt.Appendf(nil, "v%02d-0", i)); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	// Pure data updates touching 7 trees (inline slice) and all 36 trees (map promotion),
	// interleaved with failing closures in the same batch to verify savepoint restore.
	rel, stalled := stallCommitter(db)
	ok1 := make(chan error, 1)
	failMid := make(chan error, 1)
	ok2 := make(chan error, 1)
	errAbort := errors.New("intentional rollback")

	go func() {
		ok1 <- db.Update(context.Background(), func(tx *Tx) error {
			for i := 0; i < 7; i++ {
				tr, err := tx.Tree(fmt.Sprintf("t%02d", i))
				if err != nil {
					return err
				}
				if err := tr.Put([]byte("k1"), fmt.Appendf(nil, "v%02d-1", i)); err != nil {
					return err
				}
			}
			return nil
		})
	}()
	deadline := time.Now().Add(5 * time.Second)
	for db.WritePressure().Backlog < 2 {
		if time.Now().After(deadline) {
			rel()
			t.Fatal("ok1 never queued")
		}
		time.Sleep(time.Millisecond)
	}
	go func() {
		failMid <- db.Update(context.Background(), func(tx *Tx) error {
			// Open remaining trees 7..35, drop t02 (slice) and t34 (map), create temp, then abort!
			for i := 0; i < nTrees; i++ {
				tr, err := tx.Tree(fmt.Sprintf("t%02d", i))
				if err != nil {
					return err
				}
				if err := tr.Put([]byte("bad"), []byte("rolled-back")); err != nil {
					return err
				}
			}
			if err := tx.DropTree("t02"); err != nil {
				return err
			}
			if err := tx.DropTree("t34"); err != nil {
				return err
			}
			if _, err := tx.CreateTree("temp-aborted", TreeConfig{}); err != nil {
				return err
			}
			return errAbort
		})
	}()
	for db.WritePressure().Backlog < 3 {
		if time.Now().After(deadline) {
			rel()
			t.Fatal("failMid never queued")
		}
		time.Sleep(time.Millisecond)
	}
	go func() {
		ok2 <- db.Update(context.Background(), func(tx *Tx) error {
			for i := 7; i < nTrees; i++ {
				tr, err := tx.Tree(fmt.Sprintf("t%02d", i))
				if err != nil {
					return err
				}
				if err := tr.Put([]byte("k1"), fmt.Appendf(nil, "v%02d-1", i)); err != nil {
					return err
				}
			}
			return nil
		})
	}()
	for db.WritePressure().Backlog < 4 {
		if time.Now().After(deadline) {
			rel()
			t.Fatal("ok2 never queued")
		}
		time.Sleep(time.Millisecond)
	}
	rel()
	<-stalled

	if err := <-ok1; err != nil {
		t.Fatalf("ok1: %v", err)
	}
	if err := <-failMid; !errors.Is(err, errAbort) {
		t.Fatalf("failMid = %v, want errAbort", err)
	}
	if err := <-ok2; err != nil {
		t.Fatalf("ok2: %v", err)
	}

	if err := db.View(func(tx *Tx) error {
		if _, err := tx.Tree("temp-aborted"); !errors.Is(err, ErrTreeNotFound) {
			return fmt.Errorf("temp-aborted survived rollback: %v", err)
		}
		for i := 0; i < nTrees; i++ {
			name := fmt.Sprintf("t%02d", i)
			tr, err := tx.Tree(name)
			if err != nil {
				return fmt.Errorf("%s: %w", name, err)
			}
			if _, ok, err := tr.Get([]byte("bad")); err != nil || ok {
				return fmt.Errorf("%s retained rolled-back key", name)
			}
			want := fmt.Sprintf("v%02d-1", i)
			if v, ok, err := tr.Get([]byte("k1")); err != nil || !ok || string(v) != want {
				return fmt.Errorf("%s k1 = (%q, %v, %v), want %q", name, v, ok, err, want)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	// Warm catalog.m now holds all 36 trees; update 2 trees (1 mutated, 1 read-only)
	// so advanceCatalog exercises cloneCatalogBase(old.m) and catEntryEqual sharing.
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr34, err := tx.Tree("t34")
		if err != nil {
			return err
		}
		if err := tr34.Put([]byte("k2"), []byte("v34-2")); err != nil {
			return err
		}
		tr35, err := tx.Tree("t35")
		if err != nil {
			return err
		}
		_, _, err = tr35.Get([]byte("k1"))
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.View(func(tx *Tx) error {
		tr34, err := tx.Tree("t34")
		if err != nil {
			return err
		}
		if v, ok, err := tr34.Get([]byte("k2")); err != nil || !ok || string(v) != "v34-2" {
			return fmt.Errorf("t34 k2 = (%q, %v, %v), want v34-2", v, ok, err)
		}
		tr05, err := tx.Tree("t05")
		if err != nil {
			return err
		}
		if v, ok, err := tr05.Get([]byte("k1")); err != nil || !ok || string(v) != "v05-1" {
			return fmt.Errorf("t05 k1 = (%q, %v, %v), want v05-1", v, ok, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// TestUpdateContextDifferentialAndPanicMatrix executes randomized co-batched
// mixtures of Update, UpdateContext, UpdateScoped, UpdateScopedContext, and
// Checkpoint (including pre-execution cancels, mid-closure cancels, closure
// errors, ErrOutOfScope, and panics on both serial and parallel shard paths)
// and verifies exact state equivalence against a serial reference model.
func TestUpdateContextDifferentialAndPanicMatrix(t *testing.T) {
	path := filepath.Join(t.TempDir(), "diff.pando")
	db, err := Create(path, Options{writeQueueCap: 16}, func(tx *Tx) error {
		for i := range 6 {
			if _, err := tx.CreateTree(fmt.Sprintf("t%d", i), TreeConfig{}); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	oracle := make(map[string]map[string]string, 6)
	for i := range 6 {
		oracle[fmt.Sprintf("t%d", i)] = map[string]string{}
	}

	rng := rand.New(rand.NewPCG(91, 77))
	errUser := errors.New("intentional closure failure")

	for round := range 24 {
		allScoped := round%2 == 1
		nOps := 2 + rng.IntN(6)

		type spec struct {
			tree          string
			key           string
			val           string
			del           bool
			scoped        bool
			useCtx        bool
			cancelQueued  bool
			cancelMidExec bool
			failErr       bool
			outOfScope    bool
			doPanic       bool
			ckpt          bool
		}
		ops := make([]spec, nOps)
		for i := range ops {
			tIdx := rng.IntN(6)
			if allScoped {
				tIdx = i % 6
			}
			op := spec{
				tree:   fmt.Sprintf("t%d", tIdx),
				key:    fmt.Sprintf("k-%02d", rng.IntN(16)),
				val:    fmt.Sprintf("r%02d-op%d", round, i),
				del:    rng.IntN(4) == 0,
				scoped: allScoped || rng.IntN(2) == 0,
				useCtx: rng.IntN(3) != 0,
			}
			switch rng.IntN(8) {
			case 0:
				if op.useCtx {
					op.cancelQueued = true
				}
			case 1:
				if op.useCtx {
					op.cancelMidExec = true
				}
			case 2:
				op.failErr = true
			case 3:
				if op.scoped {
					op.outOfScope = true
				}
			case 4:
				op.doPanic = true
			case 5:
				if !allScoped {
					op.ckpt = true
				}
			}
			ops[i] = op
		}

		release, stalled := stallCommitter(db)
		type opRes struct {
			err      error
			panicked any
		}
		resCh := make([]chan opRes, nOps)
		cancels := make([]context.CancelFunc, nOps)

		for i, op := range ops {
			ch := make(chan opRes, 1)
			resCh[i] = ch
			var ctx context.Context
			var cancel context.CancelFunc
			if op.useCtx {
				ctx, cancel = context.WithCancel(context.Background())
				cancels[i] = cancel
			}

			go func(idx int, sp spec, c context.Context, cf context.CancelFunc) {
				var r opRes
				defer func() {
					if rec := recover(); rec != nil {
						r.panicked = rec
					}
					ch <- r
				}()
				if sp.ckpt {
					r.err = db.Checkpoint(context.Background())
					return
				}
				body := func(tx *Tx) error {
					tr, err := tx.Tree(sp.tree)
					if err != nil {
						return err
					}
					if sp.del {
						if _, err := tr.Delete([]byte(sp.key)); err != nil {
							return err
						}
					} else {
						if err := tr.Put([]byte(sp.key), []byte(sp.val)); err != nil {
							return err
						}
					}
					if sp.cancelMidExec && cf != nil {
						cf()
					}
					if sp.outOfScope {
						other := "t0"
						if sp.tree == "t0" {
							other = "t1"
						}
						otr, err := tx.Tree(other)
						if err != nil {
							return err
						}
						return otr.Put([]byte("forbidden"), []byte("x"))
					}
					if sp.doPanic {
						panic(fmt.Sprintf("boom-%d-%d", round, idx))
					}
					if sp.failErr {
						return errUser
					}
					return nil
				}
				switch {
				case sp.scoped && sp.useCtx:
					r.err = db.UpdateScoped(c, []string{sp.tree}, body)
				case sp.scoped:
					r.err = db.UpdateScoped(context.Background(), []string{sp.tree}, body)
				case sp.useCtx:
					r.err = db.Update(c, body)
				default:
					r.err = db.Update(context.Background(), body)
				}
			}(i, op, ctx, cancel)

			deadline := time.Now().Add(5 * time.Second)
			for db.WritePressure().Backlog < uint64(i+2) {
				if time.Now().After(deadline) {
					release()
					t.Fatalf("round %d op %d never queued", round, i)
				}
				time.Sleep(200 * time.Microsecond)
			}
		}

		for i, op := range ops {
			if op.cancelQueued && cancels[i] != nil {
				cancels[i]()
			}
		}
		release()
		<-stalled

		for i, op := range ops {
			if cancels[i] != nil {
				defer cancels[i]()
			}
			got := <-resCh[i]
			switch {
			case op.ckpt:
				if got.err != nil || got.panicked != nil {
					t.Fatalf("round %d ckpt = %+v", round, got)
				}
			case op.cancelQueued:
				if !errors.Is(got.err, context.Canceled) || got.panicked != nil {
					t.Fatalf("round %d op %d canceled-queued = %+v, want Canceled", round, i, got)
				}
			case op.outOfScope:
				if !errors.Is(got.err, ErrOutOfScope) || got.panicked != nil {
					t.Fatalf("round %d op %d outOfScope = %+v, want ErrOutOfScope", round, i, got)
				}
			case op.doPanic:
				wantPanic := fmt.Sprintf("boom-%d-%d", round, i)
				if got.panicked != wantPanic {
					t.Fatalf("round %d op %d panic = %v, want %q", round, i, got.panicked, wantPanic)
				}
			case op.failErr:
				if !errors.Is(got.err, errUser) || got.panicked != nil {
					t.Fatalf("round %d op %d failErr = %+v, want errUser", round, i, got)
				}
			default:
				if got.err != nil || got.panicked != nil {
					t.Fatalf("round %d op %d (cancelMidExec=%v) = %+v, want nil", round, i, op.cancelMidExec, got)
				}
				if op.del {
					delete(oracle[op.tree], op.key)
				} else {
					oracle[op.tree][op.key] = op.val
				}
			}
		}
	}

	if swept, err := db.SweepLeaked(context.Background()); err != nil || swept != 0 {
		t.Fatalf("SweepLeaked = (%d, %v), want (0, nil)", swept, err)
	}
	if rep, err := db.Scrub(context.Background()); err != nil || len(rep.Faults) != 0 {
		t.Fatalf("Scrub = (%+v, %v)", rep, err)
	}

	if err := db.View(func(tx *Tx) error {
		for treeName, wantMap := range oracle {
			tr, err := tx.Tree(treeName)
			if err != nil {
				return err
			}
			gotMap := map[string]string{}
			c := tr.Cursor()
			for ok := c.First(); ok; ok = c.Next() {
				val, verr := c.Value()
				if verr != nil {
					return verr
				}
				gotMap[string(c.Key())] = string(val)
			}
			if err := c.Err(); err != nil {
				return err
			}
			if !maps.Equal(gotMap, wantMap) {
				return fmt.Errorf("tree %s mismatch:\ngot  %v\nwant %v", treeName, gotMap, wantMap)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// TestScopedLargeScopeMapOverflowAndReuse exercises Tx.setScope and Tx.inScope
// when len(scope) > 8 (overflowing scopeSlice into Tx.scopeMap and reusing
// cleared scopeMap across pooled groupTxs), including parallel disjoint >8-tree
// scopes and out-of-scope refusals.
func TestScopedLargeScopeMapOverflowAndReuse(t *testing.T) {
	db, err := Create("", Options{Memory: true, MaxSize: 32 << 20}, func(tx *Tx) error {
		for i := 0; i < 22; i++ {
			if _, err := tx.CreateTree(fmt.Sprintf("t%02d", i), TreeConfig{}); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	scopeA := make([]string, 10)
	scopeB := make([]string, 10)
	for i := 0; i < 10; i++ {
		scopeA[i] = fmt.Sprintf("t%02d", i)
		scopeB[i] = fmt.Sprintf("t%02d", i+10)
	}

	for round := 0; round < 6; round++ {
		var wg sync.WaitGroup
		errCh := make(chan error, 3)
		wg.Add(2)
		go func() {
			defer wg.Done()
			errCh <- db.UpdateScoped(context.Background(), scopeA, func(tx *Tx) error {
				trOut, err := tx.Tree("t20")
				if err != nil {
					return err
				}
				if err := trOut.Put([]byte("bad"), []byte("x")); !errors.Is(err, ErrOutOfScope) {
					return fmt.Errorf("out-of-scope Put = %v, want ErrOutOfScope", err)
				}
				for _, tn := range scopeA {
					tr, err := tx.Tree(tn)
					if err != nil {
						return err
					}
					if err := tr.Put(fmt.Appendf(nil, "r%d", round), []byte(tn)); err != nil {
						return err
					}
				}
				return nil
			})
		}()
		go func() {
			defer wg.Done()
			errCh <- db.UpdateScoped(context.Background(), scopeB, func(tx *Tx) error {
				for _, tn := range scopeB {
					tr, err := tx.Tree(tn)
					if err != nil {
						return err
					}
					if err := tr.Put(fmt.Appendf(nil, "r%d", round), []byte(tn)); err != nil {
						return err
					}
				}
				return nil
			})
		}()
		wg.Wait()
		close(errCh)
		for e := range errCh {
			if e != nil {
				t.Fatalf("round %d parallel >8-scope UpdateScoped: %v", round, e)
			}
		}

		if err := db.UpdateScoped(context.Background(), []string{"t00", "t01"}, func(tx *Tx) error {
			tr09, err := tx.Tree("t09")
			if err != nil {
				return err
			}
			if err := tr09.Put([]byte("leak-probe"), []byte("no")); !errors.Is(err, ErrOutOfScope) {
				return fmt.Errorf("stale scopeMap leaked permission to t09: %v", err)
			}
			tr00, err := tx.Tree("t00")
			if err != nil {
				return err
			}
			return tr00.Put(fmt.Appendf(nil, "small-%d", round), []byte("ok"))
		}); err != nil {
			t.Fatalf("round %d post-map small scope check: %v", round, err)
		}
	}
}

// TestBatchAcquireCtxMultiCallerAndFaultedPrecedence exercises:
//  1. batchAcquireCtx with multiple distinct cancellable contexts in one
//     CrossProcess batch waiting on <path>.lock (partial cancel keeps waiting;
//     canceling all contexts aborts the writer-lock wait immediately).
//  2. ErrFaulted precedence over both pre-canceled and concurrently-canceled
//     contexts across UpdateContext and UpdateScopedContext.
func TestBatchAcquireCtxMultiCallerAndFaultedPrecedence(t *testing.T) {
	t.Run("distinct-ctxs-all-cancel-and-mixed-nil", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "bctx.pando")
		cpOpt := Options{
			CrossProcess: &CrossProcessOptions{MaxReaders: 32, RetryInterval: 2 * time.Millisecond},
		}
		dbA, err := Create(path, cpOpt, func(tx *Tx) error {
			_, err := tx.CreateTree("t", TreeConfig{})
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
		defer dbA.Close()

		dbB, err := Open(path, cpOpt)
		if err != nil {
			t.Fatal(err)
		}
		defer dbB.Close()

		bIn, bRelease := make(chan struct{}), make(chan struct{})
		b1Done := make(chan error, 1)
		go func() {
			b1Done <- dbB.Update(context.Background(), func(*Tx) error {
				close(bIn)
				<-bRelease
				return nil
			})
		}()
		<-bIn

		c1, stop1 := context.WithCancel(context.Background())
		c2, stop2 := context.WithCancel(context.Background())
		c3, stop3 := context.WithCancel(context.Background())
		defer stop1()
		defer stop2()
		defer stop3()

		var ran atomic.Int32
		errs := make(chan error, 3)
		for _, c := range []context.Context{c1, c2, c3} {
			go func(ctx context.Context) {
				errs <- dbB.Update(ctx, func(*Tx) error {
					ran.Add(1)
					return nil
				})
			}(c)
		}
		deadline := time.Now().Add(5 * time.Second)
		for dbB.Stats().WriteBacklog < 4 {
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for 3 queued updates (backlog=%d)", dbB.Stats().WriteBacklog)
			}
			time.Sleep(time.Millisecond)
		}

		close(bRelease)
		if err := <-b1Done; err != nil {
			t.Fatalf("b1Done: %v", err)
		}
		stop1()
		stop2()
		stop3()
		for i := 0; i < 3; i++ {
			if err := <-errs; err != nil && !errors.Is(err, context.Canceled) {
				t.Fatalf("distinct-ctx batch caller %d = %v, want nil or Canceled", i, err)
			}
		}

		aHeld2, aRel2 := make(chan struct{}), make(chan struct{})
		aDone2 := make(chan error, 1)
		go func() {
			aDone2 <- dbA.Update(context.Background(), func(*Tx) error {
				close(aHeld2)
				<-aRel2
				return nil
			})
		}()
		<-aHeld2

		c0, stop0 := context.WithCancel(context.Background())
		c0Err := make(chan error, 1)
		go func() {
			c0Err <- dbB.Update(c0, func(*Tx) error { return nil })
		}()
		for dbB.Stats().WriteBacklog < 1 {
			time.Sleep(time.Millisecond)
		}
		time.Sleep(3 * time.Millisecond)

		d1, cancelD1 := context.WithCancel(context.Background())
		d2, cancelD2 := context.WithCancel(context.Background())
		defer cancelD1()
		defer cancelD2()
		d1Err := make(chan error, 1)
		d2Err := make(chan error, 1)
		go func() { d1Err <- dbB.Update(d1, func(*Tx) error { ran.Add(10); return nil }) }()
		go func() {
			d2Err <- dbB.UpdateScoped(d2, []string{"t"}, func(*Tx) error { ran.Add(100); return nil })
		}()
		for dbB.Stats().WriteBacklog < 3 {
			time.Sleep(time.Millisecond)
		}

		stop0()
		if err := <-c0Err; !errors.Is(err, context.Canceled) {
			close(aRel2)
			t.Fatalf("c0 = %v, want context.Canceled", err)
		}
		time.Sleep(5 * time.Millisecond)

		cancelD1()
		time.Sleep(6 * time.Millisecond)
		select {
		case err := <-d2Err:
			close(aRel2)
			t.Fatalf("d2 exited prematurely (%v) while <path>.lock was held and d2 was uncanceled", err)
		default:
		}

		cancelD2()
		for i, ch := range []chan error{d1Err, d2Err} {
			select {
			case err := <-ch:
				if !errors.Is(err, context.Canceled) {
					close(aRel2)
					t.Fatalf("d%d = %v, want context.Canceled", i+1, err)
				}
			case <-time.After(3 * time.Second):
				close(aRel2)
				t.Fatalf("d%d did not abort writer-lock wait after all batch contexts canceled", i+1)
			}
		}
		close(aRel2)
		if err := <-aDone2; err != nil {
			t.Fatalf("aDone2: %v", err)
		}
	})

	t.Run("faulted-precedence-over-canceled-ctx", func(t *testing.T) {
		sv := newSimVFS(16 << 20)
		db, err := createWithVFS("", Options{MaxSize: 16 << 20, writeQueueCap: 2}, sv, func(tx *Tx) error {
			_, err := tx.CreateTree("t", TreeConfig{})
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = db.Close() }()

		inClosure, releaseClosure := make(chan struct{}), make(chan struct{})
		b1Err := make(chan error, 1)
		go func() {
			b1Err <- db.Update(context.Background(), func(tx *Tx) error {
				tr, err := tx.Tree("t")
				if err != nil {
					return err
				}
				close(inClosure)
				<-releaseClosure
				return tr.Put([]byte("k"), []byte("fault"))
			})
		}()
		<-inClosure

		qCtx1, qCancel1 := context.WithCancel(context.Background())
		qCtx2, qCancel2 := context.WithCancel(context.Background())
		wCtx, wCancel := context.WithCancel(context.Background())
		qErr1 := make(chan error, 1)
		qErr2 := make(chan error, 1)
		wErr := make(chan error, 1)
		go func() {
			qErr1 <- db.Update(qCtx1, func(*Tx) error { return nil })
		}()
		go func() {
			qErr2 <- db.UpdateScoped(qCtx2, []string{"t"}, func(*Tx) error { return nil })
		}()
		go func() {
			_, err := db.WaitCommit(wCtx, 1)
			wErr <- err
		}()
		for db.Stats().WriteBacklog < 3 || db.waitCh.Load() == nil {
			time.Sleep(time.Millisecond)
		}

		sv.SetFsyncGate(1, 1)
		close(releaseClosure)
		if err := <-b1Err; !errors.Is(err, ErrFaulted) {
			t.Fatalf("faulting commit = %v, want ErrFaulted", err)
		}
		qCancel1()
		qCancel2()
		wCancel()
		if err := <-qErr1; !errors.Is(err, ErrFaulted) {
			t.Fatalf("queued UpdateContext = %v, want ErrFaulted", err)
		}
		if err := <-qErr2; !errors.Is(err, ErrFaulted) {
			t.Fatalf("queued UpdateScopedContext = %v, want ErrFaulted", err)
		}
		if err := <-wErr; !errors.Is(err, ErrFaulted) {
			t.Fatalf("parked WaitCommit = %v, want ErrFaulted", err)
		}

		preCanceled, preStop := context.WithCancel(context.Background())
		preStop()
		if err := db.Update(preCanceled, func(*Tx) error { return nil }); !errors.Is(err, ErrFaulted) {
			t.Fatalf("UpdateContext(canceled) on faulted DB = %v, want ErrFaulted", err)
		}
		if err := db.UpdateScoped(preCanceled, []string{"t"}, func(*Tx) error { return nil }); !errors.Is(err, ErrFaulted) {
			t.Fatalf("UpdateScopedContext(canceled) on faulted DB = %v, want ErrFaulted", err)
		}
		if _, err := db.WaitCommit(preCanceled, 0); !errors.Is(err, ErrFaulted) {
			t.Fatalf("WaitCommit(canceled) on faulted DB = %v, want ErrFaulted", err)
		}
	})
}
