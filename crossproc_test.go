package pando

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/greatliontech/pando/internal/node"
	"github.com/greatliontech/pando/internal/pager"
	"github.com/greatliontech/pando/internal/tree"
)

func TestCrossProcessOptionValidationAndModeExclusion(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "mode.pando")

	// 1. Anchored + CrossProcess must be rejected by Create, Open, and OpenOrCreate.
	badAnchored := Options{
		Anchored:     true,
		CrossProcess: &CrossProcessOptions{},
	}
	if _, err := Create(path, badAnchored, nil); err == nil {
		t.Fatal("expected Create to reject Anchored + CrossProcess")
	}
	if _, err := Open(path, badAnchored); err == nil {
		t.Fatal("expected Open to reject Anchored + CrossProcess")
	}
	if _, err := OpenOrCreate(path, badAnchored, nil); err == nil {
		t.Fatal("expected OpenOrCreate to reject Anchored + CrossProcess")
	}

	// 2. Invalid MaxReaders, RetryInterval, empty path, and injected VFS must fail.
	for _, tc := range []Options{
		{CrossProcess: &CrossProcessOptions{MaxReaders: -1}},
		{CrossProcess: &CrossProcessOptions{MaxReaders: pager.MaxAllowedReaders + 1}},
		{CrossProcess: &CrossProcessOptions{RetryInterval: -time.Millisecond}},
	} {
		if _, err := Create(path, tc, nil); err == nil {
			t.Fatalf("Create accepted invalid options %+v", tc.CrossProcess)
		}
		if _, err := OpenOrCreate(path, tc, nil); err == nil {
			t.Fatalf("OpenOrCreate accepted invalid options %+v", tc.CrossProcess)
		}
	}
	if _, err := Create("", Options{CrossProcess: &CrossProcessOptions{}}, nil); err == nil {
		t.Fatal("expected empty path refusal with CrossProcess")
	}
	type stubVFS struct{ pager.VFS }
	if _, err := createWithVFS(path, Options{CrossProcess: &CrossProcessOptions{}}, &stubVFS{}, nil); err == nil {
		t.Fatal("expected injected VFS refusal with CrossProcess")
	}

	// 3. Single-process Create/Open creates zero .lock sidecar and blocks CrossProcess Open with ErrLocked.
	spDB, err := Create(path, Options{}, func(tx *Tx) error {
		tr, err := tx.CreateTree("t", TreeConfig{})
		if err != nil {
			return err
		}
		return tr.Put([]byte("k"), []byte("v1"))
	})
	if err != nil {
		t.Fatalf("single-process Create: %v", err)
	}
	if _, err := os.Stat(path + ".lock"); !errors.Is(err, os.ErrNotExist) {
		_ = spDB.Close()
		t.Fatalf("single-process Create created .lock sidecar: %v", err)
	}
	if _, err := Open(path, Options{CrossProcess: &CrossProcessOptions{}}); !errors.Is(err, ErrLocked) {
		_ = spDB.Close()
		t.Fatalf("CrossProcess Open while single-process open = %v, want ErrLocked", err)
	}
	if err := spDB.Close(); err != nil {
		t.Fatal(err)
	}

	// 4. CrossProcess Open allows multiple CrossProcess handles while blocking single-process Open with ErrLocked.
	cpOpt := Options{CrossProcess: &CrossProcessOptions{MaxReaders: 8, RetryInterval: 5 * time.Millisecond}}
	cp1, err := Open(path, cpOpt)
	if err != nil {
		t.Fatalf("CrossProcess Open 1: %v", err)
	}
	defer cp1.Close()

	cp2, err := Open(path, cpOpt)
	if err != nil {
		t.Fatalf("CrossProcess Open 2: %v", err)
	}
	defer cp2.Close()

	if _, err := Open(path, Options{}); !errors.Is(err, ErrLocked) {
		t.Fatalf("single-process Open while CrossProcess open = %v, want ErrLocked", err)
	}
}

func TestOpenOrCreateSemanticsAndConcurrentRace(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "ooc.pando")

	// 1. Fresh OpenOrCreate invokes init once with Tx.Seq() == 1; reopening invokes init 0 times.
	var initCalls atomic.Int32
	db1, err := OpenOrCreate(path, Options{}, func(tx *Tx) error {
		initCalls.Add(1)
		if got := tx.Seq(); got != 1 {
			return fmt.Errorf("init Tx.Seq() = %d, want 1", got)
		}
		tr, err := tx.CreateTree("meta", TreeConfig{})
		if err != nil {
			return err
		}
		return tr.Put([]byte("schema"), []byte("v1"))
	})
	if err != nil {
		t.Fatalf("OpenOrCreate fresh: %v", err)
	}
	if got := initCalls.Load(); got != 1 {
		t.Fatalf("initCalls = %d, want 1", got)
	}
	if err := db1.Close(); err != nil {
		t.Fatal(err)
	}

	db2, err := OpenOrCreate(path, Options{}, func(tx *Tx) error {
		initCalls.Add(1)
		t.Error("init unexpectedly called on existing store")
		return nil
	})
	if err != nil {
		t.Fatalf("OpenOrCreate existing: %v", err)
	}
	if got := initCalls.Load(); got != 1 {
		t.Fatalf("initCalls after existing open = %d, want 1", got)
	}
	if err := db2.View(func(tx *Tx) error {
		tr, err := tx.Tree("meta")
		if err != nil {
			return err
		}
		v, ok, err := tr.Get([]byte("schema"))
		if err != nil || !ok || string(v) != "v1" {
			t.Fatalf("Get(schema) = (%q, %v, %v), want (v1, true, nil)", v, ok, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := db2.Close(); err != nil {
		t.Fatal(err)
	}

	// 2. Corrupt file at path refuses with ErrCorrupt without calling init.
	corruptPath := filepath.Join(dir, "corrupt.pando")
	if err := os.WriteFile(corruptPath, []byte("not-a-pando-store"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenOrCreate(corruptPath, Options{}, func(tx *Tx) error {
		t.Error("init called over corrupt store")
		return nil
	}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("OpenOrCreate over corrupt file = %v, want ErrCorrupt", err)
	}

	// 3. 12-way concurrent CrossProcess OpenOrCreate race: all 12 handles succeed and converge on 1 store.
	racePath := filepath.Join(dir, "race-ooc.pando")
	cpOpt := Options{
		MaxSize:      1 << 26,
		CrossProcess: &CrossProcessOptions{MaxReaders: 32, RetryInterval: 2 * time.Millisecond},
	}
	const n = 12
	handles := make([]*DB, n)
	errs := make([]error, n)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			handles[i], errs[i] = OpenOrCreate(racePath, cpOpt, func(tx *Tx) error {
				if got := tx.Seq(); got != 1 {
					return fmt.Errorf("init Tx.Seq() = %d, want 1", got)
				}
				tr, err := tx.CreateTree("boot", TreeConfig{})
				if err != nil {
					return err
				}
				return tr.Put([]byte("winner"), []byte(fmt.Sprintf("g-%d", i)))
			})
		}(i)
	}
	close(start)
	wg.Wait()
	t.Cleanup(func() {
		for i := range handles {
			if handles[i] != nil {
				_ = handles[i].Close()
			}
		}
	})

	var expectedVal string
	for i := 0; i < n; i++ {
		if errs[i] != nil {
			t.Fatalf("concurrent OpenOrCreate[%d] failed: %v", i, errs[i])
		}
		if err := handles[i].View(func(tx *Tx) error {
			if got := tx.Seq(); got != 1 {
				t.Fatalf("handle %d View Tx.Seq() = %d, want 1", i, got)
			}
			tr, err := tx.Tree("boot")
			if err != nil {
				return err
			}
			v, ok, err := tr.Get([]byte("winner"))
			if err != nil || !ok {
				t.Fatalf("handle %d Get(winner) = (%q, %v, %v)", i, v, ok, err)
			}
			if i == 0 {
				expectedVal = string(v)
			} else if string(v) != expectedVal {
				t.Fatalf("handle %d observed %q, want %q (divergent stores!)", i, v, expectedVal)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < n; i++ {
		h := handles[i]
		handles[i] = nil
		if err := h.Close(); err != nil {
			t.Fatalf("Close[%d]: %v", i, err)
		}
	}
}

func TestTxSeqAndWaitCommitSingleAndCrossProcess(t *testing.T) {
	dir := t.TempDir()

	// Part A: Single-process Tx.Seq() (Update, UpdateScoped parallel, View, Snapshot.View, post-closure panic)
	// and zero-tax lazy WaitCommit.
	spPath := filepath.Join(dir, "sp.pando")
	var escapedTx *Tx
	db, err := Create(spPath, Options{}, func(tx *Tx) error {
		if got := tx.Seq(); got != 1 {
			return fmt.Errorf("Create init Tx.Seq() = %d, want 1", got)
		}
		if _, err := tx.CreateTree("a", TreeConfig{}); err != nil {
			return err
		}
		_, err := tx.CreateTree("b", TreeConfig{})
		return err
	})
	if err != nil {
		t.Fatal(err)
	}

	// Rolled-back Update must not advance Seq; next Update still sees candidate Seq == 2.
	var rbSeq uint64
	_ = db.Update(context.Background(), func(tx *Tx) error {
		rbSeq = tx.Seq()
		tr, _ := tx.Tree("a")
		_ = tr.Put([]byte("k"), []byte("rolled-back"))
		return errors.New("abort")
	})
	if rbSeq != 2 {
		t.Fatalf("rolled-back Update Tx.Seq() = %d, want 2", rbSeq)
	}

	if err := db.Update(context.Background(), func(tx *Tx) error {
		escapedTx = tx
		if got := tx.Seq(); got != 2 {
			return fmt.Errorf("Update after rollback Tx.Seq() = %d, want 2", got)
		}
		tr, err := tx.Tree("a")
		if err != nil {
			return err
		}
		return tr.Put([]byte("k"), []byte("v2"))
	}); err != nil {
		t.Fatal(err)
	}

	// Post-closure Tx.Seq() must panic per REQ-batch-handle-lifetime.
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("expected panic from Tx.Seq() after closure returned")
			}
		}()
		_ = escapedTx.Seq()
	}()

	// Parallel UpdateScoped batch: hold write path briefly so two disjoint UpdateScoped closures batch together,
	// verifying both closures observe identical candidate Seq == 4.
	holdInBatch := make(chan struct{})
	allowFinish := make(chan struct{})
	go func() {
		_ = db.Update(context.Background(), func(tx *Tx) error {
			close(holdInBatch)
			<-allowFinish
			tr, _ := tx.Tree("a")
			return tr.Put([]byte("k"), []byte("v3"))
		})
	}()
	<-holdInBatch

	var seqA, seqB atomic.Uint64
	var wgPar sync.WaitGroup
	wgPar.Add(2)
	go func() {
		defer wgPar.Done()
		if err := db.UpdateScoped(context.Background(), []string{"a"}, func(tx *Tx) error {
			seqA.Store(tx.Seq())
			tr, err := tx.Tree("a")
			if err != nil {
				return err
			}
			return tr.Put([]byte("ka"), []byte("va"))
		}); err != nil {
			t.Errorf("UpdateScoped a: %v", err)
		}
	}()
	go func() {
		defer wgPar.Done()
		if err := db.UpdateScoped(context.Background(), []string{"b"}, func(tx *Tx) error {
			seqB.Store(tx.Seq())
			tr, err := tx.Tree("b")
			if err != nil {
				return err
			}
			return tr.Put([]byte("kb"), []byte("vb"))
		}); err != nil {
			t.Errorf("UpdateScoped b: %v", err)
		}
	}()
	// Wait until both scoped updates are queued behind the held Update.
	deadline := time.Now().Add(5 * time.Second)
	for db.WritePressure().Backlog < 3 {
		if time.Now().After(deadline) {
			close(allowFinish)
			wgPar.Wait()
			t.Fatalf("timed out waiting for parallel UpdateScoped backlog >= 3 (got %d)", db.WritePressure().Backlog)
		}
		time.Sleep(500 * time.Microsecond)
	}
	close(allowFinish)
	wgPar.Wait()

	if seqA.Load() != 4 || seqB.Load() != 4 {
		t.Fatalf("parallel UpdateScoped Seq = (%d, %d), want (4, 4)", seqA.Load(), seqB.Load())
	}
	if st := db.Stats(); st.ParallelBatches < 1 {
		t.Fatalf("ParallelBatches = %d, want >= 1", st.ParallelBatches)
	}

	// Verify waitCh remained nil across all unwaited single-process commits!
	if db.waitCh.Load() != nil {
		t.Fatal("single-process waitCh allocated before WaitCommit was ever called")
	}

	sn, err := db.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sn.Close() }()
	if sn.Seq() != 4 {
		t.Fatalf("Snapshot.Seq() = %d, want 4", sn.Seq())
	}
	if err := sn.View(func(tx *Tx) error {
		if tx.Seq() != sn.Seq() {
			t.Fatalf("Snapshot.View Tx.Seq() = %d, want %d", tx.Seq(), sn.Seq())
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	_ = sn.Close()

	// Immediate WaitCommit (cur == 4 > afterSeq == 3) with pre-cancelled ctx still returns (4, nil)
	// and still keeps waitCh == nil!
	preCtx, preCancel := context.WithCancel(context.Background())
	preCancel()
	if got, err := db.WaitCommit(preCtx, 3); err != nil || got != 4 {
		t.Fatalf("immediate WaitCommit(preCancelled, 3) = (%d, %v), want (4, nil)", got, err)
	}
	if _, err := db.WaitCommit(preCtx, 4); !errors.Is(err, context.Canceled) {
		t.Fatalf("WaitCommit(preCancelled, 4) = %v, want context.Canceled", err)
	}
	if db.waitCh.Load() != nil {
		t.Fatal("non-blocking WaitCommit allocated waitCh")
	}

	// Blocking single-process WaitCommit across 3 concurrent waiters.
	type waitOutcome struct {
		seq uint64
		err error
	}
	woke := make(chan waitOutcome, 3)
	var spEntered atomic.Int32
	for i := 0; i < 3; i++ {
		go func() {
			spEntered.Add(1)
			s, werr := db.WaitCommit(context.Background(), 4)
			woke <- waitOutcome{seq: s, err: werr}
		}()
	}
	waitDeadline := time.Now().Add(2 * time.Second)
	for spEntered.Load() < 3 || db.waitCh.Load() == nil {
		if time.Now().After(waitDeadline) {
			t.Fatal("timed out waiting for single-process WaitCommit waiters to park")
		}
		runtime.Gosched()
	}
	// Yield briefly so the remaining 2 goroutines enter their select on *waitCh.
	for i := 0; i < 64; i++ {
		runtime.Gosched()
	}
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, _ := tx.Tree("a")
		return tr.Put([]byte("k"), []byte("v5"))
	}); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		out := <-woke
		if out.err != nil || out.seq != 5 {
			t.Fatalf("WaitCommit woke with (%d, %v), want (5, nil)", out.seq, out.err)
		}
	}

	// DB.Close() wakes parked WaitCommit immediately with ErrClosed even while an active View holds a stripe!
	viewEntered := make(chan struct{})
	releaseView := make(chan struct{})
	var relViewOnce sync.Once
	closeReleaseView := func() { relViewOnce.Do(func() { close(releaseView) }) }
	defer closeReleaseView()
	viewDone := make(chan struct{})
	go func() {
		defer close(viewDone)
		_ = db.View(func(tx *Tx) error {
			close(viewEntered)
			<-releaseView
			return nil
		})
	}()
	<-viewEntered

	closeWaitErr := make(chan error, 1)
	go func() {
		_, werr := db.WaitCommit(context.Background(), 5)
		closeWaitErr <- werr
	}()
	waitParkDeadline := time.Now().Add(5 * time.Second)
	for db.waitCh.Load() == nil {
		if time.Now().After(waitParkDeadline) {
			t.Fatal("timed out waiting for close-race WaitCommit to park")
		}
		runtime.Gosched()
	}

	closeFinished := make(chan error, 1)
	go func() {
		closeFinished <- db.Close()
	}()
	select {
	case werr := <-closeWaitErr:
		if !errors.Is(werr, ErrClosed) {
			t.Fatalf("WaitCommit during Close = %v, want ErrClosed", werr)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("WaitCommit hung while Close waited on active View")
	}
	closeReleaseView()
	<-viewDone
	if err := <-closeFinished; err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Part B: Cross-process WaitCommit wakeup across independent DB handles.
	cpPath := filepath.Join(dir, "cp-wait.pando")
	cpOpt := Options{CrossProcess: &CrossProcessOptions{MaxReaders: 8, RetryInterval: 5 * time.Millisecond}}
	dbW, err := Create(cpPath, cpOpt, func(tx *Tx) error {
		_, err := tx.CreateTree("t", TreeConfig{})
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	defer dbW.Close()

	dbR, err := Open(cpPath, cpOpt)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = dbR.Close() })

	cpWaitDone := make(chan waitOutcome, 3)
	for i := 0; i < 3; i++ {
		go func() {
			seq, werr := dbR.WaitCommit(context.Background(), 1)
			cpWaitDone <- waitOutcome{seq: seq, err: werr}
		}()
	}
	cpWaitDeadline := time.Now().Add(2 * time.Second)
	for dbR.coord.Waiters() < 3 {
		if time.Now().After(cpWaitDeadline) {
			t.Fatalf("timed out waiting for 3 cross-process WaitCommit waiters (got %d)", dbR.coord.Waiters())
		}
		runtime.Gosched()
	}
	if err := dbW.Update(context.Background(), func(tx *Tx) error {
		tr, _ := tx.Tree("t")
		return tr.Put([]byte("hello"), []byte("world"))
	}); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		select {
		case out := <-cpWaitDone:
			if out.err != nil || out.seq != 2 {
				t.Fatalf("cross-process WaitCommit = (%d, %v), want (2, nil)", out.seq, out.err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("cross-process WaitCommit timed out")
		}
	}

	// Closing dbR wakes parked WaitCommit on dbR with ErrClosed while racing Stats() never panics!
	cpCloseErr := make(chan error, 1)
	go func() {
		_, werr := dbR.WaitCommit(context.Background(), 2)
		cpCloseErr <- werr
	}()
	cpCloseDeadline := time.Now().Add(2 * time.Second)
	for dbR.coord.Waiters() < 1 {
		if time.Now().After(cpCloseDeadline) {
			t.Fatal("timed out waiting for dbR WaitCommit waiter to register")
		}
		runtime.Gosched()
	}

	var statsWG sync.WaitGroup
	stopStats := make(chan struct{})
	var stopStatsOnce sync.Once
	finishStats := func() {
		stopStatsOnce.Do(func() {
			close(stopStats)
			statsWG.Wait()
		})
	}
	defer finishStats()
	for g := 0; g < 3; g++ {
		statsWG.Add(1)
		go func() {
			defer statsWG.Done()
			for {
				select {
				case <-stopStats:
					return
				default:
					_ = dbR.Stats()
				}
			}
		}()
	}
	if err := dbR.Close(); err != nil {
		t.Fatal(err)
	}
	finishStats()
	if postSt := dbR.Stats(); postSt.OpenPins != 0 || postSt.PinnedStates != 0 || postSt.OldestPinnedSeq != 0 {
		t.Fatalf("post-close dbR Stats = %+v, want zero pin gauges", postSt)
	}
	if err := <-cpCloseErr; !errors.Is(err, ErrClosed) {
		t.Fatalf("dbR WaitCommit on Close = %v, want ErrClosed", err)
	}

	// Latching ErrFaulted on a CrossProcess handle (slot written into OS cache,
	// then slot barrier fails!) wakes local parked WaitCommit with ErrFaulted
	// immediately and never publishes the un-barriered Seq into <path>.lock!
	faultPath := filepath.Join(dir, "cp-fault.pando")
	osv, err := pager.CreateOSVFS(faultPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = osv.Close() })
	fv := &faultVFS{VFS: osv}
	dbFault, err := createWithVFS(faultPath, Options{}, fv, func(tx *Tx) error {
		_, err := tx.CreateTree("t", TreeConfig{})
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = dbFault.Close() })
	if err := dbFault.p.AttachCoordinator(faultPath, pager.CoordinatorOptions{MaxReaders: 4, RetryInterval: 2 * time.Millisecond}); err != nil {
		t.Fatal(err)
	}
	dbFault.coord = dbFault.p.Coordinator()

	fWaitRes := make(chan error, 1)
	go func() {
		_, werr := dbFault.WaitCommit(context.Background(), 1)
		fWaitRes <- werr
	}()
	fDeadline := time.Now().Add(2 * time.Second)
	for dbFault.coord.Waiters() < 1 {
		if time.Now().After(fDeadline) {
			t.Fatal("timed out waiting for dbFault WaitCommit")
		}
		runtime.Gosched()
	}

	// Pass data barrier (1st sync), write Slot B (Seq=2), then fail slot barrier (2nd sync)!
	fv.skipSyncs.Store(1)
	fv.failSync.Store(true)
	uerr := dbFault.Update(context.Background(), func(tx *Tx) error {
		tr, _ := tx.Tree("t")
		return tr.Put([]byte("k"), []byte("unbarriered"))
	})
	if !errors.Is(uerr, ErrFaulted) {
		t.Fatalf("slot-barrier failure Update = %v, want ErrFaulted", uerr)
	}
	select {
	case werr := <-fWaitRes:
		if !errors.Is(werr, ErrFaulted) {
			t.Fatalf("WaitCommit after slot-barrier fault = %v, want ErrFaulted", werr)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("WaitCommit hung after ErrFaulted")
	}
	if got := dbFault.coord.CommittedSeq(); got != 1 {
		t.Fatalf("CommittedSeq published un-barriered Seq = %d, want 1", got)
	}
	_ = dbFault.Close()
	_ = osv.Close()
}

func TestCrossProcessReadersFullReclaimSafetyCacheInvalidationAndMaint(t *testing.T) {
	encKey := bytes.Repeat([]byte{0x3C}, 32)
	for _, tc := range []struct {
		name string
		key  []byte
	}{
		{name: "checksums", key: nil},
		{name: "encrypted", key: encKey},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "shared.pando")
			opt := Options{
				EncryptionKey: tc.key,
				CrossProcess: &CrossProcessOptions{
					MaxReaders:    2,
					RetryInterval: 5 * time.Millisecond,
				},
			}

			dbA, err := Create(path, opt, func(tx *Tx) error {
				tr, err := tx.CreateTree("data", TreeConfig{})
				if err != nil {
					return err
				}
				// Inline + overflow extent (>16 KiB) values.
				if err := tr.Put([]byte("inline"), []byte("v1-inline")); err != nil {
					return err
				}
				return tr.Put([]byte("large"), bytes.Repeat([]byte("A"), 20*1024))
			})
			if err != nil {
				t.Fatalf("Create: %v", err)
			}
			defer dbA.Close()

			dbB, err := Open(path, opt)
			if err != nil {
				t.Fatalf("Open dbB: %v", err)
			}
			defer dbB.Close()

			// 1. Reader-slot saturation (MaxReaders == 2), panic pin-release, and writer Open under full reader slots!
			func() {
				defer func() { _ = recover() }()
				_ = dbB.View(func(tx *Tx) error {
					panic("boom")
				})
			}()

			sn1, err := dbA.Snapshot()
			if err != nil {
				t.Fatalf("sn1: %v", err)
			}
			defer sn1.Close()
			sn2, err := dbB.Snapshot()
			if err != nil {
				t.Fatalf("sn2: %v", err)
			}
			defer sn2.Close()
			if sn3, err := dbB.Snapshot(); !errors.Is(err, ErrReadersFull) {
				if sn3 != nil {
					_ = sn3.Close()
				}
				t.Fatalf("3rd Snapshot = %v, want ErrReadersFull", err)
			}
			if err := dbA.View(func(*Tx) error { return nil }); !errors.Is(err, ErrReadersFull) {
				t.Fatalf("3rd View = %v, want ErrReadersFull", err)
			}
			// Stats on dbA counts both local sn1 and peer sn2!
			if st := dbA.Stats(); st.OpenPins != 2 {
				t.Fatalf("Stats().OpenPins = %d, want 2 (1 local + 1 peer)", st.OpenPins)
			}

			// Even with all 2 reader slots occupied, a 3rd handle (dbC) can Open and commit as the 1 writer!
			dbC, err := Open(path, opt)
			if err != nil {
				t.Fatalf("Open dbC while reader table full: %v", err)
			}
			t.Cleanup(func() { _ = dbC.Close() })
			if err := dbC.Update(context.Background(), func(tx *Tx) error {
				tr, err := tx.Tree("data")
				if err != nil {
					return err
				}
				return tr.Put([]byte("from-c"), []byte("ok"))
			}); err != nil {
				t.Fatalf("dbC Update while reader table full: %v", err)
			}
			_ = dbC.Close()
			_ = sn1.Close()

			// 2. Reclamation safety under peer pin (sn2 on dbB holds Seq == 1 while dbA churns 20 commits).
			for round := 0; round < 20; round++ {
				if err := dbA.Update(context.Background(), func(tx *Tx) error {
					tr, err := tx.Tree("data")
					if err != nil {
						return err
					}
					if err := tr.Put([]byte("inline"), []byte(fmt.Sprintf("v-round-%d", round))); err != nil {
						return err
					}
					if err := tr.Put([]byte("large"), bytes.Repeat([]byte{byte('B' + round%20)}, 20*1024)); err != nil {
						return err
					}
					return tr.Put([]byte(fmt.Sprintf("churn-%02d", round)), bytes.Repeat([]byte("X"), 6000))
				}); err != nil {
					t.Fatalf("churn round %d: %v", round, err)
				}
			}

			// sn2 (pinned at Seq 1 on dbB) MUST still observe exact Seq 1 inline + overflow bytes!
			if err := sn2.View(func(tx *Tx) error {
				tr, err := tx.Tree("data")
				if err != nil {
					return err
				}
				vIn, ok, err := tr.Get([]byte("inline"))
				if err != nil || !ok || string(vIn) != "v1-inline" {
					t.Fatalf("sn2 inline = (%q, %v, %v), want v1-inline", vIn, ok, err)
				}
				vLg, ok, err := tr.Get([]byte("large"))
				if err != nil || !ok || !bytes.Equal(vLg, bytes.Repeat([]byte("A"), 20*1024)) {
					t.Fatalf("sn2 large mismatch (len=%d ok=%v err=%v)", len(vLg), ok, err)
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			// Prime dbB's caches on latest state before releasing sn2, then release sn2 so dbA reuses freed units!
			if err := dbB.View(func(tx *Tx) error {
				tr, _ := tx.Tree("data")
				_, _, err := tr.Get([]byte("large"))
				return err
			}); err != nil {
				t.Fatal(err)
			}
			_ = sn2.Close()

			// 3. After releasing sn2, dbA deletes churn keys and reuses reclaimed unit IDs;
			// dbB's next View must invalidate plainCache + verifiedSets and read fresh bytes!
			if err := dbA.Update(context.Background(), func(tx *Tx) error {
				tr, err := tx.Tree("data")
				if err != nil {
					return err
				}
				for round := 0; round < 20; round++ {
					_, _ = tr.Delete([]byte(fmt.Sprintf("churn-%02d", round)))
				}
				return tr.Put([]byte("large"), bytes.Repeat([]byte("Z"), 20*1024))
			}); err != nil {
				t.Fatal(err)
			}
			for round := 0; round < 6; round++ {
				if err := dbA.Update(context.Background(), func(tx *Tx) error {
					tr, _ := tx.Tree("data")
					return tr.Put([]byte("large"), bytes.Repeat([]byte{byte('0' + round)}, 20*1024))
				}); err != nil {
					t.Fatal(err)
				}
			}
			wantLarge := bytes.Repeat([]byte("5"), 20*1024)
			if err := dbB.View(func(tx *Tx) error {
				tr, err := tx.Tree("data")
				if err != nil {
					return err
				}
				got, ok, err := tr.Get([]byte("large"))
				if err != nil || !ok || !bytes.Equal(got, wantLarge) {
					t.Fatalf("dbB View after peer unit reuse mismatch (len=%d ok=%v err=%v)", len(got), ok, err)
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}

			// 4. ShrinkSeq-bracketed frontier release: peer snapshot preceding the release commit defers OS truncation;
			// once closed, Checkpoint shrinks the file cleanly while concurrent peer Views run.
			sizePeakInfo, err := os.Stat(path)
			if err != nil {
				t.Fatal(err)
			}
			sizePeak := sizePeakInfo.Size()

			if err := dbA.Update(context.Background(), func(tx *Tx) error {
				tr, _ := tx.Tree("data")
				_, _ = tr.Delete([]byte("large"))
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			// Drain RPL across two small commits so tail units become pool-reclaimable.
			for i := 0; i < 4; i++ {
				if _, err := dbA.CompactStep(context.Background(), 64); err != nil {
					t.Fatalf("pre-pin CompactStep %d: %v", i, err)
				}
			}
			// Re-grow tail, hold peer snapshot BEFORE lowering frontier? Wait: a snapshot BEFORE delete pins the tail pages;
			// a snapshot AFTER delete (so tail pages ARE free in RPL) at Seq < compactCommitSeq allows HighWater to lower
			// while deferring OS file truncation until snBeforeCompact closes!
			if err := dbA.Update(context.Background(), func(tx *Tx) error {
				tr, _ := tx.Tree("data")
				for i := 0; i < 8; i++ {
					if err := tr.Put([]byte(fmt.Sprintf("tail-%d", i)), bytes.Repeat([]byte("T"), 16*1024)); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			grownInfo, err := os.Stat(path)
			if err != nil {
				t.Fatal(err)
			}
			grownSize := grownInfo.Size()
			_ = sizePeak

			if err := dbA.Update(context.Background(), func(tx *Tx) error {
				tr, _ := tx.Tree("data")
				for i := 0; i < 8; i++ {
					_, _ = tr.Delete([]byte(fmt.Sprintf("tail-%d", i)))
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			// Pin snBeforeCompact on dbB AFTER the delete commit, so the tail units ARE eligible for frontier release,
			// while snBeforeCompact.Seq() < compactCommitSeq defers applyShrink truncation!
			snBeforeCompact, err := dbB.Snapshot()
			if err != nil {
				t.Fatal(err)
			}
			defer snBeforeCompact.Close()
			for i := 0; i < 4; i++ {
				if _, err := dbA.CompactStep(context.Background(), 128); err != nil {
					t.Fatalf("CompactStep under peer pin: %v", err)
				}
			}
			if runtime.GOOS != "windows" {
				pinnedInfo, err := os.Stat(path)
				if err != nil {
					t.Fatal(err)
				}
				if pinnedInfo.Size() < grownSize {
					t.Fatalf("file shrank (%d -> %d) while peer snapshot pinned pre-release Seq %d", grownSize, pinnedInfo.Size(), snBeforeCompact.Seq())
				}
			}
			_ = snBeforeCompact.Close()

			// Run concurrent peer Views on dbA while PEER dbB commits a small Update,
			// proving deferred pendingShrink survives handoff across handles + small peer growth!
			stopViews := make(chan struct{})
			viewWG := sync.WaitGroup{}
			viewWG.Add(1)
			go func() {
				defer viewWG.Done()
				for {
					select {
					case <-stopViews:
						return
					default:
					}
					if verr := dbA.View(func(tx *Tx) error {
						tr, err := tx.Tree("data")
						if err != nil {
							return err
						}
						_, _, err = tr.Get([]byte("inline"))
						return err
					}); verr != nil && !errors.Is(verr, ErrReadersFull) {
						t.Errorf("concurrent peer View during shrink: %v", verr)
						return
					}
				}
			}()
			if err := dbB.Update(context.Background(), func(tx *Tx) error {
				tr, err := tx.Tree("data")
				if err != nil {
					return err
				}
				return tr.Put([]byte("shrink-handoff"), []byte("tiny"))
			}); err != nil {
				close(stopViews)
				viewWG.Wait()
				t.Fatal(err)
			}
			close(stopViews)
			viewWG.Wait()
			// If dbB.Update coincided with a transient (Seq=1, Root=0) pre-stabilize
			// window in the tight dbA.View loop and deferred truncation, peer dbB's
			// Checkpoint still derives pendingShrink from (sz, HighWater) and shrinks!
			if err := dbB.Checkpoint(context.Background()); err != nil {
				t.Fatal(err)
			}

			if runtime.GOOS != "windows" {
				shrunkInfo, err := os.Stat(path)
				if err != nil {
					t.Fatal(err)
				}
				if shrunkInfo.Size() >= grownSize {
					t.Fatalf("file did not shrink on peer commit handoff after snapshot closed: %d >= %d", shrunkInfo.Size(), grownSize)
				}
			}

			// 5. Defrag circuit abandonment when a peer handle commits mid-circuit.
			dbA.defrag = &defragCircuit{
				windows: []node.UnitRange{{Lo: 4, Hi: 8}},
				winSize: 4,
				names:   []string{"data"},
			}
			dbA.p.SetCircuitExclusions([]node.UnitRange{{Lo: 4, Hi: 8}})
			if err := dbB.Update(context.Background(), func(tx *Tx) error {
				tr, err := tx.Tree("data")
				if err != nil {
					return err
				}
				return tr.Put([]byte("peer-interrupt"), []byte("1"))
			}); err != nil {
				t.Fatal(err)
			}
			if err := dbA.Update(context.Background(), func(tx *Tx) error {
				tr, err := tx.Tree("data")
				if err != nil {
					return err
				}
				return tr.Put([]byte("after-adopt"), []byte("2"))
			}); err != nil {
				t.Fatal(err)
			}
			if dbA.defrag != nil || dbA.p.CircuitExclusionCount() != 0 {
				t.Fatalf("defrag circuit not abandoned on peer commit adoption: defrag=%v excl=%d", dbA.defrag, dbA.p.CircuitExclusionCount())
			}

			rep, err := dbB.Scrub(context.Background())
			if err != nil || len(rep.Faults) != 0 {
				t.Fatalf("Scrub = (%+v, %v), want 0 faults", rep, err)
			}

			// In checksums mode, verify peer commit advance also clears pageVerified:
			// prime dbB's pageVerified on data's current root, let dbA rewrite + reuse
			// so a verified unit gets new content, rot that new root on disk, and confirm
			// dbB's next View re-verifies and surfaces ErrDigest!
			if tc.key == nil {
				// Prime dbB's pageVerified for all currently live frames.
				var seenRoots []node.UnitID
				recordRoot := func() node.UnitID {
					var r node.UnitID
					if verr := dbB.View(func(tx *Tx) error {
						raw, _, gerr := tx.reg().Get([]byte("data"))
						if gerr != nil {
							return gerr
						}
						rec, derr := tree.DecodeRegRecord(raw)
						if derr != nil {
							return derr
						}
						r = rec.Root
						tr, terr := tx.Tree("data")
						if terr != nil {
							return terr
						}
						_, _, gerr = tr.Get([]byte("inline"))
						return gerr
					}); verr != nil {
						t.Fatal(verr)
					}
					return r
				}
				seenRoots = append(seenRoots, recordRoot())
				var reusedRoot node.UnitID
				for round := 0; round < 16; round++ {
					if uerr := dbA.Update(context.Background(), func(tx *Tx) error {
						tr, terr := tx.Tree("data")
						if terr != nil {
							return terr
						}
						return tr.Put([]byte("inline"), []byte(fmt.Sprintf("rot-probe-%d", round)))
					}); uerr != nil {
						t.Fatal(uerr)
					}
					r := recordRoot()
					for _, prev := range seenRoots {
						if prev == r {
							reusedRoot = r
							break
						}
					}
					if reusedRoot != 0 {
						break
					}
					seenRoots = append(seenRoots, r)
				}
				if reusedRoot == 0 {
					t.Fatal("expected data root unit ID to be reused across 16 overwrites")
				}
				// Advance once more so reusedRoot is retired, then back into reusedRoot WITHOUT dbB observing in between:
				relanded := false
				for round := 0; round < 32; round++ {
					var curR node.UnitID
					if uerr := dbA.Update(context.Background(), func(tx *Tx) error {
						tr, _ := tx.Tree("data")
						if perr := tr.Put([]byte("inline"), []byte(fmt.Sprintf("reland-%d", round))); perr != nil {
							return perr
						}
						curR = tr.t.Root()
						return nil
					}); uerr != nil {
						t.Fatal(uerr)
					}
					if curR == reusedRoot {
						relanded = true
						break
					}
				}
				if !relanded {
					t.Fatalf("expected data root to reland on reused unit %d", reusedRoot)
				}
				// Corrupt reusedRoot on disk (which dbB previously marked in pageVerified at an older Seq!).
				rotAt(t, path, reusedRoot, 20, []byte{0xFE, 0xED, 0xFA, 0xCE})
				if verr := dbB.View(func(tx *Tx) error {
					tr, terr := tx.Tree("data")
					if terr != nil {
						return terr
					}
					_, _, gerr := tr.Get([]byte("inline"))
					return gerr
				}); !errors.Is(verr, ErrDigest) {
					t.Fatalf("dbB View over rotted reused unit %d = %v, want ErrDigest (stale pageVerified!)", reusedRoot, verr)
				}
			}
		})
	}

	// 6. Cross-handle DropTreeLenient + SweepLeaked:
	// (a) Peer snapshot reaching a rotted tree makes SweepLeaked refuse with ErrDigest (proving peer Root is walked).
	// (b) Peer snapshot taken BEFORE the rotted tree existed allows SweepLeaked to reclaim the skipped unit while
	//     RETAINING FlagLeakPending on a 3rd handle with zero local skip provenance until that older peer snapshot closes!
	t.Run("lenient-drop-and-sweep-provenance", func(t *testing.T) {
		dir := t.TempDir()
		path := filepath.Join(dir, "sweep.pando")
		opt := Options{
			CrossProcess: &CrossProcessOptions{
				MaxReaders:    8,
				RetryInterval: 5 * time.Millisecond,
			},
		}
		dbA, err := Create(path, opt, func(tx *Tx) error {
			tr, err := tx.CreateTree("keep", TreeConfig{})
			if err != nil {
				return err
			}
			return tr.Put([]byte("k"), []byte("v"))
		})
		if err != nil {
			t.Fatal(err)
		}
		defer dbA.Close()

		dbB, err := Open(path, opt)
		if err != nil {
			t.Fatal(err)
		}
		defer dbB.Close()

		// snEarly pins Seq 1 (before tree "victim" exists).
		snEarly, err := dbB.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		defer snEarly.Close()

		// Create multi-leaf tree "victim" on dbA, pin snReachingVictim on dbB, then rot "victim"'s child leaf.
		branchRoot(t, dbA, "victim", 3000)
		snReachingVictim, err := dbB.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		defer snReachingVictim.Close()
		victimChild := firstBranchChild(t, dbA, "victim")
		rotAt(t, path, victimChild, 20, []byte{0xDE, 0xAD, 0xBE, 0xEF})

		dropRep := lenientDrop(t, dbA, "victim")
		if dropRep.SkippedUnits != 1 {
			t.Fatalf("SkippedUnits = %d, want 1", dropRep.SkippedUnits)
		}

		// Open fresh handle dbC (which never ran DropTreeLenient locally; adopts FlagLeakPending from disk).
		dbC, err := Open(path, opt)
		if err != nil {
			t.Fatal(err)
		}
		defer dbC.Close()

		// While snReachingVictim is open on dbB, dbC.SweepLeaked walks snReachingVictim's Root via <path>.lock
		// and refuses with ErrDigest!
		if _, err := dbC.SweepLeaked(context.Background()); !errors.Is(err, ErrDigest) {
			t.Fatalf("dbC.SweepLeaked while peer pins rotted tree = %v, want ErrDigest", err)
		}
		_ = snReachingVictim.Close()

		// Now only snEarly (Seq 1 < dropSeq) remains open on dbB: dbC.SweepLeaked reclaims victimChild,
		// AND retains FlagLeakPending because snEarly precedes dbC's open/adopted Seq!
		swept, err := dbC.SweepLeaked(context.Background())
		if err != nil || swept != 1 {
			t.Fatalf("dbC.SweepLeaked under snEarly = (%d, %v), want (1, nil)", swept, err)
		}
		if !dbC.p.LeakPending() {
			t.Fatal("dbC cleared FlagLeakPending while peer snEarly still preceded the lenient drop")
		}

		// Once snEarly closes, test maintTick with CompactBudget: -1 (compaction disabled)
		// on a daemon handle opened BEFORE a second lenient drop: maintTick must sync
		// peer FlagLeakPending and run SweepLeaked automatically!
		_ = snEarly.Close()
		if _, err := dbC.SweepLeaked(context.Background()); err != nil {
			t.Fatalf("final dbC.SweepLeaked: %v", err)
		}
		if dbC.p.LeakPending() {
			t.Fatal("FlagLeakPending remained set after all pre-drop snapshots closed")
		}

		// Open daemon handle at clean state (FlagLeakPending == false), then trigger a peer lenient drop on dbA.
		dbDaemon, err := Open(path, opt)
		if err != nil {
			t.Fatal(err)
		}
		defer dbDaemon.Close()

		branchRoot(t, dbA, "victim2", 3000)
		v2Child := firstBranchChild(t, dbA, "victim2")
		rotAt(t, path, v2Child, 20, []byte{0xCA, 0xFE, 0xBA, 0xBE})
		_ = lenientDrop(t, dbA, "victim2")

		// Without any local View on dbDaemon, maintTick with CompactBudget: -1 detects
		// peer CommittedSeq advance, adopts FlagLeakPending, sweeps v2Child, and settles!
		dbDaemon.maintTick(MaintenanceOptions{CompactBudget: -1}, 1)
		if dbDaemon.Stats().SweptUnits < 1 || dbDaemon.p.LeakPending() {
			t.Fatalf("dbDaemon maintTick(CompactBudget:-1) swept=%d leakPending=%v, want >=1 / false",
				dbDaemon.Stats().SweptUnits, dbDaemon.p.LeakPending())
		}

		// Also verify verifyRegistry's ErrReadersFull writer-lock fallback preserves FlagLeakPending
		// skip provenance when all MaxReaders slots are held by pre-drop snapshots!
		fullPath := filepath.Join(dir, "sweep-full.pando")
		fullOpt := Options{
			CrossProcess: &CrossProcessOptions{
				MaxReaders:    1,
				RetryInterval: 2 * time.Millisecond,
			},
		}
		dbFullA, err := Create(fullPath, fullOpt, func(tx *Tx) error {
			tr, err := tx.CreateTree("keep", TreeConfig{})
			if err != nil {
				return err
			}
			return tr.Put([]byte("k"), []byte("v"))
		})
		if err != nil {
			t.Fatal(err)
		}
		defer dbFullA.Close()

		dbFullB, err := Open(fullPath, fullOpt)
		if err != nil {
			t.Fatal(err)
		}
		defer dbFullB.Close()

		// Occupy the ONLY reader slot (MaxReaders == 1) at Seq 1 before the lenient drop!
		snOnly, err := dbFullB.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		defer snOnly.Close()

		if err := dbFullA.Update(context.Background(), func(tx *Tx) error {
			tr, err := tx.CreateTree("victim3", TreeConfig{})
			if err != nil {
				return err
			}
			val := bytes.Repeat([]byte("V"), 64)
			for i := 0; i < 400; i++ {
				if err := tr.Put([]byte(fmt.Sprintf("k-%04d", i)), val); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		var v3Child node.UnitID
		// Since all reader slots are full, inspect victim3's child inside a read-only Update on dbFullA.
		if err := dbFullA.Update(context.Background(), func(tx *Tx) error {
			raw, _, err := tx.reg().Get([]byte("victim3"))
			if err != nil {
				return err
			}
			rec, err := tree.DecodeRegRecord(raw)
			if err != nil {
				return err
			}
			v3Child = node.BranchPlain{}.Ptr0(ptrTo(dbFullA.nodeConfig(rec)), tx.r.Run(rec.Root, 1))
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		rotAt(t, fullPath, v3Child, 20, []byte{0x11, 0x22, 0x33, 0x44})
		_ = lenientDrop(t, dbFullA, "victim3")

		// Open dbFullC while snOnly occupies the sole reader slot (forces verifyRegistry ErrReadersFull fallback!).
		dbFullC, err := Open(fullPath, fullOpt)
		if err != nil {
			t.Fatalf("Open dbFullC under full reader slots: %v", err)
		}
		defer dbFullC.Close()

		if swept, err := dbFullC.SweepLeaked(context.Background()); err != nil || swept != 1 {
			t.Fatalf("dbFullC.SweepLeaked under snOnly = (%d, %v), want (1, nil)", swept, err)
		}
		if !dbFullC.p.LeakPending() {
			t.Fatal("dbFullC cleared FlagLeakPending while snOnly preceded the lenient drop")
		}
		_ = snOnly.Close()
		if _, err := dbFullC.SweepLeaked(context.Background()); err != nil {
			t.Fatal(err)
		}
		if dbFullC.p.LeakPending() {
			t.Fatal("dbFullC did not settle FlagLeakPending after snOnly closed")
		}

		// Verify a pre-stabilized {Seq: 1, Root: 0} floor sentinel in slot 0 never
		// deduplicates a real {Seq: 1, Root: R} snapshot in slot 1 during SweepLeaked!
		dedupPath := filepath.Join(dir, "sweep-dedup-seq1.pando")
		dedupOpt := Options{
			CrossProcess: &CrossProcessOptions{
				MaxReaders:    4,
				RetryInterval: 2 * time.Millisecond,
			},
		}
		dbDedupA, err := Create(dedupPath, dedupOpt, func(tx *Tx) error {
			tr, err := tx.CreateTree("seq1victim", TreeConfig{})
			if err != nil {
				return err
			}
			val := bytes.Repeat([]byte("S"), 64)
			for i := 0; i < 400; i++ {
				if err := tr.Put([]byte(fmt.Sprintf("k-%04d", i)), val); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		defer dbDedupA.Close()

		dbDedupB, err := Open(dedupPath, dedupOpt)
		if err != nil {
			t.Fatal(err)
		}
		defer dbDedupB.Close()

		// Reserve slot 0 while opening snSeq1 so snSeq1 lands in slot 1 (> 0),
		// leaving slot 0 free for the {Seq: 1, Root: 0} sentinel below.
		hold0, err := dbDedupA.coord.AcquireReaderSlot()
		if err != nil {
			t.Fatal(err)
		}
		snSeq1, err := dbDedupB.Snapshot()
		dbDedupA.coord.ReleaseReaderSlot(hold0)
		if err != nil {
			t.Fatal(err)
		}
		defer snSeq1.Close()

		s1Child := firstBranchChild(t, dbDedupA, "seq1victim")
		rotAt(t, dedupPath, s1Child, 20, []byte{0x99, 0x88, 0x77, 0x66})
		_ = lenientDrop(t, dbDedupA, "seq1victim")

		// Claim free slot (< snSeq1.slotIdx) and publish {Seq: 1, Root: 0} ahead of snSeq1's slot!
		sentinelSlot, err := dbDedupA.coord.AcquireReaderSlot()
		if err != nil {
			t.Fatal(err)
		}
		if sentinelSlot >= snSeq1.slotIdx {
			dbDedupA.coord.ReleaseReaderSlot(sentinelSlot)
			t.Fatalf("fixture: sentinelSlot %d >= snSeq1.slotIdx %d", sentinelSlot, snSeq1.slotIdx)
		}
		dbDedupA.coord.PublishReaderSlot(sentinelSlot, 1, 0)
		if _, err := dbDedupA.SweepLeaked(context.Background()); !errors.Is(err, ErrDigest) {
			dbDedupA.coord.ReleaseReaderSlot(sentinelSlot)
			t.Fatalf("SweepLeaked skipped {Seq:1, Root:R} behind {Seq:1, Root:0} sentinel: got %v, want ErrDigest", err)
		}
		dbDedupA.coord.ReleaseReaderSlot(sentinelSlot)
	})
}

func TestPropCrossProcessMultiHandleEquivalence(t *testing.T) {
	rootDir := t.TempDir()
	rapid.Check(t, func(t *rapid.T) {
		dir, err := os.MkdirTemp(rootDir, "iter-*")
		if err != nil {
			t.Fatal(err)
		}
		defer os.RemoveAll(dir)

		path := filepath.Join(dir, "prop.pando")
		encrypted := rapid.Bool().Draw(t, "encrypted")
		maxR := rapid.IntRange(2, 5).Draw(t, "maxReaders")
		var key []byte
		if encrypted {
			key = bytes.Repeat([]byte{0x7A}, 32)
		}
		opt := Options{
			EncryptionKey: key,
			CrossProcess: &CrossProcessOptions{
				MaxReaders:    maxR,
				RetryInterval: 2 * time.Millisecond,
			},
		}

		history := map[uint64]map[string]string{}
		curState := map[string]string{}

		h0, err := OpenOrCreate(path, opt, func(tx *Tx) error {
			_, err := tx.CreateTree("kv", TreeConfig{})
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
		h1, err := OpenOrCreate(path, opt, func(tx *Tx) error {
			t.Fatalf("second OpenOrCreate invoked init")
			return nil
		})
		if err != nil {
			_ = h0.Close()
			t.Fatal(err)
		}
		handles := []*DB{h0, h1}
		defer func() {
			for _, h := range handles {
				_ = h.Close()
			}
		}()

		curSeq := uint64(1)
		history[1] = maps.Clone(curState)

		type liveSnap struct {
			sn  *Snapshot
			seq uint64
		}
		var snaps []liveSnap
		defer func() {
			for _, ls := range snaps {
				_ = ls.sn.Close()
			}
		}()

		verifyMap := func(tx *Tx, want map[string]string) {
			tr, err := tx.Tree("kv")
			if err != nil {
				t.Fatal(err)
			}
			got := map[string]string{}
			cur := tr.Cursor()
			for ok := cur.First(); ok; ok = cur.Next() {
				v, verr := cur.Value()
				if verr != nil {
					t.Fatal(verr)
				}
				got[string(cur.Key())] = string(v)
			}
			if err := cur.Err(); err != nil {
				t.Fatal(err)
			}
			if !maps.Equal(got, want) {
				t.Fatalf("Seq %d state = %v, want %v", tx.Seq(), got, want)
			}
		}

		steps := rapid.IntRange(15, 35).Draw(t, "steps")
		for step := 0; step < steps; step++ {
			h := handles[rapid.IntRange(0, len(handles)-1).Draw(t, "handle")]
			switch rapid.IntRange(0, 6).Draw(t, "op") {
			case 0, 1: // Update Put/Delete
				k := fmt.Sprintf("k%02d", rapid.IntRange(0, 12).Draw(t, "key"))
				isDel := rapid.Bool().Draw(t, "del")
				valLen := rapid.IntRange(4, 5000).Draw(t, "valLen")
				v := string(bytes.Repeat([]byte{'a' + byte(step%26)}, valLen))
				var observedSeq uint64
				changed := false
				if err := h.Update(context.Background(), func(tx *Tx) error {
					observedSeq = tx.Seq()
					tr, err := tx.Tree("kv")
					if err != nil {
						return err
					}
					if isDel {
						existed, derr := tr.Delete([]byte(k))
						changed = existed
						return derr
					}
					changed = true
					return tr.Put([]byte(k), []byte(v))
				}); err != nil {
					t.Fatal(err)
				}
				if observedSeq != curSeq+1 {
					t.Fatalf("Update Tx.Seq() = %d, want %d", observedSeq, curSeq+1)
				}
				if changed {
					if isDel {
						delete(curState, k)
					} else {
						curState[k] = v
					}
					curSeq++
					history[curSeq] = maps.Clone(curState)
				}
			case 2: // View on chosen handle
				err := h.View(func(tx *Tx) error {
					if tx.Seq() != curSeq {
						t.Fatalf("View Tx.Seq() = %d, want latest %d", tx.Seq(), curSeq)
					}
					verifyMap(tx, curState)
					return nil
				})
				if len(snaps) == maxR {
					if !errors.Is(err, ErrReadersFull) {
						t.Fatalf("View at maxReaders=%d returned %v, want ErrReadersFull", maxR, err)
					}
				} else if err != nil {
					t.Fatal(err)
				}
			case 3: // Acquire Snapshot
				sn, err := h.Snapshot()
				if len(snaps) == maxR {
					if !errors.Is(err, ErrReadersFull) {
						t.Fatalf("Snapshot at maxReaders=%d returned %v, want ErrReadersFull", maxR, err)
					}
					continue
				}
				if err != nil {
					t.Fatal(err)
				}
				if sn.Seq() != curSeq {
					t.Fatalf("Snapshot.Seq() = %d, want %d", sn.Seq(), curSeq)
				}
				snaps = append(snaps, liveSnap{sn: sn, seq: curSeq})
			case 4: // Verify & optionally close a Snapshot
				if len(snaps) == 0 {
					continue
				}
				idx := rapid.IntRange(0, len(snaps)-1).Draw(t, "snapIdx")
				ls := snaps[idx]
				if err := ls.sn.View(func(tx *Tx) error {
					verifyMap(tx, history[ls.seq])
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				if rapid.Bool().Draw(t, "closeSnap") {
					_ = ls.sn.Close()
					snaps = append(snaps[:idx], snaps[idx+1:]...)
				}
			case 5: // CompactStep / DefragStep / SweepLeaked
				if _, err := h.CompactStep(context.Background(), 32); err != nil {
					t.Fatal(err)
				}
				if _, err := h.DefragStep(context.Background(), 32); err != nil {
					t.Fatal(err)
				}
				if _, err := h.SweepLeaked(context.Background()); err != nil {
					t.Fatal(err)
				}
				// Maintenance commits may have advanced curSeq; sync model history to latest durable Seq.
				var latest uint64
				if len(snaps) < maxR {
					if err := h.View(func(tx *Tx) error {
						latest = tx.Seq()
						verifyMap(tx, curState)
						return nil
					}); err != nil {
						t.Fatal(err)
					}
				} else {
					var werr error
					latest, werr = h.WaitCommit(context.Background(), 0)
					if werr != nil {
						t.Fatal(werr)
					}
				}
				for s := curSeq + 1; s <= latest; s++ {
					history[s] = maps.Clone(curState)
				}
				curSeq = latest
			case 6: // Immediate WaitCommit check
				got, err := h.WaitCommit(context.Background(), curSeq-1)
				if err != nil || got != curSeq {
					t.Fatalf("WaitCommit(%d) = (%d, %v), want (%d, nil)", curSeq-1, got, err, curSeq)
				}
			}
		}

		for _, ls := range snaps {
			if err := ls.sn.View(func(tx *Tx) error {
				verifyMap(tx, history[ls.seq])
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			_ = ls.sn.Close()
		}
		snaps = nil

		swept, err := h0.SweepLeaked(context.Background())
		if err != nil || swept != 0 {
			t.Fatalf("final SweepLeaked = (%d, %v), want (0, nil)", swept, err)
		}
		rep, err := h1.Scrub(context.Background())
		if err != nil || len(rep.Faults) != 0 {
			t.Fatalf("final Scrub = (%+v, %v), want clean", rep, err)
		}
	})
}

func TestCrossProcessViewZeroAlloc(t *testing.T) {
	if freshHandles {
		t.Skip("handle pooling disabled under -race")
	}
	if runtime.GOOS != "linux" {
		t.Skip("F_OFD_SETLK zero-alloc View assertion requires linux")
	}
	for _, encrypted := range []bool{false, true} {
		name := "plain"
		var key []byte
		if encrypted {
			name = "encrypted"
			key = bytes.Repeat([]byte{0x5A}, 32)
		}
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "zero-alloc.pando")
			db, err := Create(path, Options{
				EncryptionKey: key,
				CrossProcess:  &CrossProcessOptions{MaxReaders: 16},
			}, func(tx *Tx) error {
				tr, err := tx.CreateTree("kv", TreeConfig{})
				if err != nil {
					return err
				}
				return tr.Put([]byte("k"), []byte("v"))
			})
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()

			lookupKey := []byte("k")
			probe := func() {
				if err := db.View(func(tx *Tx) error {
					tr, err := tx.Tree("kv")
					if err != nil {
						return err
					}
					v, ok, err := tr.Get(lookupKey)
					if err != nil || !ok || string(v) != "v" {
						return fmt.Errorf("Get = (%q, %v, %v)", v, ok, err)
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
			}
			probe()
			if got := testing.AllocsPerRun(50, probe); got != 0 {
				t.Fatalf("CrossProcess %s View allocs = %v, want 0", name, got)
			}
		})
	}
}

// TestCrossProcessIntraHandleAndPeerConcurrentRaceMatrix exercises concurrent
// intra-handle and cross-handle operations on CrossProcess handles — overlapping
// Update, UpdateScoped, CompactStep, DefragStep, and SweepLeaked with View,
// Snapshot, WaitCommit, Scrub, and Stats on the same *DB handle as well as a
// peer *DB handle, plus non-preadVFS slot reads during concurrent file growth.
func TestCrossProcessIntraHandleAndPeerConcurrentRaceMatrix(t *testing.T) {
	for _, encrypted := range []bool{false, true} {
		name := "plain"
		var key []byte
		if encrypted {
			name = "encrypted"
			key = bytes.Repeat([]byte{0x3C}, 32)
		}
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "intra-race.pando")
			cpOpt := Options{
				EncryptionKey: key,
				CrossProcess: &CrossProcessOptions{
					MaxReaders:    16,
					RetryInterval: time.Millisecond,
				},
			}
			hA, err := Create(path, cpOpt, func(tx *Tx) error {
				for _, tn := range []string{"a", "b", "s1", "s2"} {
					tr, err := tx.CreateTree(tn, TreeConfig{})
					if err != nil {
						return err
					}
					if tn == "a" || tn == "b" {
						if err := tr.Put([]byte("gen"), []byte("0000")); err != nil {
							return err
						}
					}
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			defer hA.Close()

			hB, err := Open(path, cpOpt)
			if err != nil {
				t.Fatal(err)
			}
			defer hB.Close()

			const rounds = 24
			var gen atomic.Int64
			errCh := make(chan error, 16)
			recordErr := func(e error) {
				if e != nil {
					select {
					case errCh <- e:
					default:
					}
				}
			}

			checkAtomicPair := func(tx *Tx) error {
				ta, err := tx.Tree("a")
				if err != nil {
					return err
				}
				tb, err := tx.Tree("b")
				if err != nil {
					return err
				}
				va, okA, err := ta.Get([]byte("gen"))
				if err != nil || !okA {
					return fmt.Errorf("tree a Get(gen) = (%v, %v)", okA, err)
				}
				vb, okB, err := tb.Get([]byte("gen"))
				if err != nil || !okB {
					return fmt.Errorf("tree b Get(gen) = (%v, %v)", okB, err)
				}
				if !bytes.Equal(va, vb) {
					return fmt.Errorf("atomic pair mismatch: a=%q b=%q", va, vb)
				}
				return nil
			}

			start := make(chan struct{})
			var wg sync.WaitGroup

			// Intra-handle writers on hA: Update + UpdateScoped + maintenance steps.
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				for i := 0; i < rounds; i++ {
					g := gen.Add(1)
					val := fmt.Appendf(nil, "%04d", g)
					recordErr(hA.Update(context.Background(), func(tx *Tx) error {
						ta, err := tx.Tree("a")
						if err != nil {
							return err
						}
						tb, err := tx.Tree("b")
						if err != nil {
							return err
						}
						if err := ta.Put([]byte("gen"), val); err != nil {
							return err
						}
						if err := tb.Put([]byte("gen"), val); err != nil {
							return err
						}
						return ta.Put(fmt.Appendf(nil, "k/%04d", i), bytes.Repeat([]byte{'x'}, 512))
					}))
					recordErr(hA.UpdateScoped(context.Background(), []string{"s1"}, func(tx *Tx) error {
						tr, err := tx.Tree("s1")
						if err != nil {
							return err
						}
						return tr.Put(fmt.Appendf(nil, "s1/%04d", i), bytes.Repeat([]byte{'p'}, 256))
					}))
				}
			}()

			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				for i := 0; i < rounds/2; i++ {
					recordErr(hA.UpdateScoped(context.Background(), []string{"s2"}, func(tx *Tx) error {
						tr, err := tx.Tree("s2")
						if err != nil {
							return err
						}
						return tr.Put(fmt.Appendf(nil, "s2/%04d", i), bytes.Repeat([]byte{'q'}, 256))
					}))
					_, err := hA.CompactStep(context.Background(), 4)
					recordErr(err)
					_, err = hA.DefragStep(context.Background(), 4)
					recordErr(err)
					_, err = hA.SweepLeaked(context.Background())
					recordErr(err)
				}
			}()

			// Intra-handle readers/snapshots/waiters/scrub on the SAME hA handle!
			for r := 0; r < 2; r++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					<-start
					for i := 0; i < rounds; i++ {
						recordErr(hA.View(checkAtomicPair))
						sn, serr := hA.Snapshot()
						if serr != nil {
							recordErr(serr)
							continue
						}
						verr := sn.View(checkAtomicPair)
						_ = sn.Close()
						recordErr(verr)
					}
				}()
			}

			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				for i := 0; i < rounds/3; i++ {
					ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
					_, werr := hA.WaitCommit(ctx, 1)
					cancel()
					if werr != nil && !errors.Is(werr, context.DeadlineExceeded) {
						recordErr(werr)
					}
					rep, serr := hA.Scrub(context.Background())
					if serr != nil {
						recordErr(serr)
					} else if len(rep.Faults) != 0 {
						recordErr(fmt.Errorf("hA Scrub faults: %+v", rep.Faults))
					}
					_ = hA.Stats()
				}
			}()

			// Simultaneous peer writer/reader on hB.
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				for i := 0; i < rounds/2; i++ {
					g := gen.Add(1)
					val := fmt.Appendf(nil, "%04d", g)
					recordErr(hB.Update(context.Background(), func(tx *Tx) error {
						ta, err := tx.Tree("a")
						if err != nil {
							return err
						}
						tb, err := tx.Tree("b")
						if err != nil {
							return err
						}
						if err := ta.Put([]byte("gen"), val); err != nil {
							return err
						}
						return tb.Put([]byte("gen"), val)
					}))
					recordErr(hB.View(checkAtomicPair))
				}
			}()

			close(start)
			wg.Wait()
			select {
			case err := <-errCh:
				t.Fatal(err)
			default:
			}
		})
	}

	t.Run("non-pread-vfs-waitcommit-growth", func(t *testing.T) {
		faultPath := filepath.Join(t.TempDir(), "non-pread-grow.pando")
		osv, err := pager.CreateOSVFS(faultPath)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = osv.Close() })
		fv := &faultVFS{VFS: osv}
		dbFault, err := createWithVFS(faultPath, Options{}, fv, func(tx *Tx) error {
			_, err := tx.CreateTree("t", TreeConfig{})
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
		defer dbFault.Close()
		if err := dbFault.p.AttachCoordinator(faultPath, pager.CoordinatorOptions{
			MaxReaders:    8,
			RetryInterval: time.Millisecond,
		}); err != nil {
			t.Fatal(err)
		}
		dbFault.coord = dbFault.p.Coordinator()

		const commits = 20
		start := make(chan struct{})
		errCh := make(chan error, 8)
		var wg sync.WaitGroup

		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			payload := bytes.Repeat([]byte{'G'}, 3072)
			for i := 0; i < commits; i++ {
				if err := dbFault.Update(context.Background(), func(tx *Tx) error {
					tr, err := tx.Tree("t")
					if err != nil {
						return err
					}
					return tr.Put(fmt.Appendf(nil, "grow/%04d", i), payload)
				}); err != nil {
					errCh <- err
					return
				}
				if i%4 == 3 {
					if err := dbFault.Update(context.Background(), func(tx *Tx) error {
						tr, err := tx.Tree("t")
						if err != nil {
							return err
						}
						_, err = tr.Delete(fmt.Appendf(nil, "grow/%04d", i-2))
						return err
					}); err != nil {
						errCh <- err
						return
					}
					if _, err := dbFault.CompactStep(context.Background(), 8); err != nil {
						errCh <- err
						return
					}
				}
			}
		}()

		for r := 0; r < 2; r++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				var last uint64
				for last < uint64(commits+1) {
					ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
					seq, werr := dbFault.WaitCommit(ctx, last)
					cancel()
					if werr != nil {
						errCh <- werr
						return
					}
					if seq <= last {
						errCh <- fmt.Errorf("WaitCommit regressed: %d -> %d", last, seq)
						return
					}
					last = seq
					if _, rerr := dbFault.p.ReadDurableSeq(); rerr != nil {
						errCh <- rerr
						return
					}
					if verr := dbFault.View(func(tx *Tx) error {
						tr, err := tx.Tree("t")
						if err != nil {
							return err
						}
						_, _, err = tr.Get([]byte("grow/0000"))
						return err
					}); verr != nil {
						errCh <- verr
						return
					}
				}
			}()
		}

		close(start)
		wg.Wait()
		select {
		case err := <-errCh:
			t.Fatal(err)
		default:
		}
	})
}

// TestCrossProcessWaitCommitWakesDuringActiveViewOnClose verifies that a parked
// CrossProcess DB.WaitCommit wakes immediately with ErrClosed as soon as
// DB.Close begins (inside stripedCloseGate.shut's pre-drain callback), even
// while an active DB.View holds a stripe read lock and awaits that WaitCommit
// goroutine's exit before returning.
func TestCrossProcessWaitCommitWakesDuringActiveViewOnClose(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wait-active-view-close.pando")
	db, err := Create(path, Options{
		CrossProcess: &CrossProcessOptions{
			MaxReaders:    8,
			RetryInterval: 50 * time.Millisecond,
		},
	}, func(tx *Tx) error {
		_, err := tx.CreateTree("kv", TreeConfig{})
		return err
	})
	if err != nil {
		t.Fatal(err)
	}

	viewEntered := make(chan struct{})
	waitRes := make(chan error, 1)
	viewRes := make(chan error, 1)

	go func() {
		viewRes <- db.View(func(tx *Tx) error {
			close(viewEntered)
			select {
			case werr := <-waitRes:
				if !errors.Is(werr, ErrClosed) {
					return fmt.Errorf("WaitCommit returned %v, want ErrClosed", werr)
				}
				return nil
			case <-time.After(500 * time.Millisecond):
				return fmt.Errorf("WaitCommit did not wake during active View after Close began")
			}
		})
	}()

	<-viewEntered
	go func() {
		_, werr := db.WaitCommit(context.Background(), 1)
		waitRes <- werr
	}()

	deadline := time.Now().Add(2 * time.Second)
	for db.coord.Waiters() < 1 {
		if time.Now().After(deadline) {
			_ = db.Close()
			t.Fatal("timed out waiting for WaitCommit to park")
		}
		runtime.Gosched()
	}

	if cerr := db.Close(); cerr != nil {
		t.Fatalf("Close: %v", cerr)
	}
	if verr := <-viewRes; verr != nil {
		t.Fatal(verr)
	}
}

func TestCrossProcessAndOpenStatsWrittenBytes(t *testing.T) {
	encKey := bytes.Repeat([]byte{0x73}, 32)
	for _, tc := range []struct {
		name    string
		key     []byte
		slotLen uint64
	}{
		{name: "plain", key: nil, slotLen: 96},
		{name: "encrypted", key: encKey, slotLen: 152},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "wb-stats.pando")
			baseOpt := Options{EncryptionKey: tc.key}
			db0, err := Create(path, baseOpt, func(tx *Tx) error {
				_, err := tx.CreateTree("t", TreeConfig{})
				return err
			})
			if err != nil {
				t.Fatal(err)
			}
			if err := db0.Close(); err != nil {
				t.Fatal(err)
			}

			// 1. ReadOnly Open: 0 B.
			roOpt := baseOpt
			roOpt.ReadOnly = true
			ro, err := Open(path, roOpt)
			if err != nil {
				t.Fatal(err)
			}
			if got := ro.Stats().WrittenBytes; got != 0 {
				_ = ro.Close()
				t.Fatalf("ReadOnly Stats().WrittenBytes = %d, want 0", got)
			}
			if err := ro.Close(); err != nil {
				t.Fatal(err)
			}

			// 2. Single-process writable Open: counts adopted slot (96 B / 152 B) immediately.
			sp, err := Open(path, baseOpt)
			if err != nil {
				t.Fatal(err)
			}
			if got := sp.Stats().WrittenBytes; got != tc.slotLen {
				_ = sp.Close()
				t.Fatalf("single-process Open Stats().WrittenBytes = %d, want %d", got, tc.slotLen)
			}
			if err := sp.Close(); err != nil {
				t.Fatal(err)
			}

			// 3. CrossProcess Open + alternating peer writers: 0 B at open, adopted slot charged once per adoption.
			cpOpt := baseOpt
			cpOpt.CrossProcess = &CrossProcessOptions{MaxReaders: 8, RetryInterval: 2 * time.Millisecond}
			a, err := Open(path, cpOpt)
			if err != nil {
				t.Fatal(err)
			}
			defer a.Close()
			b, err := Open(path, cpOpt)
			if err != nil {
				t.Fatal(err)
			}
			defer b.Close()

			if a.Stats().WrittenBytes != 0 || b.Stats().WrittenBytes != 0 {
				t.Fatalf("CrossProcess Open Stats().WrittenBytes = (%d, %d), want (0, 0)", a.Stats().WrittenBytes, b.Stats().WrittenBytes)
			}
			if err := a.Checkpoint(context.Background()); err != nil {
				t.Fatal(err)
			}
			if got := a.Stats().WrittenBytes; got != tc.slotLen {
				t.Fatalf("CrossProcess Checkpoint adopted write-back = %d, want %d", got, tc.slotLen)
			}
			// Second Checkpoint with no new commits adds 0 B.
			if err := a.Checkpoint(context.Background()); err != nil {
				t.Fatal(err)
			}
			if got := a.Stats().WrittenBytes; got != tc.slotLen {
				t.Fatalf("repeated CrossProcess Checkpoint WrittenBytes = %d, want %d", got, tc.slotLen)
			}

			if err := a.Update(context.Background(), func(tx *Tx) error {
				tr, err := tx.Tree("t")
				if err != nil {
					return err
				}
				return tr.Put([]byte("k1"), []byte("v1"))
			}); err != nil {
				t.Fatal(err)
			}

			// Peer b has still written 0 B until its own first write/checkpoint adopts a's slot.
			if got := b.Stats().WrittenBytes; got != 0 {
				t.Fatalf("idle peer b WrittenBytes = %d, want 0", got)
			}
			if err := b.Checkpoint(context.Background()); err != nil {
				t.Fatal(err)
			}
			if got := b.Stats().WrittenBytes; got != tc.slotLen {
				t.Fatalf("peer b Checkpoint after adopting a's commit WrittenBytes = %d, want %d", got, tc.slotLen)
			}
		})
	}
}
