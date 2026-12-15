package pager

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"pgregory.net/rapid"

	"github.com/greatliontech/pando/internal/file"
	"github.com/greatliontech/pando/internal/node"
)

func TestCoordinatorLifecycleReconcileAndStaleReplace(t *testing.T) {
	dir := t.TempDir()
	storePath := filepath.Join(dir, "db.pando")
	lockPath := coordLockPath(storePath)

	id1, err := file.NewStoreID()
	if err != nil {
		t.Fatal(err)
	}
	id2, err := file.NewStoreID()
	if err != nil {
		t.Fatal(err)
	}

	var diskSeq atomic.Uint64
	diskSeq.Store(5)
	readSeq := func() (uint64, error) { return diskSeq.Load(), nil }

	// Invalid option guards.
	if _, err := OpenCoordinator(storePath, [file.StoreIDSize]byte{}, CoordinatorOptions{}, readSeq); err == nil {
		t.Fatal("expected error for zero StoreID")
	}
	if _, err := OpenCoordinator(storePath, id1, CoordinatorOptions{MaxReaders: -1}, readSeq); err == nil {
		t.Fatal("expected error for negative MaxReaders")
	}
	if _, err := OpenCoordinator(storePath, id1, CoordinatorOptions{MaxReaders: MaxAllowedReaders + 1}, readSeq); err == nil {
		t.Fatal("expected error for excessive MaxReaders")
	}
	if _, err := OpenCoordinator(storePath, id1, CoordinatorOptions{RetryInterval: -time.Millisecond}, readSeq); err == nil {
		t.Fatal("expected error for negative RetryInterval")
	}

	// 1. Fresh creation initializes header with StoreID and CommittedSeq = 5.
	c1, err := OpenCoordinator(storePath, id1, CoordinatorOptions{MaxReaders: 8, RetryInterval: 5 * time.Millisecond}, readSeq)
	if err != nil {
		t.Fatalf("OpenCoordinator fresh: %v", err)
	}
	t.Cleanup(func() { _ = c1.Close() })
	if got := c1.CommittedSeq(); got != 5 {
		t.Fatalf("initial CommittedSeq = %d, want 5", got)
	}

	// 2. Concurrent peer attach adopts existing sidecar (including its MaxReaders = 8).
	c2, err := OpenCoordinator(storePath, id1, CoordinatorOptions{MaxReaders: 64, RetryInterval: 5 * time.Millisecond}, readSeq)
	if err != nil {
		t.Fatalf("OpenCoordinator peer attach: %v", err)
	}
	t.Cleanup(func() { _ = c2.Close() })
	if c2.maxReaders != 8 {
		t.Fatalf("peer maxReaders = %d, want adopted 8", c2.maxReaders)
	}
	_ = c2.Close()
	_ = c1.Close()

	// 3. Single-process commits advance diskSeq (5 -> 12) while <path>.lock has CommittedSeq = 5:
	// reopening reconciles CommittedSeq upward to 12 in place without replacing the sidecar inode.
	statWithID := func(p string) os.FileInfo {
		t.Helper()
		// Opening the file and calling f.Stat() populates Windows' file index
		// eagerly via GetFileInformationByHandle, whereas os.Stat defers
		// loadFileId until os.SameFile (which would re-open p after rename).
		f, err := os.Open(p)
		if err != nil {
			t.Fatal(err)
		}
		fi, err := f.Stat()
		_ = f.Close()
		if err != nil {
			t.Fatal(err)
		}
		_ = os.SameFile(fi, fi)
		return fi
	}
	stLagBefore := statWithID(lockPath)
	diskSeq.Store(12)
	c3, err := OpenCoordinator(storePath, id1, CoordinatorOptions{MaxReaders: 32, RetryInterval: 5 * time.Millisecond}, readSeq)
	if err != nil {
		t.Fatalf("OpenCoordinator lagging reconcile: %v", err)
	}
	t.Cleanup(func() { _ = c3.Close() })
	if got := c3.CommittedSeq(); got != 12 || c3.maxReaders != 8 {
		t.Fatalf("reconciled CommittedSeq=%d maxReaders=%d, want 12/8 (in-place)", got, c3.maxReaders)
	}
	stLagAfter := statWithID(lockPath)
	if !os.SameFile(stLagBefore, stLagAfter) {
		t.Fatal("lagging CommittedSeq reconciliation unexpectedly replaced sidecar inode")
	}
	_ = c3.Close()

	// 4. Offline backup restore lowers diskSeq (12 -> 7) while no writer is active:
	// CommittedSeq (12) > diskSeq (7) triggers stale sidecar replacement!
	stBefore := statWithID(lockPath)
	diskSeq.Store(7)
	c4, err := OpenCoordinator(storePath, id1, CoordinatorOptions{MaxReaders: 16, RetryInterval: 5 * time.Millisecond}, readSeq)
	if err != nil {
		t.Fatalf("OpenCoordinator rollback replace: %v", err)
	}
	t.Cleanup(func() { _ = c4.Close() })
	if got := c4.CommittedSeq(); got != 7 || c4.maxReaders != 16 {
		t.Fatalf("replaced CommittedSeq=%d maxReaders=%d, want 7/16", got, c4.maxReaders)
	}
	stAfter := statWithID(lockPath)
	if os.SameFile(stBefore, stAfter) {
		t.Fatal("stale sidecar with CommittedSeq > durableSeq was not replaced")
	}
	_ = c4.Close()

	// 5. Store recreated with new StoreID (id2) at the SAME durable Seq (7 == CommittedSeq)
	// must still replace sidecar via StoreID mismatch alone!
	c5, err := OpenCoordinator(storePath, id2, CoordinatorOptions{MaxReaders: 8, RetryInterval: 5 * time.Millisecond}, readSeq)
	if err != nil {
		t.Fatalf("OpenCoordinator StoreID mismatch replace: %v", err)
	}
	t.Cleanup(func() { _ = c5.Close() })
	if got := c5.CommittedSeq(); got != 7 || c5.header().StoreID != id2 {
		t.Fatalf("StoreID replace got seq=%d id=%x, want 7/%x", got, c5.header().StoreID, id2)
	}
	_ = c5.Close()
}

func TestCoordinatorConcurrentOpenRace(t *testing.T) {
	dir := t.TempDir()
	storePath := filepath.Join(dir, "race.pando")
	id, err := file.NewStoreID()
	if err != nil {
		t.Fatal(err)
	}
	// Seed a corrupt stale sidecar first so all racers contend on replacing + attaching.
	if err := os.WriteFile(coordLockPath(storePath), []byte("corrupt-sidecar"), 0o644); err != nil {
		t.Fatal(err)
	}

	const n = 12
	coords := make([]*Coordinator, n)
	errs := make([]error, n)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			coords[i], errs[i] = OpenCoordinator(
				storePath,
				id,
				CoordinatorOptions{MaxReaders: 32, RetryInterval: 2 * time.Millisecond},
				func() (uint64, error) { return 9, nil },
			)
		}(i)
	}
	close(start)
	wg.Wait()
	t.Cleanup(func() {
		for _, c := range coords {
			if c != nil {
				_ = c.Close()
			}
		}
	})

	for i := 0; i < n; i++ {
		if errs[i] != nil {
			t.Fatalf("opener %d failed: %v", i, errs[i])
		}
	}
	// Verify all openers converged onto the exact same live mapping by publishing on 0 and observing on all.
	coords[0].PublishCommit(15)
	for i := 0; i < n; i++ {
		if got := coords[i].CommittedSeq(); got != 15 {
			t.Fatalf("opener %d CommittedSeq = %d, want 15 (divergent sidecar inodes!)", i, got)
		}
		if err := coords[i].Close(); err != nil {
			t.Fatalf("close %d: %v", i, err)
		}
	}
}

func TestCoordinatorReaderSlotsWriterContentionShrinkAndWaitCommit(t *testing.T) {
	dir := t.TempDir()
	storePath := filepath.Join(dir, "coord.pando")
	id, err := file.NewStoreID()
	if err != nil {
		t.Fatal(err)
	}
	readSeq := func() (uint64, error) { return 1, nil }

	cA, err := OpenCoordinator(storePath, id, CoordinatorOptions{MaxReaders: 4, RetryInterval: 5 * time.Millisecond}, readSeq)
	if err != nil {
		t.Fatal(err)
	}
	defer cA.Close()

	cB, err := OpenCoordinator(storePath, id, CoordinatorOptions{MaxReaders: 4, RetryInterval: 5 * time.Millisecond}, readSeq)
	if err != nil {
		t.Fatal(err)
	}
	defer cB.Close()

	// 0. Sequential reader acquire/release reuses slot 0 and bounds HighSlot at 1.
	for i := 0; i < 8; i++ {
		sl, err := cA.AcquireReaderSlot()
		if err != nil {
			t.Fatal(err)
		}
		if sl != 0 {
			t.Fatalf("sequential AcquireReaderSlot iter %d = %d, want 0", i, sl)
		}
		cA.PublishReaderSlot(sl, 10, 42)
		cA.ReleaseReaderSlot(sl)
	}
	if hs := atomic.LoadUint32(&cA.header().HighSlot); hs != 1 {
		t.Fatalf("HighSlot after sequential single-reader reuse = %d, want 1", hs)
	}

	// 1. Reader-slot capacity (4 total across cA and cB) + ActiveReaders + live-lock non-reap.
	s0, err := cA.AcquireReaderSlot()
	if err != nil {
		t.Fatal(err)
	}
	cA.PublishReaderSlot(s0, 10, 42)
	s1, err := cA.AcquireReaderSlot()
	if err != nil {
		t.Fatal(err)
	}
	cA.PublishReaderSlot(s1, 11, 55)
	s2, err := cB.AcquireReaderSlot()
	if err != nil {
		t.Fatal(err)
	}
	cB.PublishReaderSlot(s2, 12, 77)
	s3, err := cB.AcquireReaderSlot()
	if err != nil {
		t.Fatal(err)
	}
	cB.PublishReaderSlot(s3, 13, 88)

	if _, err := cA.AcquireReaderSlot(); !errors.Is(err, ErrReadersFull) {
		t.Fatalf("5th reader slot = %v, want ErrReadersFull", err)
	}
	if _, err := cB.AcquireReaderSlot(); !errors.Is(err, ErrReadersFull) {
		t.Fatalf("5th reader slot on peer = %v, want ErrReadersFull", err)
	}

	// Neither cA nor cB may reap live reader slots held by itself or its peer!
	if n := cA.ReapStaleReaders(); n != 0 {
		t.Fatalf("cA reaped %d live slots", n)
	}
	if n := cB.ReapStaleReaders(); n != 0 {
		t.Fatalf("cB reaped %d live slots", n)
	}

	pins := cA.ActiveReaders(nil, 20)
	if len(pins) != 4 {
		t.Fatalf("ActiveReaders = %+v, want 4 active pins", pins)
	}

	cA.ReleaseReaderSlot(s0)
	cA.ReleaseReaderSlot(s1)
	cB.ReleaseReaderSlot(s2)
	cB.ReleaseReaderSlot(s3)

	if pins := cA.ActiveReaders(nil, 20); len(pins) != 0 {
		t.Fatalf("ActiveReaders after release = %+v, want empty", pins)
	}

	// 2. Simulate crashed reader leaving non-zero Seq and odd Gen without OS lock:
	// ActiveReaders and ReapStaleReaders heal both without spinning forever.
	atomic.StoreUint64(&cA.slot(1).Seq, 9)
	atomic.StoreUint64(&cA.slot(1).Root, 33)
	atomic.StoreUint64(&cA.slot(2).Gen, 7) // crashed mid-update (odd Gen!)
	atomic.StoreUint64(&cA.slot(2).Seq, 8)
	if pins := cB.ActiveReaders(nil, 20); len(pins) != 0 {
		t.Fatalf("ActiveReaders failed to heal unlocked crashed slots: %+v", pins)
	}
	if atomic.LoadUint64(&cA.slot(2).Gen)&1 != 0 || atomic.LoadUint64(&cA.slot(1).Seq) != 0 {
		t.Fatal("unlocked crashed slots remained dirty after ActiveReaders")
	}

	// 3. Simulate crashed writer leaving odd ShrinkSeq: readStabilizedSizeWithSeq heals it.
	atomic.StoreUint32(&cA.header().ShrinkSeq, 3)
	sz, _, err := cB.readStabilizedSizeWithSeq(func() (int64, error) { return 16384, nil })
	if err != nil || sz != 16384 {
		t.Fatalf("readStabilizedSizeWithSeq over crashed odd ShrinkSeq = (%d, %v), want (16384, nil)", sz, err)
	}
	if atomic.LoadUint32(&cA.header().ShrinkSeq)&1 != 0 {
		t.Fatal("ShrinkSeq remained odd after crash heal")
	}

	// 4. Writer mutual exclusion + ctx cancellation + handoff.
	if err := cA.AcquireWriterDirect(context.Background(), nil); err != nil {
		t.Fatal(err)
	}
	ctxShort, cancel := context.WithTimeout(context.Background(), 18*time.Millisecond)
	defer cancel()
	if err := cB.AcquireWriterDirect(ctxShort, nil); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("contended AcquireWriterDirect = %v, want DeadlineExceeded", err)
	}

	enteringB := make(chan struct{})
	acquiredB := make(chan error, 1)
	go func() {
		close(enteringB)
		acquiredB <- cB.AcquireWriterDirect(context.Background(), nil)
	}()
	<-enteringB
	runtime.Gosched()
	cA.ReleaseWriter()
	if errB := <-acquiredB; errB != nil {
		t.Fatalf("AcquireWriterDirect after release: %v", errB)
	}
	cB.ReleaseWriter()

	// 5. WaitCommit immediate path, Dekker wakeup across handles, ctx cancel, and closeCh wake.
	cA.PublishCommit(25)
	if seq, err := cB.WaitCommit(context.Background(), nil, 20, nil, nil); err != nil || seq != 25 {
		t.Fatalf("immediate WaitCommit = (%d, %v), want (25, nil)", seq, err)
	}

	waitForWaiters := func(want uint32) {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for atomic.LoadUint32(&cA.header().Waiters) < want {
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for Waiters >= %d (got %d)", want, atomic.LoadUint32(&cA.header().Waiters))
			}
			time.Sleep(time.Millisecond)
		}
	}

	type waitOutcome struct {
		seq uint64
		err error
	}
	waitRes := make(chan waitOutcome, 3)
	for i := 0; i < 3; i++ {
		go func() {
			seq, werr := cB.WaitCommit(context.Background(), nil, 25, nil, nil)
			waitRes <- waitOutcome{seq: seq, err: werr}
		}()
	}
	waitForWaiters(3)
	cA.PublishCommit(26)
	for i := 0; i < 3; i++ {
		got := <-waitRes
		if got.err != nil || got.seq != 26 {
			t.Fatalf("WaitCommit woke with (%d, %v), want (26, nil)", got.seq, got.err)
		}
	}

	ctxCancel, doCancel := context.WithCancel(context.Background())
	defer doCancel()
	cancelDone := make(chan error, 1)
	go func() {
		_, werr := cB.WaitCommit(ctxCancel, nil, 26, nil, nil)
		cancelDone <- werr
	}()
	waitForWaiters(1)
	doCancel()
	if err := <-cancelDone; !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled WaitCommit = %v, want context.Canceled", err)
	}

	closeCh := make(chan struct{})
	closeDone := make(chan error, 1)
	go func() {
		_, werr := cB.WaitCommit(context.Background(), closeCh, 26, nil, nil)
		closeDone <- werr
	}()
	waitForWaiters(1)
	close(closeCh)
	if err := <-closeDone; !errors.Is(err, ErrCoordinatorClosed) {
		t.Fatalf("closeCh WaitCommit = %v, want ErrCoordinatorClosed", err)
	}

	// checkAbort (e.g. local ErrFaulted) wakes immediately on WakeWaiters
	// without waiting for checkDiskSeq cadence, and wins over a concurrently
	// canceled ctx.
	var faultLatched atomic.Bool
	abortCtx, abortCancel := context.WithCancel(context.Background())
	abortDone := make(chan error, 1)
	go func() {
		_, werr := cB.WaitCommit(abortCtx, nil, 26, func() error {
			if faultLatched.Load() {
				return ErrFaulted
			}
			return nil
		}, nil)
		abortDone <- werr
	}()
	waitForWaiters(1)
	faultLatched.Store(true)
	abortCancel()
	cB.WakeWaiters()
	if err := <-abortDone; !errors.Is(err, ErrFaulted) {
		t.Fatalf("checkAbort WaitCommit = %v, want ErrFaulted", err)
	}

	// Already-cancelled ctx still returns (dseq, nil) immediately when durable
	// Meta.Seq > afterSeq (e.g. peer writer crashed before PublishCommit),
	// without dirtying Waiters.
	preCancelled, preCancel := context.WithCancel(context.Background())
	preCancel()
	if got, err := cB.WaitCommit(preCancelled, nil, 26, nil, func() (uint64, error) { return 27, nil }); err != nil || got != 27 {
		t.Fatalf("WaitCommit with cancelled ctx and newer durable seq = (%d, %v), want (27, nil)", got, err)
	}
	if w := atomic.LoadUint32(&cB.header().Waiters); w != 0 {
		t.Fatalf("Waiters after immediate diskSeq return = %d, want 0", w)
	}
	if got := cA.CommittedSeq(); got != 27 {
		t.Fatalf("CommittedSeq after diskSeq publish = %d, want 27", got)
	}
}

func TestPropCoordinatorSlotTableAndCommits(t *testing.T) {
	rootDir := t.TempDir()
	rapid.Check(t, func(t *rapid.T) {
		sub, err := os.MkdirTemp(rootDir, "iter-*")
		if err != nil {
			t.Fatal(err)
		}
		defer os.RemoveAll(sub)

		storePath := filepath.Join(sub, "prop.pando")
		var id [file.StoreIDSize]byte
		id[0] = 0xAB
		id[15] = 0xCD

		maxR := rapid.IntRange(1, 6).Draw(t, "maxReaders")
		curSeq := uint64(1)
		c1, err := OpenCoordinator(storePath, id, CoordinatorOptions{MaxReaders: maxR, RetryInterval: 2 * time.Millisecond}, func() (uint64, error) {
			return curSeq, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		defer c1.Close()

		c2, err := OpenCoordinator(storePath, id, CoordinatorOptions{MaxReaders: maxR, RetryInterval: 2 * time.Millisecond}, func() (uint64, error) {
			return curSeq, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		defer c2.Close()

		type heldSlot struct {
			owner *Coordinator
			idx   int
			seq   uint64
			root  node.UnitID
		}
		var held []heldSlot

		steps := rapid.IntRange(10, 40).Draw(t, "steps")
		for step := 0; step < steps; step++ {
			switch rapid.IntRange(0, 4).Draw(t, "op") {
			case 0: // acquire reader
				owner := c1
				if rapid.Bool().Draw(t, "useC2") {
					owner = c2
				}
				idx, err := owner.AcquireReaderSlot()
				if len(held) == maxR {
					if !errors.Is(err, ErrReadersFull) {
						t.Fatalf("expected ErrReadersFull at cap %d, got (%d, %v)", maxR, idx, err)
					}
					continue
				}
				if err != nil {
					t.Fatalf("AcquireReaderSlot (%d/%d held): %v", len(held), maxR, err)
				}
				root := node.UnitID(rapid.Uint64Range(2, 500).Draw(t, "root"))
				owner.PublishReaderSlot(idx, curSeq, root)
				held = append(held, heldSlot{owner: owner, idx: idx, seq: curSeq, root: root})
			case 1: // release reader
				if len(held) == 0 {
					continue
				}
				pick := rapid.IntRange(0, len(held)-1).Draw(t, "relIdx")
				h := held[pick]
				h.owner.ReleaseReaderSlot(h.idx)
				held = append(held[:pick], held[pick+1:]...)
			case 2: // writer commit
				if err := c1.AcquireWriterDirect(context.Background(), nil); err != nil {
					t.Fatal(err)
				}
				curSeq++
				c1.BeginShrink()
				c1.EndShrink()
				c1.PublishCommit(curSeq)
				c1.ReleaseWriter()
				if got := c2.CommittedSeq(); got != curSeq {
					t.Fatalf("c2 CommittedSeq = %d, want %d", got, curSeq)
				}
			case 3: // verify ActiveReaders multiset of (Seq, Root) matches model
				pins := c1.ActiveReaders(nil, curSeq)
				if len(pins) != len(held) {
					t.Fatalf("ActiveReaders len = %d, model = %d", len(pins), len(held))
				}
				type pair struct {
					seq  uint64
					root node.UnitID
				}
				gotPairs := make([]pair, len(pins))
				for i, p := range pins {
					gotPairs[i] = pair{seq: p.Seq, root: p.Root}
				}
				wantPairs := make([]pair, len(held))
				for i, h := range held {
					wantPairs[i] = pair{seq: h.seq, root: h.root}
				}
				cmpPair := func(a, b pair) int {
					if a.seq != b.seq {
						if a.seq < b.seq {
							return -1
						}
						return 1
					}
					if a.root != b.root {
						if a.root < b.root {
							return -1
						}
						return 1
					}
					return 0
				}
				slices.SortFunc(gotPairs, cmpPair)
				slices.SortFunc(wantPairs, cmpPair)
				if !slices.Equal(gotPairs, wantPairs) {
					t.Fatalf("ActiveReaders = %+v, want %+v", gotPairs, wantPairs)
				}
			case 4: // ReapStaleReaders must reap 0 live slots
				if n := c2.ReapStaleReaders(); n != 0 {
					t.Fatalf("ReapStaleReaders reaped %d live slots", n)
				}
			}
		}

		for _, h := range held {
			h.owner.ReleaseReaderSlot(h.idx)
		}
	})
}

func FuzzCoordinatorUntrustedLockFile(f *testing.F) {
	var storeID [file.StoreIDSize]byte
	storeID[0] = 0x42
	storeID[15] = 0x99

	f.Add([]byte{})
	f.Add([]byte("pnd\x00lock"))

	makeSeed := func(id [file.StoreIDSize]byte, maxR uint32, nonce uint64, shrinkSeq uint32, committedSeq, slotGen, slotSeq uint64) []byte {
		buf := make([]byte, coordHeaderSize+int(maxR)*coordSlotSize)
		var hdr coordHeader
		copy(hdr.Magic[:], coordMagicStr)
		hdr.Version = coordVersion
		hdr.MaxReaders = maxR
		hdr.ReadersDirNonce = nonce
		hdr.StoreID = id
		hdr.ShrinkSeq = shrinkSeq
		hdr.CommittedSeq = committedSeq
		copy(buf[:coordHeaderSize], unsafe.Slice((*byte)(unsafe.Pointer(&hdr)), coordHeaderSize))
		if maxR > 0 {
			var sl coordSlot
			sl.Gen = slotGen
			sl.Seq = slotSeq
			sl.Root = 17
			sl.PID = 999999
			copy(buf[coordHeaderSize:coordHeaderSize+coordSlotSize], unsafe.Slice((*byte)(unsafe.Pointer(&sl)), coordSlotSize))
		}
		return buf
	}

	// Matching StoreID seeds: fast-attach (seq==10), reconcile (seq<10 with odd ShrinkSeq + dirty slot), and stale replace (seq>10).
	f.Add(makeSeed(storeID, 2, 0xCAFEBABE, 0, 10, 0, 0))
	f.Add(makeSeed(storeID, 2, 0x12345678, 7, 5, 3, 4))
	f.Add(makeSeed(storeID, 2, 0x87654321, 0, 999, 2, 8))
	// Zero nonce must be rejected and replaced even when StoreID matches.
	f.Add(makeSeed(storeID, 2, 0, 0, 10, 0, 0))

	var badMax [CoordHeaderSize + CoordSlotSize]byte
	copy(badMax[0:len(coordMagicStr)], coordMagicStr)
	binary.NativeEndian.PutUint32(badMax[CoordVersionOffset:CoordVersionOffset+4], coordVersion)
	binary.NativeEndian.PutUint32(badMax[CoordMaxReadersOffset:CoordMaxReadersOffset+4], ^uint32(0))
	f.Add(badMax[:])

	f.Fuzz(func(t *testing.T, raw []byte) {
		if len(raw) > 256<<10 {
			return
		}
		dir := t.TempDir()
		storePath := filepath.Join(dir, "fuzz.pando")
		lockPath := coordLockPath(storePath)
		if err := os.WriteFile(lockPath, raw, 0o644); err != nil {
			t.Fatal(err)
		}
		c, err := OpenCoordinator(
			storePath,
			storeID,
			CoordinatorOptions{MaxReaders: 4, RetryInterval: 2 * time.Millisecond},
			func() (uint64, error) { return 10, nil },
		)
		if err != nil {
			t.Fatalf("OpenCoordinator failed to recover over untrusted lockfile (%d B): %v", len(raw), err)
		}
		defer c.Close()
		if got := c.CommittedSeq(); got > 10 {
			t.Fatalf("CommittedSeq %d > durableSeq 10", got)
		}
		if pins := c.ActiveReaders(nil, 10); len(pins) != 0 {
			t.Fatalf("ActiveReaders returned unlocked fuzz pins: %+v", pins)
		}
		if sz, _, err := c.readStabilizedSizeWithSeq(func() (int64, error) { return 8192, nil }); err != nil || sz != 8192 {
			t.Fatalf("readStabilizedSizeWithSeq = (%d, %v), want (8192, nil)", sz, err)
		}
		slot, err := c.AcquireReaderSlot()
		if err != nil {
			t.Fatalf("AcquireReaderSlot after recovery: %v", err)
		}
		c.PublishReaderSlot(slot, 10, 2)
		c.ReleaseReaderSlot(slot)
	})
}

func TestCoordinatorConcurrentCloseMisalignedHeaderAndOddShrink(t *testing.T) {
	id1, err := file.NewStoreID()
	if err != nil {
		t.Fatal(err)
	}
	id2, err := file.NewStoreID()
	if err != nil {
		t.Fatal(err)
	}

	// 1. Misaligned raw slice passed to parseCoordHeader must not fault checkptr,
	// and ReadersDirNonce == 0 must be rejected.
	var hdr coordHeader
	copy(hdr.Magic[:], coordMagicStr)
	hdr.Version = coordVersion
	hdr.MaxReaders = 2
	hdr.ReadersDirNonce = 0xDEADBEEF
	hdr.StoreID = id1
	misaligned := make([]byte, coordHeaderSize+1)
	copy(misaligned[1:], unsafe.Slice((*byte)(unsafe.Pointer(&hdr)), coordHeaderSize))
	if parsed, ok := parseCoordHeader(misaligned[1:], coordFileSize(2)); !ok || parsed.StoreID != id1 {
		t.Fatalf("parseCoordHeader misaligned = (%+v, %v), want ok", parsed, ok)
	}
	hdr.ReadersDirNonce = 0
	copy(misaligned[1:], unsafe.Slice((*byte)(unsafe.Pointer(&hdr)), coordHeaderSize))
	if _, ok := parseCoordHeader(misaligned[1:], coordFileSize(2)); ok {
		t.Fatal("parseCoordHeader accepted zero ReadersDirNonce")
	}

	// 2. AcquireWriterDirect and ReleaseWriter both heal an odd ShrinkSeq so calling
	// readStabilizedSizeWithSeq while holding the writer grant never self-deadlocks.
	dir := t.TempDir()
	storePath := filepath.Join(dir, "heal.pando")
	c, err := OpenCoordinator(storePath, id1, CoordinatorOptions{MaxReaders: 4, RetryInterval: 2 * time.Millisecond}, func() (uint64, error) {
		return 3, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	atomic.StoreUint32(&c.header().ShrinkSeq, 9) // crashed previous writer
	if err := c.AcquireWriterDirect(context.Background(), nil); err != nil {
		t.Fatal(err)
	}
	if sz, _, err := c.readStabilizedSizeWithSeq(func() (int64, error) { return 4096, nil }); err != nil || sz != 4096 {
		c.ReleaseWriter()
		t.Fatalf("readStabilizedSizeWithSeq under writer grant = (%d, %v), want (4096, nil)", sz, err)
	}
	c.BeginShrink()
	if atomic.LoadUint32(&c.header().ShrinkSeq)&1 == 0 {
		c.ReleaseWriter()
		t.Fatal("BeginShrink did not mark ShrinkSeq odd")
	}
	c.ReleaseWriter() // release heals odd ShrinkSeq even if caller errored before EndShrink
	if atomic.LoadUint32(&c.header().ShrinkSeq)&1 != 0 {
		t.Fatal("writer release did not heal odd ShrinkSeq")
	}
	_ = c.Close()

	// 3. Stale sidecar replacement while an older Coordinator handle still holds
	// a live reader slot must preserve the older handle's reader-slot protection.
	keepPath := filepath.Join(dir, "keep.pando")
	cOld, err := OpenCoordinator(keepPath, id1, CoordinatorOptions{MaxReaders: 2, RetryInterval: 2 * time.Millisecond}, func() (uint64, error) {
		return 5, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cOld.Close() })
	cOldPeer, err := OpenCoordinator(keepPath, id1, CoordinatorOptions{MaxReaders: 2, RetryInterval: 2 * time.Millisecond}, func() (uint64, error) {
		return 5, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cOldPeer.Close() })
	oldSlot, err := cOld.AcquireReaderSlot()
	if err != nil {
		t.Fatal(err)
	}
	cOld.PublishReaderSlot(oldSlot, 5, 11)

	// Recreated store (id2) replaces <keepPath>.lock and runs cleanupOldPlatformSidecar.
	cNew, err := OpenCoordinator(keepPath, id2, CoordinatorOptions{MaxReaders: 2, RetryInterval: 2 * time.Millisecond}, func() (uint64, error) {
		return 1, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cNew.Close() })
	// cOldPeer (attached to the old sidecar) must still observe cOld's live slot!
	if n := cOldPeer.ReapStaleReaders(); n != 0 {
		t.Fatalf("cOldPeer reaped %d live slots on old sidecar after replacement", n)
	}
	if pins := cOldPeer.ActiveReaders(nil, 5); len(pins) != 1 || pins[0].Seq != 5 {
		t.Fatalf("cOldPeer ActiveReaders = %+v, want [Seq:5]", pins)
	}
	cOld.ReleaseReaderSlot(oldSlot)
	_ = cOldPeer.Close()
	_ = cOld.Close()
	_ = cNew.Close()

	// 4. Multi-goroutine Close() racing all Coordinator operations under -race.
	for iter := 0; iter < 12; iter++ {
		racePath := filepath.Join(dir, "close-race.pando")
		rc, err := OpenCoordinator(racePath, id1, CoordinatorOptions{MaxReaders: 8, RetryInterval: time.Millisecond}, func() (uint64, error) {
			return 1, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		var wg sync.WaitGroup
		start := make(chan struct{})
		for g := 0; g < 6; g++ {
			wg.Add(1)
			go func(g int) {
				defer wg.Done()
				<-start
				switch g % 3 {
				case 0:
					for i := 0; i < 10; i++ {
						idx, err := rc.AcquireReaderSlot()
						if err == nil {
							rc.PublishReaderSlot(idx, 1, 2)
							_ = rc.ActiveReaders(nil, 2)
							rc.ReleaseReaderSlot(idx)
						}
					}
				case 1:
					for i := 0; i < 6; i++ {
						if err := rc.AcquireWriterDirect(context.Background(), nil); err == nil {
							rc.BeginShrink()
							rc.EndShrink()
							rc.PublishCommit(uint64(2 + i))
							rc.ReleaseWriter()
						}
					}
				case 2:
					ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
					_, _ = rc.WaitCommit(ctx, nil, 999999, nil, func() (uint64, error) { return 1, nil })
					cancel()
					_, _, _ = rc.readStabilizedSizeWithSeq(func() (int64, error) { return 4096, nil })
					_ = rc.ReapStaleReaders()
				}
			}(g)
		}
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			runtime.Gosched()
			_ = rc.Close()
		}()
		go func() {
			defer wg.Done()
			<-start
			_ = rc.Close()
		}()
		close(start)
		wg.Wait()
	}
}

type scriptSlotsVFS struct {
	VFS
	reads [][2][file.EncryptedSlotSize]byte
	call  int
}

func (s *scriptSlotsVFS) Pread(b []byte, off int64) (int, error) {
	pairIdx := s.call / 2
	if pairIdx >= len(s.reads) {
		pairIdx = len(s.reads) - 1
	}
	slotIdx := 0
	if off == file.SlotBOffset {
		slotIdx = 1
	}
	s.call++
	return copy(b, s.reads[pairIdx][slotIdx][:]), nil
}

func TestReadSlotsStableRejectsSupersededSingleSlotTear(t *testing.T) {
	id, err := file.NewStoreID()
	if err != nil {
		t.Fatal(err)
	}
	mkSlot := func(seq uint64) [file.EncryptedSlotSize]byte {
		var buf [file.EncryptedSlotSize]byte
		file.EncodeMeta(buf[:file.SlotSize], file.Meta{
			Version:   file.FormatVersion,
			UnitSize:  UnitSize,
			Seq:       seq,
			HighWater: 4,
			Root:      2,
			Flags:     file.FlagChecksums,
			StoreID:   id,
		})
		return buf
	}
	slot10 := mkSlot(10)
	slot12 := mkSlot(12)
	slot13 := mkSlot(13)
	torn13 := slot13
	torn13[88] ^= 0xFF // corrupt outer digest simulating mid-write tear on Slot B

	// Read pair 0 observes superseded Slot A (Seq=10) + torn Slot B (Seq=13 mid-write);
	// confirm read pair 1 observes completed Slot A (Seq=12) + Slot B (Seq=13),
	// so readDiskSlotsWithCipher must never return superseded Seq=10!
	sv := &scriptSlotsVFS{
		reads: [][2][file.EncryptedSlotSize]byte{
			{slot10, torn13},
			{slot12, slot13},
		},
	}
	p := &Pager{
		f:    sv,
		meta: file.Meta{StoreID: id},
	}
	got, slot, err := p.readDiskSlotsWithCipher(nil)
	if err != nil || got.Seq != 13 || slot != 1 {
		t.Fatalf("readDiskSlotsWithCipher over concurrent single-slot tear = (Seq:%d, slot:%d, err:%v), want (13, 1, nil)",
			got.Seq, slot, err)
	}
}

func TestCoordinatorWaitCommitPollFallback(t *testing.T) {
	dir := t.TempDir()
	storePath := filepath.Join(dir, "poll.pando")
	if err := os.WriteFile(storePath, make([]byte, 8192), 0o600); err != nil {
		t.Fatal(err)
	}
	id, err := file.NewStoreID()
	if err != nil {
		t.Fatal(err)
	}
	var diskSeq atomic.Uint64
	diskSeq.Store(3)
	c, err := OpenCoordinator(storePath, id, CoordinatorOptions{MaxReaders: 4}, func() (uint64, error) {
		return diskSeq.Load(), nil
	})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	// 1. CommittedSeq wake in shared polling loop (synchronized once the poll loop completes its first disk check).
	polled1 := make(chan struct{})
	var once1 sync.Once
	signalPolled1 := func() { once1.Do(func() { close(polled1) }) }
	defer signalPolled1()
	go func() {
		<-polled1
		c.PublishCommit(7)
	}()
	ctx1, cancel1 := context.WithTimeout(context.Background(), 2*time.Second)
	got, err := c.waitCommitPoll(ctx1, nil, 3, nil, func() (uint64, error) {
		signalPolled1()
		return 3, nil
	})
	cancel1()
	if err != nil || got != 7 {
		t.Fatalf("waitCommitPoll CommittedSeq wake = (%d, %v), want (7, nil)", got, err)
	}

	// 2. WakeWaiters FutexSeq bumps force checkDiskSeq on every non-cadence tick:
	// requiring 48 post-wake checks under a 1.5s budget completes in ~240ms when
	// FutexSeq != fseq triggers checkDiskSeq, whereas cadence-only ticks%8 == 0
	// would require 384 * 5ms >= 1.9s and fail with DeadlineExceeded.
	polled2 := make(chan struct{})
	var once2 sync.Once
	signalPolled2 := func() { once2.Do(func() { close(polled2) }) }
	defer signalPolled2()
	stopWake := make(chan struct{})
	var stopWakeOnce sync.Once
	finishWake := func() { stopWakeOnce.Do(func() { close(stopWake) }) }
	defer finishWake()
	var wakeChecks atomic.Int32
	go func() {
		<-polled2
		ticker := time.NewTicker(250 * time.Microsecond)
		defer ticker.Stop()
		for {
			c.WakeWaiters()
			select {
			case <-stopWake:
				return
			case <-ticker.C:
			}
		}
	}()
	ctx2, cancel2 := context.WithTimeout(context.Background(), 1500*time.Millisecond)
	_, err = c.waitCommitPoll(ctx2, nil, 7, nil, func() (uint64, error) {
		select {
		case <-polled2:
			if wakeChecks.Add(1) >= 48 {
				return 0, ErrFaulted
			}
		default:
			signalPolled2()
		}
		return 7, nil
	})
	cancel2()
	finishWake()
	if !errors.Is(err, ErrFaulted) {
		t.Fatalf("waitCommitPoll WakeWaiters fault wake = %v, want ErrFaulted (wakeChecks=%d)", err, wakeChecks.Load())
	}

	// 3. closeCh termination returns ErrCoordinatorClosed after entering the polling loop.
	polled3 := make(chan struct{})
	var once3 sync.Once
	signalPolled3 := func() { once3.Do(func() { close(polled3) }) }
	defer signalPolled3()
	closeCh := make(chan struct{})
	go func() {
		<-polled3
		close(closeCh)
	}()
	ctx3, cancel3 := context.WithTimeout(context.Background(), 2*time.Second)
	_, err = c.waitCommitPoll(ctx3, closeCh, 7, nil, func() (uint64, error) {
		signalPolled3()
		return 7, nil
	})
	cancel3()
	if !errors.Is(err, ErrCoordinatorClosed) {
		t.Fatalf("waitCommitPoll closeCh = %v, want ErrCoordinatorClosed", err)
	}
}

// TestCoordinatorMaxAllowedReadersScale exercises OpenCoordinator at the full
// MaxAllowedReaders (1 << 20 = 1,048,576 slots -> 32 MiB + 64 B sparse sidecar
// and 16,384-word bitmap), verifying low-slot reuse, HighSlot watermark bounded
// scans, high-index OS slot lock/reap, and clean Close.
func TestCoordinatorMaxAllowedReadersScale(t *testing.T) {
	dir := t.TempDir()
	storePath := filepath.Join(dir, "maxreaders.pando")
	if err := os.WriteFile(storePath, make([]byte, 8192), 0o600); err != nil {
		t.Fatal(err)
	}
	id, err := file.NewStoreID()
	if err != nil {
		t.Fatal(err)
	}

	c1, err := OpenCoordinator(storePath, id, CoordinatorOptions{MaxReaders: MaxAllowedReaders}, func() (uint64, error) {
		return 1, nil
	})
	if err != nil {
		t.Fatalf("OpenCoordinator(MaxAllowedReaders): %v", err)
	}
	defer c1.Close()

	st, err := os.Stat(storePath + ".lock")
	if err != nil {
		t.Fatal(err)
	}
	wantSize := coordFileSize(MaxAllowedReaders)
	if st.Size() != wantSize {
		t.Fatalf("lock file size = %d, want %d", st.Size(), wantSize)
	}

	c2, err := OpenCoordinator(storePath, id, CoordinatorOptions{MaxReaders: MaxAllowedReaders}, func() (uint64, error) {
		return 1, nil
	})
	if err != nil {
		t.Fatalf("peer OpenCoordinator(MaxAllowedReaders): %v", err)
	}
	defer c2.Close()

	s0, err := c1.AcquireReaderSlot()
	if err != nil || s0 != 0 {
		t.Fatalf("c1 AcquireReaderSlot = (%d, %v), want (0, nil)", s0, err)
	}
	c1.PublishReaderSlot(s0, 4, 9)

	s1, err := c2.AcquireReaderSlot()
	if err != nil || s1 != 1 {
		t.Fatalf("c2 AcquireReaderSlot = (%d, %v), want (1, nil)", s1, err)
	}
	c2.PublishReaderSlot(s1, 5, 12)

	pins := c1.ActiveReaders(nil, 5)
	if len(pins) != 2 {
		t.Fatalf("ActiveReaders len = %d, want 2 (%+v)", len(pins), pins)
	}
	if n := c1.ReapStaleReaders(); n != 0 {
		t.Fatalf("ReapStaleReaders = %d, want 0", n)
	}

	// Release slot 0 and verify immediate low-slot reuse (slot 0 reclaimed without
	// advancing HighSlot toward 1,048,576).
	c1.ReleaseReaderSlot(s0)
	reused, err := c1.AcquireReaderSlot()
	if err != nil || reused != 0 {
		t.Fatalf("reused slot = (%d, %v), want (0, nil)", reused, err)
	}
	c1.ReleaseReaderSlot(reused)
	c2.ReleaseReaderSlot(s1)

	if gotHigh := atomic.LoadUint32(&c1.header().HighSlot); gotHigh != 2 {
		t.Fatalf("HighSlot = %d, want 2", gotHigh)
	}
}

// FuzzCoordinatorLiveSharedMemoryCorruption mutates MAP_SHARED coordHeader
// fields (HighSlot, ShrinkSeq, CommittedSeq, Waiters, FutexSeq) and a peer
// handle's OS-locked coordSlot (odd Gen, extreme Seq/Root/PID) while invoking
// ActiveReaders, ReapStaleReaders, readStabilizedSizeWithSeq, PublishCommit,
// WakeWaiters, and short-timeout WaitCommit.
func FuzzCoordinatorLiveSharedMemoryCorruption(f *testing.F) {
	f.Add(uint32(999999), uint32(1), uint64(^uint64(0)), uint64(1), uint64(0), uint64(1), byte(0x01))
	f.Add(^uint32(0), uint32(0), uint64(0), uint64(3), ^uint64(0), ^uint64(0), byte(0x0f))
	f.Add(uint32(0), uint32(7), uint64(42), uint64(2), uint64(5), uint64(1), byte(0x03))

	baseDir := f.TempDir()
	storePath := filepath.Join(baseDir, "fuzz.pando")
	if err := os.WriteFile(storePath, make([]byte, 8192), 0o600); err != nil {
		f.Fatal(err)
	}
	id, err := file.NewStoreID()
	if err != nil {
		f.Fatal(err)
	}
	const maxR = 16
	cVictim, err := OpenCoordinator(storePath, id, CoordinatorOptions{MaxReaders: maxR, RetryInterval: time.Millisecond}, func() (uint64, error) {
		return 2, nil
	})
	if err != nil {
		f.Fatal(err)
	}
	cPeer, err := OpenCoordinator(storePath, id, CoordinatorOptions{MaxReaders: maxR, RetryInterval: time.Millisecond}, func() (uint64, error) {
		return 2, nil
	})
	if err != nil {
		_ = cVictim.Close()
		f.Fatal(err)
	}
	peerSlot, err := cPeer.AcquireReaderSlot()
	if err != nil {
		_ = cPeer.Close()
		_ = cVictim.Close()
		f.Fatal(err)
	}
	f.Cleanup(func() {
		cPeer.ReleaseReaderSlot(peerSlot)
		_ = cPeer.Close()
		_ = cVictim.Close()
	})

	f.Fuzz(func(t *testing.T, highSlot, shrinkSeq uint32, committedSeq, slotGen, slotSeq, slotRoot uint64, mode byte) {
		hdr := cVictim.header()
		defer func() {
			atomic.StoreUint32(&hdr.ShrinkSeq, 0)
			atomic.StoreUint32(&hdr.HighSlot, uint32(peerSlot+1))
			atomic.StoreUint64(&hdr.CommittedSeq, 2)
			atomic.StoreUint32(&hdr.Waiters, 0)
			cPeer.PublishReaderSlot(peerSlot, 2, 0)
		}()

		atomic.StoreUint32(&hdr.HighSlot, highSlot)
		atomic.StoreUint32(&hdr.ShrinkSeq, shrinkSeq)
		atomic.StoreUint64(&hdr.CommittedSeq, committedSeq)
		if mode&0x01 != 0 {
			atomic.StoreUint32(&hdr.Waiters, ^uint32(0))
		} else {
			atomic.StoreUint32(&hdr.Waiters, 0)
		}
		atomic.StoreUint32(&hdr.FutexSeq, uint32(mode))

		sl := cVictim.slot(peerSlot)
		atomic.StoreUint64(&sl.Gen, slotGen)
		atomic.StoreUint64(&sl.Seq, slotSeq)
		atomic.StoreUint64(&sl.Root, slotRoot)

		// 1. ActiveReaders must never spin unboundedly even when OS-locked sl.Gen is odd;
		// when HighSlot covers peerSlot and slotGen is odd, it must emit an Unsettled pin.
		pins := cVictim.ActiveReaders(nil, 2)
		if int(min(highSlot, uint32(maxR))) > peerSlot && slotGen&1 != 0 {
			if len(pins) != 1 || !pins[0].Unsettled || pins[0].Seq != 1 || pins[0].Root != 0 {
				t.Fatalf("odd Gen on live peer slot yielded %+v, want [{Seq:1 Root:0 Unsettled:true}]", pins)
			}
		}

		// 2. ReapStaleReaders must never reap cPeer's live OS-locked slot.
		if n := cVictim.ReapStaleReaders(); n != 0 {
			t.Fatalf("ReapStaleReaders reaped %d live OS-locked slots", n)
		}

		// 3. readStabilizedSizeWithSeq must heal any odd ShrinkSeq when no writer lock is held.
		sz, _, err := cVictim.readStabilizedSizeWithSeq(func() (int64, error) { return 8192, nil })
		if err != nil || sz != 8192 {
			t.Fatalf("readStabilizedSizeWithSeq = (%d, %v), want (8192, nil)", sz, err)
		}

		// 4. PublishCommit, WakeWaiters, and short-timeout WaitCommit must never panic or hang.
		cVictim.PublishCommit(committedSeq)
		cVictim.WakeWaiters()
		ctx, cancel := context.WithTimeout(context.Background(), 400*time.Microsecond)
		_, _ = cVictim.WaitCommit(ctx, nil, ^uint64(0)-1, nil, func() (uint64, error) { return 2, nil })
		cancel()
	})
}

func TestCoordinatorMultiWordLocalHeldHintWrapAndReapOnAttach(t *testing.T) {
	dir := t.TempDir()
	store64 := filepath.Join(dir, "w64.pando")
	store70 := filepath.Join(dir, "w70.pando")
	storeWrap := filepath.Join(dir, "wrap.pando")
	storeReap := filepath.Join(dir, "reap.pando")
	for _, p := range []string{store64, store70, storeWrap, storeReap} {
		if err := os.WriteFile(p, make([]byte, 8192), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	sid, err := file.NewStoreID()
	if err != nil {
		t.Fatal(err)
	}

	seq1 := func() (uint64, error) { return 1, nil }
	seq5 := func() (uint64, error) { return 5, nil }

	// 1a. Exact 64-slot word boundary: exhausting word 0 hits (w<<6) >= limit -> ErrReadersFull.
	c64, err := OpenCoordinator(store64, sid, CoordinatorOptions{MaxReaders: 64, NoFullFsync: true}, seq1)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c64.Close() })
	for want := 0; want < 64; want++ {
		got, aerr := c64.AcquireReaderSlot()
		if aerr != nil || got != want {
			t.Fatalf("c64 AcquireReaderSlot #%d = (%d, %v), want (%d, nil)", want, got, aerr, want)
		}
	}
	if _, err := c64.AcquireReaderSlot(); !errors.Is(err, ErrReadersFull) {
		t.Fatalf("c64 65th AcquireReaderSlot = %v, want ErrReadersFull", err)
	}
	c64.ReleaseReaderSlot(63)
	c64.ReleaseReaderSlot(0)
	if s0, err := c64.AcquireReaderSlot(); err != nil || s0 != 0 {
		t.Fatalf("c64 re-acquire slot 0 = (%d, %v), want (0, nil)", s0, err)
	}
	if s63, err := c64.AcquireReaderSlot(); err != nil || s63 != 63 {
		t.Fatalf("c64 re-acquire slot 63 = (%d, %v), want (63, nil)", s63, err)
	}

	// 1b. Multi-word localHeld (MaxReaders == 70 -> words 0 and 1), mid-word limit, and Drain() cleanup across w >= 1.
	c70, err := OpenCoordinator(store70, sid, CoordinatorOptions{MaxReaders: 70, NoFullFsync: true}, seq1)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c70.Close() })
	for want := 0; want < 70; want++ {
		got, aerr := c70.AcquireReaderSlot()
		if aerr != nil || got != want {
			t.Fatalf("c70 AcquireReaderSlot #%d = (%d, %v), want (%d, nil)", want, got, aerr, want)
		}
		c70.PublishReaderSlot(got, uint64(10+got), node.UnitID(2+got))
	}
	if _, err := c70.AcquireReaderSlot(); !errors.Is(err, ErrReadersFull) {
		t.Fatalf("c70 71st AcquireReaderSlot = %v, want ErrReadersFull", err)
	}
	c70.ReleaseReaderSlot(65)
	if s65, err := c70.AcquireReaderSlot(); err != nil || s65 != 65 {
		t.Fatalf("c70 re-acquire word-1 slot 65 = (%d, %v), want (65, nil)", s65, err)
	}
	c70.PublishReaderSlot(65, 75, 67)
	// Release all except slots {0, 64, 69}, leaving leaked slots in both word 0 and word 1 for Drain().
	for idx := 0; idx < 70; idx++ {
		if idx == 0 || idx == 64 || idx == 69 {
			continue
		}
		c70.ReleaseReaderSlot(idx)
	}
	if err := c70.Drain(); err != nil {
		t.Fatalf("c70 Drain: %v", err)
	}
	c70Peer, err := OpenCoordinator(store70, sid, CoordinatorOptions{MaxReaders: 70, NoFullFsync: true}, seq1)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c70Peer.Close() })
	if pins := c70Peer.ActiveReaders(nil, 1); len(pins) != 0 {
		t.Fatalf("c70 Drain left active pins across words 0/1: %+v", pins)
	}
	for want := 0; want < 70; want++ {
		got, aerr := c70Peer.AcquireReaderSlot()
		if aerr != nil || got != want {
			t.Fatalf("c70Peer AcquireReaderSlot #%d after Drain = (%d, %v)", want, got, aerr)
		}
	}

	// 2. freeSlotHint pass-1 [0, hint) wrap-around when [hint, MaxReaders) are contended by a peer.
	cWrapA, err := OpenCoordinator(storeWrap, sid, CoordinatorOptions{MaxReaders: 8, NoFullFsync: true}, seq1)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cWrapA.Close() })
	cWrapB, err := OpenCoordinator(storeWrap, sid, CoordinatorOptions{MaxReaders: 8, NoFullFsync: true}, seq1)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cWrapB.Close() })

	// cWrapB holds 0..3; cWrapA acquires 4 (raising cWrapA.freeSlotHint to 5); cWrapB then holds 5..7 and frees 2.
	for want := 0; want < 4; want++ {
		if got, err := cWrapB.AcquireReaderSlot(); err != nil || got != want {
			t.Fatalf("cWrapB setup slot %d = (%d, %v)", want, got, err)
		}
	}
	if got, err := cWrapA.AcquireReaderSlot(); err != nil || got != 4 {
		t.Fatalf("cWrapA expected slot 4, got (%d, %v)", got, err)
	}
	if hint := cWrapA.freeSlotHint.Load(); hint != 5 {
		t.Fatalf("cWrapA freeSlotHint = %d, want 5", hint)
	}
	for want := 5; want < 8; want++ {
		if got, err := cWrapB.AcquireReaderSlot(); err != nil || got != want {
			t.Fatalf("cWrapB tail slot %d = (%d, %v)", want, got, err)
		}
	}
	cWrapB.ReleaseReaderSlot(2) // frees OS lock on slot 2 while cWrapA.freeSlotHint remains 5!

	// cWrapA scans pass 0 [5, 8) (all contended), wraps to pass 1 [0, 5), skips 0..1, and claims slot 2!
	if got, err := cWrapA.AcquireReaderSlot(); err != nil || got != 2 {
		t.Fatalf("cWrapA wrap-around AcquireReaderSlot = (%d, %v), want (2, nil)", got, err)
	}
	if hint := cWrapA.freeSlotHint.Load(); hint != 3 {
		t.Fatalf("cWrapA freeSlotHint after pass-1 wrap = %d, want 3", hint)
	}

	// 3. reapOnAttach: clamping HighSlot > MaxReaders, reaping dead slots above HighSlot == 0,
	// and healing HighSlot upward when a live OS-locked peer slot sits above HighSlot == 0.
	cReapPeer, err := OpenCoordinator(storeReap, sid, CoordinatorOptions{MaxReaders: 16, NoFullFsync: true}, seq5)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cReapPeer.Close() })
	// Hold slots 0..12 temporarily so cReapPeer acquires live OS-locked slot 13, then release 0..12.
	for i := 0; i < 13; i++ {
		if got, err := cReapPeer.AcquireReaderSlot(); err != nil || got != i {
			t.Fatalf("cReapPeer setup %d = (%d, %v)", i, got, err)
		}
	}
	liveSlot, err := cReapPeer.AcquireReaderSlot()
	if err != nil || liveSlot != 13 {
		t.Fatalf("cReapPeer live slot = (%d, %v), want 13", liveSlot, err)
	}
	cReapPeer.PublishReaderSlot(13, 4, 22)
	for i := 0; i < 13; i++ {
		cReapPeer.ReleaseReaderSlot(i)
	}

	// Plant stale dead-reader residue in unlocked slot 10 and corrupt HighSlot > MaxReaders (9999).
	dead10 := cReapPeer.slot(10)
	atomic.StoreUint64(&dead10.Gen, 2)
	atomic.StoreUint64(&dead10.Seq, 3)
	atomic.StoreUint64(&dead10.Root, 19)
	atomic.StoreUint32(&cReapPeer.header().HighSlot, 9999)

	cAttach1, err := OpenCoordinator(storeReap, sid, CoordinatorOptions{MaxReaders: 16, NoFullFsync: true}, seq5)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cAttach1.Close() })
	if hs := atomic.LoadUint32(&cAttach1.header().HighSlot); hs > 16 {
		t.Fatalf("reapOnAttach failed to clamp HighSlot=9999 <= 16: got %d", hs)
	}
	if atomic.LoadUint64(&dead10.Seq) != 0 {
		t.Fatalf("reapOnAttach failed to reap unlocked dead slot 10 (Seq=%d)", atomic.LoadUint64(&dead10.Seq))
	}
	_ = cAttach1.Close()

	// Now plant dead residue in unlocked slot 10 again and corrupt HighSlot down to 0 while slot 13 is OS-locked!
	atomic.StoreUint64(&dead10.Gen, 1) // torn odd Gen on dead unlocked slot
	atomic.StoreUint64(&dead10.Seq, 2)
	atomic.StoreUint32(&cReapPeer.header().HighSlot, 0)

	cAttach2, err := OpenCoordinator(storeReap, sid, CoordinatorOptions{MaxReaders: 16, NoFullFsync: true}, seq5)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cAttach2.Close() })
	if atomic.LoadUint64(&dead10.Seq) != 0 || atomic.LoadUint64(&dead10.Gen)&1 != 0 {
		t.Fatalf("reapOnAttach missed dead slot 10 above HighSlot=0: Seq=%d Gen=%d", atomic.LoadUint64(&dead10.Seq), atomic.LoadUint64(&dead10.Gen))
	}
	if hs := atomic.LoadUint32(&cAttach2.header().HighSlot); hs < 14 {
		t.Fatalf("reapOnAttach failed to heal HighSlot >= 14 for live locked slot 13: got %d", hs)
	}
	pins := cAttach2.ActiveReaders(nil, 5)
	if len(pins) != 1 || pins[0].Seq != 4 || pins[0].Root != 22 || pins[0].Unsettled {
		t.Fatalf("ActiveReaders after HighSlot healing = %+v, want [{Seq:4 Root:22 Unsettled:false}]", pins)
	}
}

func TestPagerPostUnsettledHealingAllocTrackingAndShrink(t *testing.T) {
	dir := t.TempDir()
	storePath := filepath.Join(dir, "unsettled.pando")
	cpOpt := &CoordinatorOptions{MaxReaders: 8, RetryInterval: 2 * time.Millisecond, NoFullFsync: true}

	pA, err := Create(storePath, Options{
		MaxSize:      64 << 20,
		Checksums:    true,
		NoFullFsync:  true,
		CrossProcess: cpOpt,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pA.Close() })

	// Commit 1 (Seq=1): allocate root + a 32-unit tail run so doRelease has >= segReserveUnits to shrink.
	root1, rbuf1 := pA.AllocFrames(1, 1)
	clear(rbuf1)
	rbuf1[0] = byte(node.PageLeafInterleaved)
	tailRun, tbuf := pA.AllocFrames(32, 1)
	for i := 0; i < 32; i++ {
		f := tbuf[i*UnitSize : (i+1)*UnitSize]
		clear(f)
		f[0] = byte(node.PageLeafInterleaved)
	}
	if err := pA.Commit(root1); err != nil {
		t.Fatal(err)
	}
	if err := pA.Install(); err != nil {
		t.Fatal(err)
	}
	if err := pA.AttachCoordinator(storePath, *cpOpt); err != nil {
		t.Fatal(err)
	}

	// Open peer coordinator cB and lock reader slot 0, then leave sl.Gen odd (Unsettled mid-publish).
	initSeq := pA.Meta().Seq
	cB, err := OpenCoordinator(storePath, pA.Meta().StoreID, *cpOpt, func() (uint64, error) { return initSeq, nil })
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cB.Close() })
	slotIdx, err := cB.AcquireReaderSlot()
	if err != nil {
		t.Fatal(err)
	}
	sl0 := cB.slot(slotIdx)
	atomic.StoreUint64(&sl0.Gen, 1) // odd Gen -> ActiveReaders reports Unsettled:true -> reclaimGate pins 0!

	// Commit 2 (Seq=2): retire the 32-unit tailRun while peer slot 0 is Unsettled.
	// Unsettled injects pin 0 (< anchor), so evalAllocTracking flips trackAllocs = true
	// and tailRun's [0, 2) interval remains blocked by pin 0!
	if _, err := pA.SyncFromDiskForWrite(nil); err != nil {
		t.Fatal(err)
	}
	pA.RetireRun(tailRun, 32)
	if err := pA.Commit(root1); err != nil {
		t.Fatal(err)
	}
	if !pA.trackAllocs {
		t.Fatal("expected pA.trackAllocs == true while peer reader slot is Unsettled")
	}
	if pA.TakeLaggingReleased() {
		t.Fatal("TakeLaggingReleased fired while Unsettled pin was still active")
	}

	// Commit 3 (Seq=3): allocate a fresh unit while trackAllocs == true (populating pA.allocSeqs)
	// and verify tailRun [0, 2) is genuinely blocked by the Unsettled pin (midID must come from frontier >= tailRun+32).
	if _, err := pA.SyncFromDiskForWrite(nil); err != nil {
		t.Fatal(err)
	}
	midID, mbuf := pA.AllocFrames(1, 1)
	if midID < tailRun+32 {
		t.Fatalf("Unsettled pin failed to block tailRun [%d, %d): allocated %d", tailRun, tailRun+32, midID)
	}
	clear(mbuf)
	mbuf[0] = byte(node.PageLeafInterleaved)
	if len(pA.allocSeqs) == 0 {
		t.Fatal("expected recordAlloc to populate pA.allocSeqs while trackAllocs == true")
	}
	if err := pA.Commit(root1); err != nil {
		t.Fatal(err)
	}

	// Heal slot 0 IN PLACE to settled even Gen at head Seq (pA.Meta().Seq == 3, not lagging!)
	// while keeping slotIdx actively OS-locked on cB: Commit 4 must transition trackAllocs true -> false,
	// clear pA.allocSeqs, latch TakeLaggingReleased() == true, and unblock tailRun [0, 2) for reuse!
	cB.PublishReaderSlot(slotIdx, pA.Meta().Seq, root1)

	// Commit 4 (Seq=4): retire midID; evalAllocTracking transitions trackAllocs true -> false,
	// clears pA.allocSeqs, and latches TakeLaggingReleased() == true!
	if _, err := pA.SyncFromDiskForWrite(nil); err != nil {
		t.Fatal(err)
	}
	pA.RetireRun(midID, 1)
	if err := pA.Commit(root1); err != nil {
		t.Fatal(err)
	}
	if pA.trackAllocs {
		t.Fatal("expected pA.trackAllocs == false after Unsettled slot settled in place at head Seq")
	}
	if len(pA.allocSeqs) != 0 {
		t.Fatalf("expected pA.allocSeqs cleared on false-going transition, got %d entries", len(pA.allocSeqs))
	}
	if !pA.TakeLaggingReleased() {
		t.Fatal("expected TakeLaggingReleased() == true on Unsettled -> settled transition")
	}
	if pA.TakeLaggingReleased() {
		t.Fatal("expected TakeLaggingReleased() latch cleared after first take")
	}

	// Verify previously blocked tailRun [0, 2) is now reclaimed and reusable!
	reusedTail, rtb := pA.AllocFrames(32, 1)
	if reusedTail != tailRun {
		t.Fatalf("expected post-healing reuse of tailRun=%d, got %d", tailRun, reusedTail)
	}
	for i := 0; i < 32; i++ {
		f := rtb[i*UnitSize : (i+1)*UnitSize]
		clear(f)
		f[0] = byte(node.PageLeafInterleaved)
	}
	if err := pA.Commit(root1); err != nil {
		t.Fatal(err)
	}
	pA.RetireRun(reusedTail, 32)
	cB.ReleaseReaderSlot(slotIdx)
	if _, err := pA.SyncFromDiskForWrite(nil); err != nil {
		t.Fatal(err)
	}
	if err := pA.Commit(root1); err != nil {
		t.Fatal(err)
	}

	// Pull the reclaimed interior [tailRun..midID] units into freePool so subsequent RPL segments
	// allocate at low units, then allocate & retire a fresh 40-unit topRun at highWater so
	// [topRun, highWater) sits cleanly at the file tail for doRelease / applyShrink!
	pA.pullFree(32)
	topRun, topBuf := pA.AllocFrames(40, 1)
	for i := 0; i < 40; i++ {
		f := topBuf[i*UnitSize : (i+1)*UnitSize]
		clear(f)
		f[0] = byte(node.PageLeafInterleaved)
	}
	if err := pA.Commit(root1); err != nil {
		t.Fatal(err)
	}
	preShrinkFileSize := pA.fileSize

	pA.RetireRun(topRun, 40)
	if err := pA.Commit(root1); err != nil {
		t.Fatal(err)
	}
	pA.pullFree(40)

	slotIdx2, err := cB.AcquireReaderSlot()
	if err != nil {
		t.Fatal(err)
	}
	atomic.StoreUint64(&cB.slot(slotIdx2).Gen, 3) // Unsettled during next Commit's applyShrink!
	pA.ArmRelease()
	if err := pA.Commit(root1); err != nil {
		t.Fatal(err)
	}
	if pA.pendingShrink == 0 || pA.fileSize != preShrinkFileSize {
		t.Fatalf("expected applyShrink deferred under Unsettled slot: pendingShrink=%d fileSize=%d pre=%d", pA.pendingShrink, pA.fileSize, preShrinkFileSize)
	}

	// Heal slotIdx2 to settled Seq == pA.Meta().Seq (>= pendingShrinkSeq) and commit once more:
	// applyShrink must now execute Truncate and clear pendingShrink!
	cB.PublishReaderSlot(slotIdx2, pA.Meta().Seq, root1)
	if _, err := pA.SyncFromDiskForWrite(nil); err != nil {
		t.Fatal(err)
	}
	if err := pA.Commit(root1); err != nil {
		t.Fatal(err)
	}
	if pA.pendingShrink != 0 || pA.fileSize >= preShrinkFileSize {
		t.Fatalf("expected deferred shrink completed once Unsettled slot settled: pendingShrink=%d fileSize=%d pre=%d", pA.pendingShrink, pA.fileSize, preShrinkFileSize)
	}
}

// TestCrossProcessPagerCommitWithoutSyncWritesValidAdoptedSlot verifies that
// opening a CrossProcess *Pager directly (via both the normal reader-slot open
// path and the ErrReadersFull writer-lock fallback) populates coord.adoptedRaw
// and coord.adoptedSlot so calling Commit or Checkpoint without a preceding
// SyncFromDiskForWrite writes back the valid adopted slot rather than zeros.
func TestCrossProcessPagerCommitWithoutSyncWritesValidAdoptedSlot(t *testing.T) {
	for _, tc := range []struct {
		name        string
		readersFull bool
		encrypted   bool
	}{
		{name: "reader-slot-plain", readersFull: false, encrypted: false},
		{name: "reader-slot-encrypted", readersFull: false, encrypted: true},
		{name: "readers-full-plain", readersFull: true, encrypted: false},
		{name: "readers-full-encrypted", readersFull: true, encrypted: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "direct.pando")
			var key []byte
			if tc.encrypted {
				key = bytes.Repeat([]byte{0x91}, file.KeySize)
			}
			copt := &CoordinatorOptions{MaxReaders: 1}
			var seed *Pager
			if err := CreateInstalled(path, Options{
				Checksums:     !tc.encrypted,
				EncryptionKey: key,
				CrossProcess:  copt,
			}, func(p *Pager, _ func(func() error)) error {
				seed = p
				id, buf := p.AllocFrames(1, 1)
				buf[0] = node.PageLeafInterleaved
				return p.Commit(id)
			}); err != nil {
				t.Fatalf("CreateInstalled: %v", err)
			}

			heldSlot := -1
			if tc.readersFull {
				var err error
				heldSlot, err = seed.Coordinator().AcquireReaderSlot()
				if err != nil {
					seed.Close()
					t.Fatalf("AcquireReaderSlot on seed: %v", err)
				}
				seed.Coordinator().PublishReaderSlot(heldSlot, 1, node.UnitID(seed.Meta().Root))
			} else {
				if err := seed.Close(); err != nil {
					t.Fatalf("seed Close: %v", err)
				}
				seed = nil
			}
			defer func() {
				if seed != nil {
					if heldSlot >= 0 {
						seed.Coordinator().ReleaseReaderSlot(heldSlot)
					}
					_ = seed.Close()
				}
			}()

			peer, err := Open(path, Options{
				Checksums:     !tc.encrypted,
				EncryptionKey: key,
				CrossProcess:  copt,
			})
			if err != nil {
				t.Fatalf("peer Open: %v", err)
			}
			defer func() { _ = peer.Close() }()

			if heldSlot >= 0 {
				seed.Coordinator().ReleaseReaderSlot(heldSlot)
				heldSlot = -1
			}

			if err := peer.Coordinator().AcquireWriterDirect(context.Background(), nil); err != nil {
				t.Fatalf("AcquireWriterDirect: %v", err)
			}
			// Simulate an unanchored adopted Slot A on stable media before peer's
			// first Commit writes Slot B: ensureAdoptedSynced must write back and
			// barrier coord.adoptedRaw[0] before touching Slot B.
			wf, werr := os.OpenFile(path, os.O_WRONLY, 0)
			if werr != nil {
				peer.Coordinator().ReleaseWriter()
				t.Fatalf("open for pre-commit slot clobber: %v", werr)
			}
			_, werr = wf.WriteAt(make([]byte, 16), 0)
			_ = wf.Close()
			if werr != nil {
				peer.Coordinator().ReleaseWriter()
				t.Fatalf("clobber Slot A header: %v", werr)
			}
			id2, buf2 := peer.AllocFrames(1, 1)
			buf2[0] = node.PageLeafInterleaved
			cerr := peer.Commit(id2)
			peer.Coordinator().PublishCommit(peer.Meta().Seq)
			peer.Coordinator().ReleaseWriter()
			if cerr != nil {
				t.Fatalf("direct Commit without SyncFromDiskForWrite: %v", cerr)
			}

			var rawA, rawB [file.EncryptedSlotSize]byte
			if err := peer.readSlotsFast(&rawA, &rawB); err != nil {
				t.Fatalf("readSlotsFast: %v", err)
			}
			if m, slot, bothValid, err := file.RecoverSlots(rawA[:], rawB[:], peer.cipher); err != nil || !bothValid || slot != 1 || m.Seq != 2 {
				t.Fatalf("RecoverSlots after Commit = (seq=%d, slot=%d, bothValid=%v, err=%v), want (2, 1, true, nil)", m.Seq, slot, bothValid, err)
			}

			var pA, pB [file.EncryptedSlotSize]byte
			if err := peer.readSlotsRaw(&pA, &pB); err != nil {
				t.Fatalf("readSlotsRaw: %v", err)
			}
			if rawA != pA || rawB != pB {
				t.Fatal("readSlotsFast bytes differed from readSlotsRaw (endianness or offset mismatch)")
			}
			if seq, err := peer.ReadDurableSeq(); err != nil || seq != 2 {
				t.Fatalf("ReadDurableSeq = (%d, %v), want (2, nil)", seq, err)
			}
		})
	}
}

type slotFaultVFS struct {
	VFS
	failPwriteAt int
	pwrites      int
	failSyncAt   int
	syncs        int
	fakeSize     int64
}

func (f *slotFaultVFS) Size() (int64, error) {
	if f.fakeSize > 0 {
		return f.fakeSize, nil
	}
	return f.VFS.Size()
}

func (f *slotFaultVFS) Pwrite(b []byte, off int64) error {
	f.pwrites++
	if f.failPwriteAt > 0 && f.pwrites == f.failPwriteAt {
		return errTransient
	}
	return f.VFS.Pwrite(b, off)
}

func (f *slotFaultVFS) Sync() error {
	f.syncs++
	if f.failSyncAt > 0 && f.syncs == f.failSyncAt {
		return errTransient
	}
	return f.VFS.Sync()
}

func TestCrossProcessVerifiedSlotsWriteSyncAndWrittenBytes(t *testing.T) {
	encKey := bytes.Repeat([]byte{0x4D}, file.KeySize)
	for _, tc := range []struct {
		name           string
		key            []byte
		slotLen        uint64
		first1PageWant uint64
	}{
		{name: "plain", key: nil, slotLen: file.SlotSize, first1PageWant: UnitSize + 2*file.SlotSize},
		{name: "encrypted", key: encKey, slotLen: file.EncryptedSlotSize, first1PageWant: UnitSize + 2*file.EncryptedSlotSize},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "cp-wb.pando")
			copt := &CoordinatorOptions{MaxReaders: 8, RetryInterval: time.Millisecond}
			popt := Options{
				MaxSize:       16 << 20,
				Checksums:     len(tc.key) == 0,
				EncryptionKey: tc.key,
				CrossProcess:  copt,
			}

			var creator *Pager
			if err := CreateInstalled(path, popt, func(p *Pager, _ func(func() error)) error {
				creator = p
				id, buf := p.AllocFrames(4, 1)
				for off := 0; off < len(buf); off += UnitSize {
					clear(buf[off : off+UnitSize])
					buf[off] = byte(node.PageLeafInterleaved)
				}
				return p.Commit(id)
			}); err != nil {
				t.Fatalf("CreateInstalled: %v", err)
			}
			if err := creator.Close(); err != nil {
				t.Fatal(err)
			}

			hA, err := Open(path, popt)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = hA.Close() }()
			hB, err := Open(path, popt)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = hB.Close() }()

			// CrossProcess open defers adopted-slot write-back: 0 B at open on both handles.
			if hA.WrittenBytes() != 0 || hB.WrittenBytes() != 0 {
				t.Fatalf("CrossProcess Open WrittenBytes = (%d, %d), want (0, 0)", hA.WrittenBytes(), hB.WrittenBytes())
			}

			commit1Page := func(h *Pager, wantAdopted bool, wantDelta uint64) {
				t.Helper()
				if err := h.Coordinator().AcquireWriterDirect(context.Background(), nil); err != nil {
					t.Fatal(err)
				}
				before := h.WrittenBytes()
				adopted, serr := h.SyncFromDiskForWrite(nil)
				if serr != nil {
					h.Coordinator().ReleaseWriter()
					t.Fatalf("SyncFromDiskForWrite: %v", serr)
				}
				if adopted != wantAdopted {
					h.Coordinator().ReleaseWriter()
					t.Fatalf("SyncFromDiskForWrite adopted=%v, want %v", adopted, wantAdopted)
				}
				if h.WrittenBytes() != before {
					h.Coordinator().ReleaseWriter()
					t.Fatalf("SyncFromDiskForWrite wrote %d bytes before Commit", h.WrittenBytes()-before)
				}
				id, buf := h.AllocFrames(1, 1)
				clear(buf)
				buf[0] = byte(node.PageLeafInterleaved)
				cerr := h.Commit(id)
				if cerr == nil {
					h.Coordinator().PublishCommit(h.Meta().Seq)
				}
				h.Coordinator().ReleaseWriter()
				if cerr != nil {
					t.Fatalf("Commit: %v", cerr)
				}
				if got := h.WrittenBytes() - before; got != wantDelta {
					t.Fatalf("Commit(1 page) WrittenBytes delta = %d, want %d", got, wantDelta)
				}
				vc := h.Coordinator().verifiedSlots.Load()
				if vc == nil || vc.meta.Seq != h.Meta().Seq || vc.slot != h.lastSlot {
					t.Fatalf("verifiedSlots after Commit = %+v, want Seq=%d slot=%d", vc, h.Meta().Seq, h.lastSlot)
				}
			}

			// hA first 1-page commit: adopted slot + 1 page + new slot = 4288 B plain / 4400 B encrypted.
			commit1Page(hA, false, tc.first1PageWant)
			// hA second consecutive 1-page commit (verifiedSlots fast-path hit, no peer adoption): 1 page + new slot.
			commit1Page(hA, false, UnitSize+tc.slotLen)

			// hB adopts hA's commit -> re-arms adoptedSynced=false -> first commit writes 4288 / 4400 B, second writes 4192 / 4248 B.
			commit1Page(hB, true, tc.first1PageWant)
			commit1Page(hB, false, UnitSize+tc.slotLen)

			// hA adopts hB's commit -> re-arms adoptedSynced=false -> writes 4288 / 4400 B once.
			commit1Page(hA, true, tc.first1PageWant)

			// External file truncation below HighWater while [0..8192) meta slots remain untouched
			// (verifiedSlots HIT!) must still fail in SyncFromDiskForWrite via syncWriterFileSize,
			// leaving an adopting peer's adoptedSynced/adoptedSlot/meta untouched!
			checkTruncatedSync := func() {
				t.Helper()
				hBSeqBefore := hB.Meta().Seq
				hBSyncedBefore := hB.adoptedSynced
				hBSlotBefore := hB.Coordinator().adoptedSlot
				if err := hB.Coordinator().AcquireWriterDirect(context.Background(), nil); err != nil {
					t.Fatal(err)
				}
				_, terrB := hB.SyncFromDiskForWrite(nil)
				hB.Coordinator().ReleaseWriter()
				if !errors.Is(terrB, node.ErrStructure) {
					t.Fatalf("hB SyncFromDiskForWrite after external truncation = %v, want node.ErrStructure", terrB)
				}
				if hB.Meta().Seq != hBSeqBefore || hB.adoptedSynced != hBSyncedBefore || hB.Coordinator().adoptedSlot != hBSlotBefore {
					t.Fatalf("failed SyncFromDiskForWrite mutated hB adoption state: seq=%d->%d synced=%v->%v slot=%d->%d",
						hBSeqBefore, hB.Meta().Seq, hBSyncedBefore, hB.adoptedSynced, hBSlotBefore, hB.Coordinator().adoptedSlot)
				}
				if err := hA.Coordinator().AcquireWriterDirect(context.Background(), nil); err != nil {
					t.Fatal(err)
				}
				_, terr := hA.SyncFromDiskForWrite(nil)
				hA.Coordinator().ReleaseWriter()
				if !errors.Is(terr, node.ErrStructure) {
					t.Fatalf("SyncFromDiskForWrite after external truncation with warm verifiedSlots = %v, want node.ErrStructure", terr)
				}
			}

			origFA, origFB := hA.f, hB.f
			hA.f = &slotFaultVFS{VFS: origFA, fakeSize: 2 * UnitSize}
			hB.f = &slotFaultVFS{VFS: origFB, fakeSize: 2 * UnitSize}
			checkTruncatedSync()
			hA.f, hB.f = origFA, origFB

			// Windows kernel (ERROR_USER_MAPPED_FILE) forbids shrinking EndOfFile on a file
			// while MapViewOfFile3 sections are open; exercise live os.Truncate on POSIX.
			if runtime.GOOS != "windows" {
				if err := os.Truncate(path, 2*UnitSize); err != nil {
					t.Fatal(err)
				}
				checkTruncatedSync()
			}

			// External dual-slot bitrot with warm verifiedSlots must miss cache and fail with ErrDigest!
			wf, err := os.OpenFile(path, os.O_RDWR, 0)
			if err != nil {
				t.Fatal(err)
			}
			for _, off := range []int64{88, file.SlotBOffset + 88} {
				var b [1]byte
				if _, err := wf.ReadAt(b[:], off); err != nil {
					_ = wf.Close()
					t.Fatal(err)
				}
				b[0] ^= 0xFF
				if _, err := wf.WriteAt(b[:], off); err != nil {
					_ = wf.Close()
					t.Fatal(err)
				}
			}
			_ = wf.Close()
			if err := hB.Coordinator().AcquireWriterDirect(context.Background(), nil); err != nil {
				t.Fatal(err)
			}
			_, berr := hB.SyncFromDiskForWrite(nil)
			hB.Coordinator().ReleaseWriter()
			if !errors.Is(berr, node.ErrCorrupt) || !errors.Is(berr, node.ErrDigest) {
				t.Fatalf("SyncFromDiskForWrite after dual-slot bitrot with warm verifiedSlots = %v, want ErrCorrupt+ErrDigest", berr)
			}
		})

		// Fault-injected CrossProcess writeBackAdoptedSlot & writeSlot:
		// verifies +0 B vs +slotLen B, ErrFaulted latch, and verifiedSlots invalidation.
		for _, fc := range []struct {
			name      string
			failMode  string
			wantDelta uint64
		}{
			{name: "adopted-pwrite-fail", failMode: "adopted-pwrite", wantDelta: 0},
			{name: "adopted-sync-fail", failMode: "adopted-sync", wantDelta: tc.slotLen},
			{name: "writeslot-pwrite-fail", failMode: "slot-pwrite", wantDelta: tc.slotLen + UnitSize},
			{name: "writeslot-sync-fail", failMode: "slot-sync", wantDelta: 2*tc.slotLen + UnitSize},
		} {
			t.Run(tc.name+"-"+fc.name, func(t *testing.T) {
				fpath := filepath.Join(t.TempDir(), "cp-fault.pando")
				seedOpt := Options{
					MaxSize:       16 << 20,
					Checksums:     len(tc.key) == 0,
					EncryptionKey: tc.key,
				}
				var seedP *Pager
				if err := CreateInstalled(fpath, seedOpt, func(p *Pager, _ func(func() error)) error {
					seedP = p
					id, buf := p.AllocFrames(2, 1)
					clear(buf)
					buf[0] = byte(node.PageLeafInterleaved)
					buf[UnitSize] = byte(node.PageLeafInterleaved)
					return p.Commit(id)
				}); err != nil {
					t.Fatal(err)
				}
				if err := seedP.Close(); err != nil {
					t.Fatal(err)
				}

				osv, err := openOSVFSOpts(fpath, osOpenOptions{shared: true}, osHooks{})
				if err != nil {
					t.Fatal(err)
				}
				fv := &slotFaultVFS{VFS: osv}
				p, err := Open(fpath, Options{
					MaxSize:       16 << 20,
					Checksums:     len(tc.key) == 0,
					EncryptionKey: tc.key,
					CrossProcess:  &CoordinatorOptions{MaxReaders: 4, RetryInterval: time.Millisecond},
					VFS:           osv,
				})
				if err != nil {
					_ = osv.Close()
					t.Fatal(err)
				}
				defer func() { _ = p.Close() }()
				p.f = fv

				if p.Coordinator().verifiedSlots.Load() == nil {
					t.Fatal("expected verifiedSlots populated at CrossProcess Open")
				}
				if err := p.Coordinator().AcquireWriterDirect(context.Background(), nil); err != nil {
					t.Fatal(err)
				}
				defer p.Coordinator().ReleaseWriter()

				switch fc.failMode {
				case "adopted-pwrite":
					fv.failPwriteAt = 1
				case "adopted-sync":
					fv.failSyncAt = 1
				case "slot-pwrite":
					// Pwrite 1 = adopted slot, Pwrite 2 = 1 data page, Pwrite 3 = new meta slot.
					fv.failPwriteAt = 3
				case "slot-sync":
					// Sync 1 = adopted-slot barrier, Sync 2 = data barrier, Sync 3 = new meta-slot barrier.
					fv.failSyncAt = 3
				}
				id, buf := p.AllocFrames(1, 1)
				clear(buf)
				buf[0] = byte(node.PageLeafInterleaved)
				cerr := p.Commit(id)
				if !errors.Is(cerr, ErrFaulted) {
					t.Fatalf("Commit(%s) = %v, want ErrFaulted", fc.failMode, cerr)
				}
				if got := p.WrittenBytes(); got != fc.wantDelta {
					t.Fatalf("WrittenBytes(%s) = %d, want %d", fc.failMode, got, fc.wantDelta)
				}
				if vc := p.Coordinator().verifiedSlots.Load(); vc != nil {
					t.Fatalf("verifiedSlots not invalidated on %s failure: %+v", fc.failMode, vc)
				}
			})
		}
	}
}
