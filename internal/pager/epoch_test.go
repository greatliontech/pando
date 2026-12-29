package pager

import (
	"path/filepath"
	"sync/atomic"
	"testing"
)

// commitOne runs one trivial committing batch and returns its snapshot.
func commitOne(t *testing.T, p *Pager) *Snap {
	t.Helper()
	id, buf := p.AllocRun(1)
	buf[0] = 0x01 // an interleaved-leaf type byte; content is irrelevant here
	if err := p.Commit(id); err != nil {
		t.Fatal(err)
	}
	return p.Snapshot()
}

// TestReclaimFloorAccounting pins the floor's two terms: with no pins
// the floor is the anchor; a pinned old snapshot holds it back exactly
// until release; drain never forgets the newest entry.
func TestReclaimFloorAccounting(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	if got := p.ReclaimFloor(); got != 0 {
		t.Fatalf("fresh floor = %d, want 0 (anchor of the initial meta)", got)
	}
	s1 := commitOne(t, p)
	if s1.Seq() != 1 {
		t.Fatalf("first commit seq = %d, want 1", s1.Seq())
	}
	if got := p.ReclaimFloor(); got != 1 {
		t.Fatalf("floor after commit 1 = %d, want anchor 1", got)
	}
	// Pin seq 1 while it is the newest published state (the only
	// moment the validated-pin protocol can settle a pin), advance
	// twice: the floor must hold at 1.
	st1 := s1.Acquire()
	s2 := commitOne(t, p)
	st2 := s2.Acquire() // pinned at its own publication, held across advances
	s3 := commitOne(t, p)
	if got := p.ReclaimFloor(); got != 1 {
		t.Fatalf("floor with seq-1 pinned = %d, want 1", got)
	}
	// Releasing the older pin exposes the held seq-2 pin.
	s1.Release(st1)
	if got := p.ReclaimFloor(); got != 2 {
		t.Fatalf("floor after seq-1 release = %d, want 2 (seq-2 pinned)", got)
	}
	s2.Release(st2)
	if got := p.ReclaimFloor(); got != 3 {
		t.Fatalf("floor with no pins = %d, want anchor 3", got)
	}
	// The newest snapshot is never drained: a pin landing on it after a
	// floor scan must still be honored by the next scan.
	st3 := s3.Acquire()
	if got := p.ReclaimFloor(); got != 3 {
		t.Fatalf("floor with newest pinned = %d, want 3", got)
	}
	s4 := commitOne(t, p)
	if got := p.ReclaimFloor(); got != 3 {
		t.Fatalf("floor after commit 4 with seq-3 pinned = %d, want 3", got)
	}
	s3.Release(st3)
	_ = s4
	if got := p.ReclaimFloor(); got != 4 {
		t.Fatalf("final floor = %d, want anchor 4", got)
	}
}

// TestReclaimFloorReleaseOrder: releases out of pin order must expose
// the correct minimum at every step, and the epoch list drains through
// interior zero-ref entries.
func TestReclaimFloorReleaseOrder(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	// Pins land while their snapshot is the newest published state —
	// the only moment the validated-pin protocol can take one. Pin
	// seqs 1, 3, 5; release 3 first, then 1, then 5.
	snaps := make([]*Snap, 5)
	stripes := make([]int, 5)
	for i := range snaps {
		snaps[i] = commitOne(t, p)
		if i%2 == 0 {
			stripes[i] = snaps[i].Acquire()
		}
	}
	if got := p.ReclaimFloor(); got != 1 {
		t.Fatalf("floor = %d, want 1", got)
	}
	snaps[2].Release(stripes[2])
	if got := p.ReclaimFloor(); got != 1 {
		t.Fatalf("floor after releasing seq 3 = %d, want 1 (seq 1 still pinned)", got)
	}
	snaps[0].Release(stripes[0])
	if got := p.ReclaimFloor(); got != 5 {
		t.Fatalf("floor after releasing seq 1 = %d, want 5 (seq 5 pinned = anchor)", got)
	}
	snaps[4].Release(stripes[4])
	if got := p.ReclaimFloor(); got != 5 {
		t.Fatalf("floor with no pins = %d, want anchor 5", got)
	}
}

// TestEpochListCompaction pins the drain's interior compaction: the
// epoch list stays O(live pinned states + 1) behind a long-lived pin
// instead of growing one entry per commit, and floor accounting is
// unaffected by the dropped interior entries.
func TestEpochListCompaction(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	s1 := commitOne(t, p)
	st1 := s1.Acquire()
	for i := 0; i < 100; i++ {
		commitOne(t, p)
	}
	if got := p.ReclaimFloor(); got != 1 {
		t.Fatalf("floor behind the pin = %d, want 1", got)
	}
	p.snapsMu.Lock()
	n := len(p.snaps)
	p.snapsMu.Unlock()
	if n != 2 {
		t.Fatalf("epoch list holds %d entries behind one pin, want exactly 2 (pinned + newest)", n)
	}
	s1.Release(st1)
	commitOne(t, p)
	if got := p.ReclaimFloor(); got != 102 {
		t.Fatalf("floor after release = %d, want anchor 102", got)
	}
}

// TestSnapshotPublishAtomicity pins the publication contract: the
// store step runs inside the epoch-list critical section, after the
// snap is listed. Run outside the lock (or before entry), a
// concurrent drain can drop the predecessor mid-publication and a
// validated pin can settle on a snap no floor scan sees.
func TestSnapshotPublishAtomicity(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	// A predecessor on the list: publication with history is the
	// interesting shape, and it keeps a store-moved-before-append
	// mutant failing on the assert below instead of an index panic.
	commitOne(t, p)
	var published atomic.Pointer[Snap]
	s := p.snapshotPublish(&published, func(sn *Snap) {
		if published.Load() != sn {
			t.Error("hook ran before atomic publication")
		}
		// Single goroutine by construction (no committer, no
		// maintenance loop): TryLock failing identifies THIS critical
		// section as the holder only because nothing else can hold it.
		if p.snapsMu.TryLock() {
			p.snapsMu.Unlock()
			t.Error("store ran outside the epoch-list critical section")
		}
		if p.snaps[len(p.snaps)-1] != sn {
			t.Error("store ran before the snap entered the epoch list")
		}
	})
	if got := published.Load(); got != s {
		t.Fatalf("store saw %p, Snapshot returned %p", got, s)
	}
	// Same-Seq republication reuses the tail Snap and still runs atomic store + hook inside snapsMu.
	published.Store(nil)
	hookRan := false
	s2 := p.snapshotPublish(&published, func(sn *Snap) {
		hookRan = true
		if published.Load() != sn {
			t.Error("same-Seq hook ran before atomic publication")
		}
		if p.snapsMu.TryLock() {
			p.snapsMu.Unlock()
			t.Error("same-Seq store ran outside the epoch-list critical section")
		}
	})
	if s2 != s || !hookRan || published.Load() != s {
		t.Fatalf("same-Seq SnapshotPublish = (%p, hook=%v, pub=%p), want (%p, true, %p)", s2, hookRan, published.Load(), s, s)
	}
}

// TestPinStatsStackAndHeapCrossover exercises (*Pager).PinStats and LivePins
// across 0 pins, 1..16 distinct pinned sequences (seenBuf/extBuf stack fast
// path with duplicate-Seq deduplication, multi-stripe pins on one Snap, local
// coordinator slot skipping, unsettled peer slots, and OldestPinnedSeq
// accuracy), and > 16 (24) distinct pinned sequences across local snapshots
// and peer coordinator reader slots (seenBuf and extBuf stack-to-heap crossover).
func TestPinStatsStackAndHeapCrossover(t *testing.T) {
	// 1. Single-process pager (p.coord == nil): 0 pins, 1..16 pins, and 20 distinct pinned states.
	v := newMemVFS()
	p, err := openOrCreate("", Options{MaxSize: 1 << 24, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	if pins, states, oldest := p.PinStats(); pins != 0 || states != 0 || oldest != 0 || p.LivePins() {
		t.Fatalf("initial PinStats = (%d, %d, %d) LivePins=%v, want (0, 0, 0) false",
			pins, states, oldest, p.LivePins())
	}

	const localTotal = 20
	snaps := make([]*Snap, localTotal)
	stripes := make([]int, localTotal)
	for i := range localTotal {
		snaps[i] = commitOne(t, p)
		stripes[i] = snaps[i].Acquire()
	}
	// Take a second pin on snaps[2] (seq 3) and publish one unpinned newest commit (seq 21).
	extraStripe := snaps[2].Acquire()
	_ = commitOne(t, p)

	if pins, states, oldest := p.PinStats(); pins != localTotal+1 || states != localTotal || oldest != 1 || !p.LivePins() {
		t.Fatalf("20-state local PinStats = (%d, %d, %d) LivePins=%v, want (%d, %d, 1) true",
			pins, states, oldest, p.LivePins(), localTotal+1, localTotal)
	}
	snaps[2].Release(extraStripe)
	// Release seq 1 and seq 2 so oldest advances to 3 while 18 states remain pinned.
	snaps[0].Release(stripes[0])
	snaps[1].Release(stripes[1])
	if pins, states, oldest := p.PinStats(); pins != localTotal-2 || states != localTotal-2 || oldest != 3 {
		t.Fatalf("after releasing seqs 1..2: PinStats = (%d, %d, %d), want (%d, %d, 3)",
			pins, states, oldest, localTotal-2, localTotal-2)
	}
	for i := 2; i < localTotal; i++ {
		snaps[i].Release(stripes[i])
	}
	if pins, states, oldest := p.PinStats(); pins != 0 || states != 0 || oldest != 0 || p.LivePins() {
		t.Fatalf("after releasing all local pins: PinStats = (%d, %d, %d) LivePins=%v, want (0, 0, 0) false",
			pins, states, oldest, p.LivePins())
	}

	// 2. Cross-process pager (p.coord != nil) with a peer Coordinator attached to <path>.lock:
	// exercises ReapStaleReaders, ep.Local skipping, peer-only oldest initialization,
	// duplicate Seq deduplication across local Snaps + peer slots, seenBuf [16]uint64
	// stack fast path (<= 16) and heap crossover (> 16), extBuf [16]ReaderPin heap
	// crossover (> 16 peer slots), and ep.Unsettled == true handling.
	storePath := filepath.Join(t.TempDir(), "pinstats.pando")
	cpOpt := Options{
		MaxSize:      1 << 24,
		CrossProcess: &CoordinatorOptions{MaxReaders: 64},
	}
	cp, err := Create(storePath, cpOpt)
	if err != nil {
		t.Fatal(err)
	}
	defer cp.Close()
	if err := cp.Commit(0); err != nil {
		t.Fatal(err)
	}
	if err := cp.AttachCoordinator(storePath, *cpOpt.CrossProcess); err != nil {
		t.Fatal(err)
	}

	peer, err := OpenCoordinator(storePath, cp.Coordinator().header().StoreID, *cpOpt.CrossProcess, cp.ReadDurableSeq)
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()

	if pins, states, oldest := cp.PinStats(); pins != 0 || states != 0 || oldest != 0 {
		t.Fatalf("empty cross-process PinStats = (%d, %d, %d), want (0, 0, 0)", pins, states, oldest)
	}

	// Peer-only pins when local p.snaps has 0 pins (initializes oldest from ep.Seq
	// and deduplicates duplicate peer Seq values within the <= 16 stack fast path).
	psA, err := peer.AcquireReaderSlot()
	if err != nil {
		t.Fatal(err)
	}
	peer.PublishReaderSlot(psA, 10, 1)
	psB, err := peer.AcquireReaderSlot()
	if err != nil {
		t.Fatal(err)
	}
	peer.PublishReaderSlot(psB, 10, 1) // duplicate Seq 10
	psC, err := peer.AcquireReaderSlot()
	if err != nil {
		t.Fatal(err)
	}
	peer.PublishReaderSlot(psC, 7, 1) // older Seq 7 < 10
	psD, err := peer.AcquireReaderSlot()
	if err != nil {
		t.Fatal(err)
	}
	peer.PublishReaderSlot(psD, 12, 1) // newer Seq 12 > 7
	// Also hold one local slot on cp.Coordinator() (ep.Local == true -> skipped in extPins loop).
	localSlot, err := cp.Coordinator().AcquireReaderSlot()
	if err != nil {
		t.Fatal(err)
	}
	cp.Coordinator().PublishReaderSlot(localSlot, 5, 1)

	if pins, states, oldest := cp.PinStats(); pins != 4 || states != 3 || oldest != 7 {
		t.Fatalf("peer-only stack fast-path PinStats = (%d, %d, %d), want (4, 3, 7)", pins, states, oldest)
	}
	peer.ReleaseReaderSlot(psA)
	peer.ReleaseReaderSlot(psB)
	peer.ReleaseReaderSlot(psC)
	peer.ReleaseReaderSlot(psD)

	// Commit 20 states on cp (seqs 2..21), pinning local seqs 6..21 (16 local pinned states -> fills seenBuf[0:16]!)
	// and then add 20 peer reader slots across seqs 2..26 (overlapping 6..17 and adding 2,3,4,22..26 = 8 new states -> 24 > 16!).
	cpSnaps := make([]*Snap, 20)
	cpStripes := make([]int, 20)
	for i := range 20 {
		if werr := cp.Coordinator().AcquireWriterDirect(nil, nil); werr != nil {
			t.Fatal(werr)
		}
		cpSnaps[i] = commitOne(t, cp)
		cp.Coordinator().PublishCommit(cp.Meta().Seq)
		cp.Coordinator().ReleaseWriter()
		if i >= 4 { // pin seqs 6..21 (16 distinct local states)
			cpStripes[i] = cpSnaps[i].Acquire()
		}
	}

	peerSlots := make([]int, 20)
	// Peer seqs: 2, 3, 4 (3 older than local oldest 6), 6..17 (12 duplicates of local seqs), and 22..26 (5 newer distinct seqs) -> 20 peer slots!
	peerSeqs := []uint64{2, 3, 4, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 22, 23, 24, 25, 26}
	for i, seq := range peerSeqs {
		sl, serr := peer.AcquireReaderSlot()
		if serr != nil {
			t.Fatal(serr)
		}
		peer.PublishReaderSlot(sl, seq, 1)
		peerSlots[i] = sl
	}

	// Expected: 16 local pins + 20 peer pins = 36 pins; 16 local + 3 older peer + 5 newer peer = 24 distinct states; oldest = 2.
	if pins, states, oldest := cp.PinStats(); pins != 36 || states != 24 || oldest != 2 {
		t.Fatalf("stack-to-heap crossover PinStats = (%d, %d, %d), want (36, 24, 2)", pins, states, oldest)
	}

	// Mark two additional peer slots unsettled (odd Gen while OS-locked): each unsettled
	// slot conservatively increments pins and states (even though ActiveReaders sets
	// Unsettled ReaderPin.Seq = 1) and clamps oldest to 1.
	unsettledIdx, err := peer.AcquireReaderSlot()
	if err != nil {
		t.Fatal(err)
	}
	unsettledIdx2, err := peer.AcquireReaderSlot()
	if err != nil {
		t.Fatal(err)
	}
	atomic.StoreUint64(&peer.slot(unsettledIdx).Gen, 1)
	atomic.StoreUint64(&peer.slot(unsettledIdx2).Gen, 1)
	if pins, states, oldest := cp.PinStats(); pins != 38 || states != 26 || oldest != 1 {
		t.Fatalf("unsettled crossover PinStats = (%d, %d, %d), want (38, 26, 1)", pins, states, oldest)
	}

	atomic.StoreUint64(&peer.slot(unsettledIdx).Gen, 2)
	atomic.StoreUint64(&peer.slot(unsettledIdx2).Gen, 2)
	peer.ReleaseReaderSlot(unsettledIdx)
	peer.ReleaseReaderSlot(unsettledIdx2)
	for _, sl := range peerSlots {
		peer.ReleaseReaderSlot(sl)
	}
	cp.Coordinator().ReleaseReaderSlot(localSlot)
	for i := 4; i < 20; i++ {
		cpSnaps[i].Release(cpStripes[i])
	}
	if pins, states, oldest := cp.PinStats(); pins != 0 || states != 0 || oldest != 0 {
		t.Fatalf("final cross-process PinStats = (%d, %d, %d), want (0, 0, 0)", pins, states, oldest)
	}
}
