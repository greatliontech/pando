package pager

import "testing"

// commitOne runs one trivial committing batch and returns its snapshot.
func commitOne(t *testing.T, p *Pager) *Snap {
	t.Helper()
	id, buf := p.AllocPage()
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
	p, err := Open("", Options{PageSize: 4096, MaxSize: 1 << 24, vfs: v})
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
	// Pin seq 1, advance twice: the floor must hold at 1.
	st1 := s1.Acquire()
	s2 := commitOne(t, p)
	s3 := commitOne(t, p)
	if got := p.ReclaimFloor(); got != 1 {
		t.Fatalf("floor with seq-1 pinned = %d, want 1", got)
	}
	// A pin on a mid-list snapshot: releasing the older one exposes it.
	st2 := s2.Acquire()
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
	p, err := Open("", Options{PageSize: 4096, MaxSize: 1 << 24, vfs: v})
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
