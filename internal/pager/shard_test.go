package pager

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"sync"
	"testing"

	"github.com/zeebo/xxh3"

	"github.com/greatliontech/pando/internal/node"
)

// TestShardFoldPublishes: pages written through concurrent shards fold
// into one batch, publish under one root swap, and read back correctly
// after recovery — with disjoint ids across shards and conservation
// intact.
func TestShardFoldPublishes(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, Checksums: true, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	const workers = 4
	shards := make([]*Shard, workers)
	for i := range shards {
		shards[i] = p.NewShard()
	}
	var wg sync.WaitGroup
	roots := make([]node.UnitID, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			s := shards[w]
			for i := 0; i < 50; i++ {
				id, buf := s.AllocRun(1)
				copy(buf, payload(p.UnitSize(), w+1, i))
				roots[w] = id
			}
			// An extent per worker too.
			head, hb, content := s.AllocExtent(uint64(p.UnitSize() + 100))
			clear(hb)
			hb[0] = 0x06
			for j := range content {
				content[j] = byte(w)
			}
			_ = head
		}(w)
	}
	wg.Wait()
	// Disjoint ids.
	seen := map[node.UnitID]bool{}
	for _, s := range shards {
		for id := range s.dirty {
			if seen[id] {
				t.Fatalf("page %d allocated by two shards", id)
			}
			seen[id] = true
		}
	}
	for _, s := range shards {
		p.Fold(s)
	}
	if err := p.Commit(roots[0]); err != nil {
		t.Fatal(err)
	}
	rp, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v.reboot()})
	if err != nil {
		t.Fatal(err)
	}
	for w := 0; w < workers; w++ {
		// The trailing 8 bytes hold the commit-stamped digest.
		got := rp.Run(roots[w], 1)
		want := payload(rp.UnitSize(), w+1, 49)
		if got == nil || !bytes.Equal(got[:rp.UnitSize()-8], want[:rp.UnitSize()-8]) {
			t.Fatalf("worker %d root page wrong after recovery", w)
		}
		if _, err := rp.Frame(roots[w], 1); err != nil {
			t.Fatal(err)
		}
	}
}

// TestShardRollbackRetires: a shard savepoint rollback retires the
// discarded allocations (the frontier cannot rewind under interleaved
// shard allocation), and they come back through reuse.
func TestShardRollbackRetires(t *testing.T) {
	p, _ := openMem(t, Options{poisonRecycled: true})
	s := p.NewShard()
	keep, kb := s.AllocRun(1)
	copy(kb, payload(p.UnitSize(), 1, 0))
	sp := s.Save()
	if s.Writable(keep, 1) != nil {
		t.Fatal("pre-savepoint shard page still writable")
	}
	gone, _ := s.AllocRun(3)
	if s.Writable(gone, 1) == nil {
		t.Fatal("post-savepoint shard page not writable")
	}
	s.RollbackTo(sp)
	if s.Run(gone, 1) != nil {
		t.Fatal("rolled-back shard page readable")
	}
	p.Fold(s)
	if err := p.Commit(keep); err != nil {
		t.Fatal(err)
	}
	listed, segs := rplListed(t, p)
	for i := 0; i < 3; i++ {
		id := gone + node.UnitID(i)
		if !listed[id] && !segs[id] {
			t.Fatalf("rolled-back shard page %d neither listed nor a segment", id)
		}
	}
	// Reuse: the next batch can pull them.
	before := p.ReusedUnits()
	got, _ := p.AllocRun(3)
	if p.ReusedUnits() == before {
		t.Fatalf("rolled-back shard pages not reusable (got %d)", got)
	}
	p.Abort()
}

// TestShardRollbackRetireesRecordZero pins REQ-reclaim-alloc-tracking's
// rollback clause: allocations a shard rollback discards before
// publication — retired by their own batch, never referenced by any
// state — record AllocSeq 0, the conservative unknown, even while
// tracking is on.
func TestShardRollbackRetireesRecordZero(t *testing.T) {
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: newMemVFS()})
	if err != nil {
		t.Fatal(err)
	}
	p.trackAllocs = true
	s := p.NewShard()
	keep, kb := s.AllocRun(1)
	copy(kb, payload(p.UnitSize(), 1, 0))
	sp := s.Save()
	gone, _ := s.AllocRun(3)
	s.RollbackTo(sp)
	p.Fold(s)
	// The control, read before the commit's reclaim gate can clear a
	// disengaging tracker: the SURVIVING shard allocation folded into
	// the batch and records the publishing seq — the zero below is
	// the rollback clause, not tracking being off.
	if got := p.allocSeqs[keep]; got != p.meta.Seq+1 {
		t.Fatalf("surviving shard page %d records alloc seq %d, want %d (the publishing batch)", keep, got, p.meta.Seq+1)
	}
	if err := p.Commit(keep); err != nil {
		t.Fatal(err)
	}
	covered := 0
	for _, seg := range p.rpl {
		for _, e := range seg.entries {
			lo, hi := e.first, e.first+node.UnitID(e.count)
			if lo < gone+3 && gone < hi {
				covered++
				if e.alloc != 0 {
					t.Fatalf("rolled-back shard units [%d,%d) listed with alloc seq %d, want 0 (never referenced by any state)", lo, hi, e.alloc)
				}
			}
		}
	}
	if covered == 0 {
		t.Fatal("rolled-back shard units not listed in the RPL")
	}
	p.Abort()
}

// TestShardParallelChurn: concurrent shards allocating, retiring, and
// rolling back under -race; the folded batch publishes and every page
// ever allocated is accounted (reachable set unknown here, so the
// audit is: nothing panics, ids stay disjoint, publication verifies).
func TestShardParallelChurn(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	const workers = 6
	shards := make([]*Shard, workers)
	for i := range shards {
		shards[i] = p.NewShard()
	}
	var wg sync.WaitGroup
	last := make([]node.UnitID, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			s := shards[w]
			for i := 0; i < 200; i++ {
				switch i % 5 {
				case 0, 1, 2:
					id, b := s.AllocRun(1)
					copy(b, payload(p.UnitSize(), w, i))
					last[w] = id
				case 3:
					sp := s.Save()
					s.AllocRun(2)
					s.RollbackTo(sp)
				case 4:
					if last[w] != 0 {
						nid, _, err := s.Shadow(last[w], 1)
						if err != nil {
							panic(err)
						}
						s.Retire(last[w])
						last[w] = nid
					}
				}
			}
		}(w)
	}
	wg.Wait()
	for _, s := range shards {
		p.Fold(s)
	}
	if err := p.Commit(last[0]); err != nil {
		t.Fatal(err)
	}
	rp, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v.reboot()})
	if err != nil {
		t.Fatal(err)
	}
	for w := 0; w < workers; w++ {
		if got := rp.Run(last[w], 1); got == nil {
			t.Fatalf("worker %d last page unreadable after recovery", w)
		}
	}
}

// TestShardVerifyCommittedUnderChurn: shard-side digest verification
// of committed pages runs concurrently with sibling shards pushing the
// allocation frontier. Verification must read through the shard's
// stable committed bounds, never the live frontier (a data race and a
// torn bound otherwise).
func TestShardVerifyCommittedUnderChurn(t *testing.T) {
	p, v := openMem(t, Options{poisonRecycled: true, Checksums: true})
	// Commit many distinct pages, then REOPEN: publication marks its
	// own pages verified, so only a fresh open makes every
	// verification below a real digest read through the shard's
	// committed bounds (the verified-set dedup must not collapse the
	// concurrency window).
	ids := make([]node.UnitID, 512)
	for i := range ids {
		id, b := p.AllocRun(1)
		copy(b, payload(p.UnitSize(), 7, i))
		ids[i] = id
	}
	if err := p.Commit(ids[0]); err != nil {
		t.Fatal(err)
	}
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	var err error
	p, err = openOrCreate("mem", Options{poisonRecycled: true, Checksums: true, MaxSize: 1 << 24, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	const workers = 4
	shards := make([]*Shard, workers)
	for i := range shards {
		shards[i] = p.NewShard()
	}
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i, s := range shards {
		wg.Add(1)
		go func(i int, s *Shard) {
			defer wg.Done()
			<-start
			if i%2 == 0 {
				for k := i / 2; k < len(ids); k += workers / 2 {
					if _, err := s.Frame(ids[k], 1); err != nil {
						t.Errorf("verify of committed page failed under churn: %v", err)
						return
					}
				}
			} else {
				for k := 0; k < 512; k++ {
					_, b := s.AllocRun(1)
					copy(b, payload(p.UnitSize(), 9, k))
				}
			}
		}(i, s)
	}
	close(start)
	wg.Wait()
	for _, s := range shards {
		p.Fold(s)
	}
	if err := p.Commit(ids[0]); err != nil {
		t.Fatal(err)
	}
	p.Abort()
}

// TestReleaseAbortRollsBack: a release COMPUTED by a failing batch is
// batch state — the abort discards it whole (frontier restored, no
// owed shrink), while a release a successful publish promoted
// survives unrelated aborts. Conservation: the discarded release's
// runs are re-pulled from the log afterward.
func TestReleaseAbortRollsBack(t *testing.T) {
	p, v := openMem(t, Options{poisonRecycled: true})
	ids := make([]node.UnitID, 64)
	for i := range ids {
		id, b := p.AllocRun(1)
		copy(b, payload(p.UnitSize(), 3, i))
		ids[i] = id
	}
	if err := p.Commit(ids[0]); err != nil {
		t.Fatal(err)
	}
	// Retire the tail half and commit so the entries are floor-eligible.
	p.Retire(ids[32:]...)
	if err := p.Commit(ids[0]); err != nil {
		t.Fatal(err)
	}
	hw := p.HighWater()
	// A batch that arms a release and then fails its commit: the
	// staged release must roll back with it.
	p.MaintDrainLog()
	p.ArmRelease()
	_, b := p.AllocRun(1)
	copy(b, payload(p.UnitSize(), 4, 0))
	v.failNext(1) // first effectful commit op fails
	if err := p.Commit(ids[0]); err == nil {
		t.Fatal("commit succeeded through an injected failure")
	}
	p.Abort()
	if got := p.HighWater(); got != hw {
		t.Fatalf("abort left the frontier at %d, want %d", got, hw)
	}
	if got := p.ReleasedUnits(); got != 0 {
		t.Fatalf("aborted release counted %d pages", got)
	}
	// The next successful commit must not shrink from stale state.
	id2, b2 := p.AllocRun(1)
	copy(b2, payload(p.UnitSize(), 5, 0))
	if err := p.Commit(id2); err != nil {
		t.Fatal(err)
	}
	// The live half stays readable and intact: a stale staged release
	// applied by the later commit would have chopped or released live
	// pages. (A FRESH legitimate release by that commit only ever
	// takes pool-held dead tail — the arm surviving the abort is by
	// design.)
	for i := 0; i < 32; i++ {
		b := p.Run(ids[i], 1)
		if b == nil {
			t.Fatalf("live page %d unreadable after abort+commit", ids[i])
		}
	}
	p.Abort()
}

// TestReleaseShrinkForfeitOnGrowth: an owed shrink whose file has
// since grown past it is forfeited, never applied — truncating to the
// stale target would chop committed pages.
func TestReleaseShrinkForfeitOnGrowth(t *testing.T) {
	p, _ := openMem(t, Options{poisonRecycled: true, Anchored: true})
	ids := make([]node.UnitID, 64)
	for i := range ids {
		id, b := p.AllocRun(1)
		copy(b, payload(p.UnitSize(), 6, i))
		ids[i] = id
	}
	if err := p.Commit(ids[0]); err != nil {
		t.Fatal(err)
	}
	if err := p.Checkpoint(); err != nil { // anchor so retires are eligible
		t.Fatal(err)
	}
	p.Retire(ids[32:]...)
	if err := p.Commit(ids[0]); err != nil {
		t.Fatal(err)
	}
	if err := p.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	// Release cycles (anchored: owed shrink promoted at the commit,
	// slot written by the checkpoint): the log's own live segments pin
	// the file top at first — lowest-first reuse migrates them down
	// across rounds until the tail frees and the frontier drops.
	hwBefore := p.HighWater()
	for r := 0; r < 6 && p.HighWater() >= hwBefore; r++ {
		p.MaintDrainLog()
		p.ArmRelease()
		_, b := p.AllocRun(1)
		copy(b, payload(p.UnitSize(), 7, r))
		if err := p.Commit(ids[0]); err != nil {
			t.Fatal(err)
		}
		if err := p.Checkpoint(); err != nil {
			t.Fatal(err)
		}
	}
	released := p.HighWater()
	if released >= hwBefore {
		t.Fatalf("no release fired: frontier %d never dropped below %d", released, hwBefore)
	}
	// An owed shrink whose consuming checkpoint is outrun by growth:
	// injected directly (constructing the exact interleaving through
	// the public surface would need the tail free at just the right
	// commit — the guard under test is applyShrink's own, so the
	// white-box injection tests precisely it).
	p.pendingShrink = int64(released) * int64(p.UnitSize())
	var last node.UnitID
	for i := 0; i < 128; i++ {
		id, bb := p.AllocRun(1)
		copy(bb, payload(p.UnitSize(), 8, i))
		last = id
	}
	if err := p.Commit(last); err != nil {
		t.Fatal(err)
	}
	if p.HighWater() <= released {
		t.Fatal("fixture: growth did not pass the released frontier")
	}
	// The checkpoint applies owed shrinks — this one must be
	// forfeited, and every committed page must stay readable.
	if err := p.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 128; i++ {
		id := last - node.UnitID(127-i)
		if p.Run(id, 1) == nil {
			t.Fatalf("committed page %d unreadable after checkpoint: a stale shrink applied", id)
		}
	}
	p.Abort()
}

// TestReleaseStraddleSplit: a release whose segment reserve lands
// mid-run must SPLIT the straddling free run — pool pages at or above
// the lowered frontier alias fresh growth (double allocation, two
// live pages on one id). The audit: after every releasing commit, no
// pool run reaches the frontier, and a subsequent batch's allocations
// are id-disjoint from each other and stay below it or at fresh ids.
func TestReleaseStraddleSplit(t *testing.T) {
	p, _ := openMem(t, Options{poisonRecycled: true})
	ids := make([]node.UnitID, 48)
	for i := range ids {
		id, b := p.AllocRun(1)
		copy(b, payload(p.UnitSize(), 1, i))
		ids[i] = id
	}
	if err := p.Commit(ids[0]); err != nil {
		t.Fatal(err)
	}
	// One CONTIGUOUS tail retirement well past 2x the segment
	// reserve: the covering run will straddle w = start + reserve.
	p.Retire(ids[16:]...)
	if err := p.Commit(ids[0]); err != nil {
		t.Fatal(err)
	}
	for r := 0; r < 4; r++ {
		p.Snapshot() // per-commit epoch advance, as the engine does
		p.MaintDrainLog()
		// The audit runs while the pool is POPULATED (post-drain,
		// pre-commit — adoptRPL nils it at every commit): nothing the
		// log serves may reach past the frontier a prior round
		// lowered. A kept-whole straddler would re-enter the log and
		// surface exactly here.
		for _, fr := range p.freePool {
			if fr.first+node.UnitID(fr.n) > p.HighWater() {
				t.Fatalf("round %d: pool run [%d+%d) reaches past the frontier %d", r, fr.first, fr.n, p.HighWater())
			}
		}
		p.ArmRelease()
		_, b := p.AllocRun(1)
		copy(b, payload(p.UnitSize(), 2, r))
		if err := p.Commit(ids[0]); err != nil {
			t.Fatal(err)
		}
	}
	// Allocation storm: every id handed out exactly once.
	seen := map[node.UnitID]struct{}{}
	for i := 0; i < 64; i++ {
		id, b := p.AllocRun(1)
		if _, dup := seen[id]; dup {
			t.Fatalf("page id %d allocated twice", id)
		}
		seen[id] = struct{}{}
		copy(b, payload(p.UnitSize(), 3, i))
	}
	if err := p.Commit(ids[0]); err != nil {
		t.Fatal(err)
	}
	p.Abort()
}

// TestReleaseShrinkDefersForPins: an owed truncation waits for pinned
// snapshots whose window predates the release — their corrupt-reference
// guard must stay an error path, never a mapping fault — and applies
// once the pin releases.
func TestReleaseShrinkDefersForPins(t *testing.T) {
	p, _ := openMem(t, Options{poisonRecycled: true})
	ids := make([]node.UnitID, 48)
	for i := range ids {
		id, b := p.AllocRun(1)
		copy(b, payload(p.UnitSize(), 1, i))
		ids[i] = id
	}
	if err := p.Commit(ids[0]); err != nil {
		t.Fatal(err)
	}
	// Free the tail BEFORE pinning, and cycle the log until the top
	// region is wholly free and eligible (segments migrate low under
	// lowest-first reuse). Only then pin: releases can now STAGE
	// under the live pin — the pinned state does not reference the
	// freed tail, but its file-size window still spans it, which is
	// exactly the shape the truncation gate exists for.
	p.Retire(ids[16:]...)
	if err := p.Commit(ids[0]); err != nil {
		t.Fatal(err)
	}
	var prev node.UnitID
	round := func(gen, r int, arm bool) {
		t.Helper()
		p.MaintDrainLog()
		if arm {
			p.ArmRelease()
		}
		id, b := p.AllocRun(1)
		copy(b, payload(p.UnitSize(), gen, r))
		if prev != 0 {
			p.Retire(prev) // the harness must not leak its own tail pages
		}
		prev = id
		if err := p.Commit(ids[0]); err != nil {
			t.Fatal(err)
		}
		p.Snapshot() // per-commit epoch advance, as the engine does
	}
	for r := 0; r < 4; r++ {
		round(2, r, false) // cycle only: no release yet
	}
	pin := p.Snapshot()
	pinStr := pin.Acquire()
	sizeBefore := fileSizeOf(t, p)
	hwBefore := p.HighWater()
	for r := 0; r < 6 && p.HighWater() >= hwBefore; r++ {
		round(3, r, true)
	}
	if p.HighWater() >= hwBefore {
		t.Fatal("no release staged under the pin; the gate is unexercised")
	}
	if got := fileSizeOf(t, p); got < sizeBefore {
		t.Fatalf("file shrank %d -> %d while a pre-release snapshot was pinned", sizeBefore, got)
	}
	peak := fileSizeOf(t, p)
	pin.Release(pinStr)
	postPin := p.Snapshot()
	postStr := postPin.Acquire()
	postReleased := false
	defer func() {
		if !postReleased {
			postPin.Release(postStr)
		}
	}()
	for r := 0; r < 10 && fileSizeOf(t, p) >= peak; r++ {
		round(4, r, false)
	}
	if err := p.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	if WindowsShrinkGate {
		// On Windows, shrinking requires unmapping all active views before
		// SetEndOfFile, so ANY live pin (including post-release pins) must
		// defer the owed shrink until released.
		if got := fileSizeOf(t, p); got < peak {
			t.Fatalf("Windows shrink applied while post-release pin was active: peak %d, now %d", peak, got)
		}
		postPin.Release(postStr)
		postReleased = true
		if err := p.Checkpoint(); err != nil {
			t.Fatal(err)
		}
		if got := fileSizeOf(t, p); got >= peak {
			t.Fatalf("owed shrink never applied after releasing Windows post-release pin: peak %d, now %d", peak, got)
		}
	} else {
		// On Unix, a post-release pin whose window already reflects the lowered
		// frontier must not defer the already-owed shrink.
		if got := fileSizeOf(t, p); got >= peak {
			t.Fatalf("owed shrink never applied under a post-release pin: peak %d, now %d", peak, got)
		}
	}
	p.Abort()
}

func fileSizeOf(t *testing.T, p *Pager) int64 {
	t.Helper()
	n, err := p.f.Size()
	if err != nil {
		t.Fatal(err)
	}
	return n
}

// TestShardReuseCountsExactlyOnce pins the reuse counter's shard arm
// in both directions: a shard allocation served from the log advances
// ReusedUnits by exactly the run's units — an under-count means the
// shard path stopped minting, a double count means a consuming site
// started counting again (the seam fault the single-counter collapse
// exists to foreclose).
func TestShardReuseCountsExactlyOnce(t *testing.T) {
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: newMemVFS()})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	// List a 3-unit run: allocate, retire it one commit later.
	id, buf := p.AllocRun(3)
	buf[0] = 0x09
	keep, kb := p.AllocRun(1)
	kb[0] = 0x09
	if err := p.Commit(keep); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		p.Retire(id + node.UnitID(i))
	}
	keep2, kb2 := p.AllocRun(1)
	kb2[0] = 0x09
	if err := p.Commit(keep2); err != nil {
		t.Fatal(err)
	}
	before := p.ReusedUnits()
	s := p.NewShard()
	got, sb := s.AllocRun(3)
	sb[0] = 0x09
	if got != id {
		t.Fatalf("shard run at %d, want the retired run %d", got, id)
	}
	if r := p.ReusedUnits(); r != before+3 {
		t.Fatalf("shard reuse counted %d units, want exactly 3", r-before)
	}
	p.Fold(s)
	p.Abort()
}

func TestFrameRejectsShortDirtyRunOnPagerAndShard(t *testing.T) {
	p, _ := openMem(t, Options{})
	id, b := p.AllocRun(1)
	b[0] = 0x01
	if _, err := p.Frame(id, 1); err != nil {
		t.Fatalf("Pager.Frame(id, 1) on 1-unit dirty run = %v, want nil", err)
	}
	if _, err := p.Frame(id, 2); !errors.Is(err, node.ErrStructure) {
		t.Fatalf("Pager.Frame(id, 2) on 1-unit dirty run = %v, want ErrStructure", err)
	}
	p.Abort()

	s := p.NewShard()
	sid, sb := s.AllocRun(1)
	sb[0] = 0x01
	if _, err := s.Frame(sid, 1); err != nil {
		t.Fatalf("Shard.Frame(sid, 1) on 1-unit dirty run = %v, want nil", err)
	}
	if _, err := s.Frame(sid, 2); !errors.Is(err, node.ErrStructure) {
		t.Fatalf("Shard.Frame(sid, 2) on 1-unit dirty run = %v, want ErrStructure", err)
	}
	p.Fold(s)
	p.Abort()
}

func TestFrameTrackVerifiedBoundsByCommittedHighWater(t *testing.T) {
	p, _ := openMem(t, Options{poisonRecycled: true})
	ids := make([]node.UnitID, 48)
	for i := range ids {
		id, b := p.AllocRun(1)
		copy(b, payload(p.UnitSize(), 1, i))
		ids[i] = id
	}
	if err := p.Commit(ids[0]); err != nil {
		t.Fatal(err)
	}
	// Pin a snapshot so physical file truncation defers while committed
	// HighWater lowers on tail release, leaving stale valid-digest frame
	// bytes on disk at [p.meta.HighWater, fileSize/UnitSize).
	p.Retire(ids[16:]...)
	if err := p.Commit(ids[0]); err != nil {
		t.Fatal(err)
	}
	for r := 0; r < 4; r++ {
		p.MaintDrainLog()
		id, b := p.AllocRun(1)
		copy(b, payload(p.UnitSize(), 2, r))
		p.Retire(id)
		if err := p.Commit(ids[0]); err != nil {
			t.Fatal(err)
		}
		p.Snapshot()
	}
	pin := p.Snapshot()
	pinStr := pin.Acquire()
	defer pin.Release(pinStr)

	hwBefore := p.HighWater()
	for r := 0; r < 6 && p.HighWater() >= hwBefore; r++ {
		p.MaintDrainLog()
		p.ArmRelease()
		id, b := p.AllocRun(1)
		copy(b, payload(p.UnitSize(), 3, r))
		p.Retire(id)
		if err := p.Commit(ids[0]); err != nil {
			t.Fatal(err)
		}
		p.Snapshot()
	}
	committedHW := node.UnitID(p.Meta().HighWater)
	if committedHW >= hwBefore {
		t.Fatalf("expected lowered committed HighWater < %d, got %d", hwBefore, committedHW)
	}

	// Open a shard, allocate fresh units past committedHW (advancing p.highWater),
	// then roll back the shard and fold it so p.highWater > committedHW while those
	// units are absent from dirty!
	s := p.NewShard()
	sp := s.Save()
	var staleID node.UnitID
	for i := 0; i < 16; i++ {
		uid, _ := s.AllocRun(1)
		if uid >= committedHW && staleID == 0 {
			staleID = uid
		}
	}
	if staleID == 0 {
		t.Fatalf("expected shard allocation >= committedHW %d", committedHW)
	}
	s.RollbackTo(sp)
	if _, _, err := s.FrameTrackVerified(staleID, 1); !errors.Is(err, node.ErrStructure) {
		t.Fatalf("Shard.FrameTrackVerified(%d >= committedHW %d) = %v, want ErrStructure", staleID, committedHW, err)
	}
	p.Fold(s)
	if _, _, err := p.FrameTrackVerified(staleID, 1); !errors.Is(err, node.ErrStructure) {
		t.Fatalf("Pager.FrameTrackVerified(%d >= committedHW %d) = %v, want ErrStructure", staleID, committedHW, err)
	}
	p.Abort()
}

func TestShardCommittedReaderRejectsDirtyAndServesCommitted(t *testing.T) {
	encKey := bytes.Repeat([]byte{0x33}, 32)
	for _, tc := range []struct {
		name string
		opt  Options
	}{
		{"plain", Options{poisonRecycled: true, MaxSize: 1 << 24, Checksums: false}},
		{"checksums", Options{poisonRecycled: true, MaxSize: 1 << 24, Checksums: true}},
		{"encrypted", Options{poisonRecycled: true, MaxSize: 1 << 24, Checksums: true, EncryptionKey: encKey}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opt := tc.opt
			opt.VFS = newMemVFS()
			p, err := openOrCreate("", opt)
			if err != nil {
				t.Fatal(err)
			}
			defer p.Close()

			keepFrame, kb := p.AllocFrames(1, 1)
			wantKeep := payload(p.UnitSize(), 11, 1)[:256]
			copy(kb, wantKeep)

			retFrame1, rb1 := p.AllocFrames(1, 1)
			copy(rb1, payload(p.UnitSize(), 11, 2))

			retFrame2, rb2 := p.AllocFrames(1, 1)
			copy(rb2, payload(p.UnitSize(), 11, 3))

			const extLen = uint64(512)
			keepExt, khb, kbody := p.AllocExtent(extLen)
			clear(khb)
			khb[0] = node.PageOverflowHead
			binary.LittleEndian.PutUint64(khb[node.ExtentLenOff:], extLen)
			wantKeepExt := bytes.Repeat([]byte{0xA5}, int(extLen))
			copy(kbody, wantKeepExt)
			if p.Checksums() {
				binary.LittleEndian.PutUint64(khb[node.ExtentRunDigestOff:], xxh3.Hash(kbody[:extLen]))
			}

			retExt, rhb, rbody := p.AllocExtent(extLen)
			clear(rhb)
			rhb[0] = node.PageOverflowHead
			binary.LittleEndian.PutUint64(rhb[node.ExtentLenOff:], extLen)
			copy(rbody, bytes.Repeat([]byte{0x5A}, int(extLen)))
			if p.Checksums() {
				binary.LittleEndian.PutUint64(rhb[node.ExtentRunDigestOff:], xxh3.Hash(rbody[:extLen]))
			}

			pinTail, ptb := p.AllocFrames(1, 1)
			copy(ptb, payload(p.UnitSize(), 11, 9))

			if err := p.Commit(keepFrame); err != nil {
				t.Fatal(err)
			}
			p.Snapshot()

			keepHBCommitted, err := p.Frame(keepExt, 1)
			if err != nil {
				t.Fatal(err)
			}
			keepHB := append([]byte(nil), keepHBCommitted...)
			retHBCommitted, err := p.Frame(retExt, 1)
			if err != nil {
				t.Fatal(err)
			}
			retHB := append([]byte(nil), retHBCommitted...)

			if _, err := p.ExtentBody(keepExt, keepHB, extLen); err != nil {
				t.Fatal(err)
			}
			if _, err := p.ExtentBody(retExt, retHB, extLen); err != nil {
				t.Fatal(err)
			}

			// Retire retFrame1, retFrame2, and [retExt, retExt+2) in commit 2 so they
			// are immediately eligible for reuse by Shard allocations.
			p.Retire(retFrame1, retFrame2, retExt, retExt+1)
			if err := p.Commit(pinTail); err != nil {
				t.Fatal(err)
			}
			p.Snapshot()

			s := p.NewShard()
			var sink interface{ Readable(node.UnitID, int) bool }
			if allocs := testing.AllocsPerRun(20, func() {
				sink = s.CommittedReader()
			}); allocs != 0 {
				t.Fatalf("Shard.CommittedReader() interface boxing allocated %.1f B/op, want 0", allocs)
			}
			_ = sink
			cr := s.CommittedReader()

			// Before shard allocations: committed frames and extents read cleanly.
			if cr.Readable(keepFrame, 0) || cr.Readable(keepFrame, -1) || !cr.Readable(keepFrame, 1) {
				t.Fatal("CommittedReader.Readable edge bounds mismatch")
			}
			if got := cr.Run(keepFrame, 1); !bytes.Equal(got[:len(wantKeep)], wantKeep) {
				t.Fatal("CommittedReader.Run(keepFrame) mismatch")
			}
			if got, err := cr.Frame(keepFrame, 1); err != nil || !bytes.Equal(got[:len(wantKeep)], wantKeep) {
				t.Fatalf("CommittedReader.Frame(keepFrame) = err %v", err)
			}
			if got, _, err := cr.FrameTrackVerified(keepFrame, 1); err != nil || !bytes.Equal(got[:len(wantKeep)], wantKeep) {
				t.Fatalf("CommittedReader.FrameTrackVerified(keepFrame) = err %v", err)
			}
			if got, err := cr.ReadJudged(nil, keepFrame, 1); err != nil || !bytes.Equal(got[:len(wantKeep)], wantKeep) {
				t.Fatalf("CommittedReader.ReadJudged(keepFrame) = err %v", err)
			}
			if got, err := cr.ExtentBody(keepExt, keepHB, extLen); err != nil || !bytes.Equal(got, wantKeepExt) {
				t.Fatalf("CommittedReader.ExtentBody(keepExt) = err %v", err)
			}
			if got, err := cr.ExtentBodyJudged(nil, keepExt, keepHB, extLen); err != nil || !bytes.Equal(got, wantKeepExt) {
				t.Fatalf("CommittedReader.ExtentBodyJudged(keepExt) = err %v", err)
			}
			if p.Checksums() && (!cr.RunVerified(keepExt) || !cr.RunVerified(retExt)) {
				t.Fatal("expected RunVerified=true on verified committed extent heads before reuse")
			}
			cr.MarkRunVerified(keepExt)

			// Allocate retFrame1 first and freeze it behind a shard savepoint (Epoch 1),
			// then allocate retFrame2, retExt, retExt+1, and a fresh unit >= committedHW (Epoch 2).
			u1, b1 := s.AllocFrames(1, 1)
			if u1 != retFrame1 {
				t.Fatalf("first shard RPL pull = %d, want retFrame1=%d", u1, retFrame1)
			}
			copy(b1, payload(p.UnitSize(), 99, 1))
			_ = s.Save()

			var freshID node.UnitID
			for i := 0; i < 16 && (s.MaxAllocEpoch(retFrame2, 1) < 2 || s.MaxAllocEpoch(retExt, 2) < 2 || freshID == 0); i++ {
				uid, ub := s.AllocFrames(1, 1)
				copy(ub, payload(p.UnitSize(), 99, 2+i))
				if uid >= s.committedHW && freshID == 0 {
					freshID = uid
				}
			}
			if s.MaxAllocEpoch(retFrame1, 1) != 1 {
				t.Fatalf("retFrame1 epoch = %d, want 1 (frozen)", s.MaxAllocEpoch(retFrame1, 1))
			}
			if s.MaxAllocEpoch(retFrame2, 1) != 2 || s.MaxAllocEpoch(retExt, 2) != 2 || freshID == 0 {
				t.Fatalf("expected Epoch-2 reuse of retFrame2/retExt and freshID >= committedHW")
			}

			// Both Epoch-1 frozen dirty, Epoch-2 active dirty, and fresh >= committedHW must be rejected!
			for _, u := range []node.UnitID{retFrame1, retFrame2, freshID} {
				if !s.Readable(u, 1) {
					t.Fatalf("Shard.Readable(%d) = false, want true on own dirty unit", u)
				}
				if cr.Readable(u, 1) {
					t.Fatalf("CommittedReader.Readable(%d) = true, want false", u)
				}
				if cr.Run(u, 1) != nil {
					t.Fatalf("CommittedReader.Run(%d) != nil, want nil", u)
				}
				if _, err := cr.Frame(u, 1); !errors.Is(err, node.ErrStructure) {
					t.Fatalf("CommittedReader.Frame(%d) = %v, want ErrStructure", u, err)
				}
				if _, _, err := cr.FrameTrackVerified(u, 1); !errors.Is(err, node.ErrStructure) {
					t.Fatalf("CommittedReader.FrameTrackVerified(%d) = %v, want ErrStructure", u, err)
				}
				if _, err := cr.ReadJudged(nil, u, 1); !errors.Is(err, node.ErrStructure) {
					t.Fatalf("CommittedReader.ReadJudged(%d) = %v, want ErrStructure", u, err)
				}
			}

			// Multi-unit partial overlap [keepFrame, keepFrame+2) straddling retFrame1 (keepFrame+1).
			if keepFrame+1 != retFrame1 {
				t.Fatalf("expected contiguous keepFrame=%d, retFrame1=%d", keepFrame, retFrame1)
			}
			if cr.Readable(keepFrame, 2) || cr.Run(keepFrame, 2) != nil {
				t.Fatal("CommittedReader accepted 2-unit span straddling dirty retFrame1")
			}
			if _, err := cr.Frame(keepFrame, 2); !errors.Is(err, node.ErrStructure) {
				t.Fatalf("CommittedReader.Frame(straddle) = %v, want ErrStructure", err)
			}
			if _, err := cr.ReadJudged(nil, keepFrame, 2); !errors.Is(err, node.ErrStructure) {
				t.Fatalf("CommittedReader.ReadJudged(straddle) = %v, want ErrStructure", err)
			}

			// Dirty reused extent head/followers rejected by ExtentBody, ExtentBodyJudged, and RunVerified.
			if cr.RunVerified(retExt) {
				t.Fatal("CommittedReader.RunVerified(dirty retExt) = true, want false")
			}
			if _, err := cr.ExtentBody(retExt, retHB, extLen); !errors.Is(err, node.ErrStructure) {
				t.Fatalf("CommittedReader.ExtentBody(dirty retExt) = %v, want ErrStructure", err)
			}
			if _, err := cr.ExtentBodyJudged(nil, retExt, retHB, extLen); !errors.Is(err, node.ErrStructure) {
				t.Fatalf("CommittedReader.ExtentBodyJudged(dirty retExt) = %v, want ErrStructure", err)
			}
			if _, err := cr.ExtentBody(keepExt, keepHB, math.MaxUint64); !errors.Is(err, node.ErrStructure) {
				t.Fatalf("CommittedReader.ExtentBody(overflow len) = %v, want ErrStructure", err)
			}
			if _, err := cr.ExtentBodyJudged(nil, keepExt, keepHB, math.MaxUint64); !errors.Is(err, node.ErrStructure) {
				t.Fatalf("CommittedReader.ExtentBodyJudged(overflow len) = %v, want ErrStructure", err)
			}

			// Clean committed units remain readable alongside dirty ones.
			if got, err := cr.Frame(keepFrame, 1); err != nil || !bytes.Equal(got[:len(wantKeep)], wantKeep) {
				t.Fatalf("CommittedReader.Frame(keepFrame after dirty) = %v", err)
			}
			if got, err := cr.ExtentBody(keepExt, keepHB, extLen); err != nil || !bytes.Equal(got, wantKeepExt) {
				t.Fatalf("CommittedReader.ExtentBody(keepExt after dirty) = %v", err)
			}

			p.Fold(s)
			p.Abort()

			// Pooled Shard reuse re-binds commReader.s cleanly.
			s2 := p.NewShard()
			if !s2.CommittedReader().Readable(keepFrame, 1) {
				t.Fatal("pooled Shard.CommittedReader failed to read committed keepFrame")
			}
			p.Fold(s2)
			p.Abort()
		})
	}
}
