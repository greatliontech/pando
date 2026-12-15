package pager

import (
	"bytes"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/zeebo/xxh3"

	"github.com/greatliontech/pando/internal/file"
	"github.com/greatliontech/pando/internal/node"
)

// retireCommit builds one batch: allocate fresh pages for root work,
// retire the given ids, commit. Returns the id of the one page it
// allocated (the published "root").
func retireCommit(t *testing.T, p *Pager, retire ...node.UnitID) node.UnitID {
	t.Helper()
	id, buf := p.AllocRun(1)
	buf[0] = 0x01
	p.Retire(retire...)
	if err := p.Commit(id); err != nil {
		t.Fatal(err)
	}
	p.Snapshot()
	return id
}

// TestReuseRoundTrip: retired pages come back out of the allocator once
// the floor passes them, and the file stops growing under a steady
// retire-allocate churn.
func TestReuseRoundTrip(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v, Checksums: true})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	// Seed: three committed pages to retire later.
	var seeds []node.UnitID
	for i := 0; i < 3; i++ {
		seeds = append(seeds, retireCommit(t, p))
	}
	// Retire all three; consumption is FIFO through the log with the
	// segment churn interleaved, so reuse is eventual, not per-page (a
	// page can cycle on segment duty indefinitely — accounted, just
	// never handed to data).
	retireCommit(t, p, seeds...)
	got := map[node.UnitID]bool{}
	var hwMid node.UnitID
	last := node.UnitID(0)
	for i := 0; i < 24; i++ {
		id, buf := p.AllocRun(1)
		buf[0] = 0x01
		got[id] = true
		if last != 0 {
			p.Retire(last)
		}
		last = id
		if err := p.Commit(id); err != nil {
			t.Fatal(err)
		}
		p.Snapshot()
		if i == 11 {
			hwMid = p.highWater
		}
	}
	reused := 0
	for _, s := range seeds {
		if got[s] {
			reused++
		}
	}
	if reused == 0 {
		t.Fatalf("no seed page was ever reused; got %v", got)
	}
	// Steady-state churn must not grow the file: with segments
	// pool-eligible, the second half of the run allocates nothing
	// fresh.
	if p.highWater != hwMid {
		t.Fatalf("steady churn grew the file: highWater %d -> %d", hwMid, p.highWater)
	}
}

// TestReuseRespectsFloor: a pinned snapshot holds retired pages out of
// the allocator; releasing the pin frees them.
func TestReuseRespectsFloor(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	seed := retireCommit(t, p)
	// Pin the state that references seed, then retire it.
	s := p.Snapshot()
	stp := s.Acquire()
	retireCommit(t, p, seed)
	// While pinned, allocation must not hand seed back: the retiring
	// commit's seq is above the floor (pinned seq).
	id, buf := p.AllocRun(1)
	buf[0] = 0x01
	if id == seed {
		t.Fatalf("pinned page %d was reused", seed)
	}
	if err := p.Commit(id); err != nil {
		t.Fatal(err)
	}
	p.Snapshot()
	s.Release(stp)
	// Released: the seed becomes eligible.
	got := map[node.UnitID]bool{}
	for i := 0; i < 4; i++ {
		id, buf := p.AllocRun(1)
		buf[0] = 0x01
		got[id] = true
		if err := p.Commit(id); err != nil {
			t.Fatal(err)
		}
		p.Snapshot()
	}
	if !got[seed] {
		t.Fatalf("released page %d never reused; got %v", seed, got)
	}
}

// rplListed decodes the durable chain and returns every listed page id
// at or after the cursor, plus the segment pages themselves.
func rplListed(t *testing.T, p *Pager) (listed map[node.UnitID]bool, segs map[node.UnitID]bool) {
	t.Helper()
	listed = map[node.UnitID]bool{}
	segs = map[node.UnitID]bool{}
	for si, seg := range p.rpl {
		segs[seg.id] = true
		ents := seg.entries
		if si == 0 {
			ents = ents[p.headSkip:]
		}
		for _, e := range ents {
			for i := uint32(0); i < e.count; i++ {
				id := e.first + node.UnitID(i)
				if listed[id] {
					t.Fatalf("page %d listed twice in the RPL", id)
				}
				listed[id] = true
			}
		}
	}
	return listed, segs
}

// TestConservationAccounting: after every commit of a churning
// workload, every allocated page id is exactly one of: the published
// page set (this test's model of reachability), listed in the RPL, or
// an RPL segment page. Never lost, never double-listed.
func TestConservationAccounting(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v, Checksums: true})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	live := map[node.UnitID]bool{}
	rng := uint64(0x9E3779B97F4A7C15)
	next := func(n int) int { rng ^= rng << 13; rng ^= rng >> 7; rng ^= rng << 17; return int(rng % uint64(n)) }
	for round := 0; round < 60; round++ {
		// Allocate 1-4 pages, retire a random subset of live ones.
		var last node.UnitID
		for i := 0; i < 1+next(4); i++ {
			id, buf := p.AllocRun(1)
			buf[0] = 0x01
			live[id] = true
			last = id
		}
		var retire []node.UnitID
		for id := range live {
			if len(retire) >= 3 {
				break
			}
			if next(3) == 0 && id != last {
				retire = append(retire, id)
			}
		}
		for _, id := range retire {
			delete(live, id)
		}
		p.Retire(retire...)
		if err := p.Commit(last); err != nil {
			t.Fatal(err)
		}
		p.Snapshot()
		// The audit: [metaPages, HighWater) partitions into live,
		// RPL-listed, and segment pages.
		listed, segs := rplListed(t, p)
		// The health surface's backlog mirror equals the walked chain:
		// recomputed-at-publish, so equality here is the no-drift proof.
		if got, want := p.ListedUnits(), uint64(len(listed)); got != want {
			t.Fatalf("round %d: ListedUnits %d, walked chain lists %d", round, got, want)
		}
		for id := metaUnits; id < node.UnitID(p.meta.HighWater); id++ {
			inLive, inListed, inSeg := live[id], listed[id], segs[id]
			n := 0
			for _, b := range []bool{inLive, inListed, inSeg} {
				if b {
					n++
				}
			}
			if n != 1 {
				t.Fatalf("round %d: page %d in %d sets (live=%v listed=%v seg=%v)",
					round, id, n, inLive, inListed, inSeg)
			}
		}
	}
}

// TestReopenReuseContinuity: the free pages recorded by the log survive
// close and reopen — a reopened database reuses them instead of
// growing, and the durable cursor prevents double-allocation of pages
// consumed before the crash-free close.
func TestReopenReuseContinuity(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v, Checksums: true})
	if err != nil {
		t.Fatal(err)
	}
	var seeds []node.UnitID
	for i := 0; i < 3; i++ {
		seeds = append(seeds, retireCommit(t, p))
	}
	retireCommit(t, p, seeds...)
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	rp, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v.reboot(), Checksums: true})
	if err != nil {
		t.Fatal(err)
	}
	defer rp.Close()
	hwAtOpen := rp.highWater
	got := map[node.UnitID]bool{}
	last := node.UnitID(0)
	for i := 0; i < 16; i++ {
		id, buf := rp.AllocRun(1)
		buf[0] = 0x01
		got[id] = true
		if last != 0 {
			rp.Retire(last)
		}
		last = id
		if err := rp.Commit(id); err != nil {
			t.Fatal(err)
		}
		rp.Snapshot()
	}
	reused := 0
	for _, s := range seeds {
		if got[s] {
			reused++
		}
	}
	if reused == 0 {
		t.Fatalf("no pre-close free page reused after reopen; got %v (highWater at open %d)", got, hwAtOpen)
	}
	// The reopened engine reaches the same steady state: churn stops
	// growing the file.
	if grown := rp.highWater - hwAtOpen; grown > 3 {
		t.Fatalf("reopened churn grew the file by %d pages", grown)
	}
}

// TestQuarantineNeverHalts: a corrupted RPL segment truncates the
// chain, is counted, and the database opens and works — the leaked
// pages are simply never handed out again.
func TestQuarantineNeverHalts(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v, Checksums: true})
	if err != nil {
		t.Fatal(err)
	}
	var seeds []node.UnitID
	for i := 0; i < 3; i++ {
		seeds = append(seeds, retireCommit(t, p))
	}
	retireCommit(t, p, seeds...)
	tail := node.UnitID(p.meta.RPLTail)
	if tail == 0 {
		t.Fatal("no RPL tail after retiring commits")
	}
	root := node.UnitID(p.meta.Root)
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	// Corrupt the tail segment on disk.
	rv := v.reboot()
	rv.corrupt(int64(tail)*4096 + 20)
	rp, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: rv, Checksums: true})
	if err != nil {
		t.Fatalf("quarantine must not fail the open: %v", err)
	}
	defer rp.Close()
	if rp.Quarantined() == 0 {
		t.Fatal("corruption went uncounted")
	}
	// The published state is intact and the engine commits onward.
	if got := rp.Run(root, 1); got == nil || got[0] != 0x01 {
		t.Fatal("published state unreadable after quarantine")
	}
	id, buf := rp.AllocRun(1)
	buf[0] = 0x01
	if err := rp.Commit(id); err != nil {
		t.Fatal(err)
	}
	// The leaked seeds stay leaked: never handed out.
	for i := 0; i < 4; i++ {
		id, buf := rp.AllocRun(1)
		buf[0] = 0x01
		for _, s := range seeds {
			if id == s {
				t.Fatalf("quarantined page %d was handed out", s)
			}
		}
		if err := rp.Commit(id); err != nil {
			t.Fatal(err)
		}
		rp.Snapshot()
	}
}

// TestSavepointRollbackUnpulls: a rolled-back closure's reused
// allocations return to availability — the pool and cursor restore, and
// the same pages satisfy the next allocation.
func TestSavepointRollbackUnpulls(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	seed := retireCommit(t, p)
	retireCommit(t, p, seed)
	sp := p.Save()
	id, buf := p.AllocRun(1)
	buf[0] = 0x01
	if id != seed {
		t.Fatalf("expected reuse of %d, got %d", seed, id)
	}
	if p.Writable(id, 1) == nil {
		t.Fatal("reused page not writable in its own scope")
	}
	p.RollbackTo(sp)
	if p.Writable(seed, 1) != nil {
		t.Fatal("rolled-back reused page still writable")
	}
	if p.Run(seed, 1) == nil {
		t.Fatal("committed bytes of rolled-back page unreadable")
	}
	// The next allocation gets the same page back.
	id2, buf2 := p.AllocRun(1)
	buf2[0] = 0x01
	if id2 != seed {
		t.Fatalf("rollback lost the pulled page: got %d, want %d", id2, seed)
	}
	if err := p.Commit(id2); err != nil {
		t.Fatal(err)
	}
}

// TestCommitRetryReusesComposition: a Commit that fails after composing
// the log update retries without allocating a second set of segment
// pages.
func TestCommitRetryReusesComposition(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	seed := retireCommit(t, p)
	id, buf := p.AllocRun(1)
	buf[0] = 0x01
	p.Retire(seed)
	v.failNext(1) // first pwrite of the commit fails
	if err := p.Commit(id); err == nil {
		t.Fatal("commit should have failed")
	}
	hw := p.highWater
	if err := p.Commit(id); err != nil {
		t.Fatal(err)
	}
	if p.highWater != hw {
		t.Fatalf("retry allocated more pages: %d -> %d", hw, p.highWater)
	}
	p.Snapshot()
	// The log names the retired page exactly once.
	listed, _ := rplListed(t, p)
	if !listed[seed] {
		t.Fatalf("retired page %d missing from the log", seed)
	}
}

// commitChurn is one reuse-churn generation: allocate a 2-page run
// with gen-tagged payloads, retire the previous run, commit.
func commitChurn(t *testing.T, p *Pager, gen int, prev node.UnitID) (node.UnitID, error) {
	t.Helper()
	id, buf := p.AllocRun(2)
	copy(buf[:p.UnitSize()], payload(p.UnitSize(), gen, 0))
	copy(buf[p.UnitSize():], payload(p.UnitSize(), gen, 1))
	if prev != 0 {
		p.Retire(prev, prev+1)
	}
	return id, p.Commit(id)
}

// TestCrashScheduleWithReuse crashes at every effectful operation of a
// retire-and-reuse workload (three tear points each). At every schedule
// point: recovery lands on a consistent generation (its payloads
// exactly), the durability floor holds, conservation partitions the
// whole file, and quarantine NEVER fires — a crash alone cannot damage
// the chain the fallback slot references, because sealed segments are
// immutable and the open tail is replaced, not rewritten.
func TestCrashScheduleWithReuse(t *testing.T) {
	const gens = 5
	// Golden run for the op count.
	golden := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: golden, Checksums: true})
	if err != nil {
		t.Fatal(err)
	}
	prev := node.UnitID(0)
	for gen := 1; gen <= gens; gen++ {
		root, err := commitChurn(t, p, gen, prev)
		if err != nil {
			t.Fatal(err)
		}
		p.Snapshot()
		prev = root
	}
	totalOps := golden.ops
	if totalOps < 15 {
		t.Fatalf("golden run only %d ops; harness broken", totalOps)
	}

	for crashAt := 0; crashAt < totalOps; crashAt++ {
		for _, tear := range []int{0, 13, 1 << 20} {
			v := newMemVFS()
			v.crashAt = crashAt
			v.tearAt = tear
			p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v, Checksums: true})
			maxDurable := 0
			if err == nil {
				prev := node.UnitID(0)
				for gen := 1; gen <= gens; gen++ {
					root, err := commitChurn(t, p, gen, prev)
					if err != nil {
						break
					}
					p.Snapshot()
					maxDurable = gen
					prev = root
				}
			}
			rv := v.reboot()
			rp, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: rv, Checksums: true})
			if err != nil {
				if errors.Is(err, file.ErrNoValidMeta) && maxDurable == 0 {
					continue
				}
				t.Fatalf("crashAt %d tear %d: recovery failed: %v (durable gen %d)", crashAt, tear, err, maxDurable)
			}
			if q := rp.Quarantined(); q != 0 {
				t.Fatalf("crashAt %d tear %d: crash alone quarantined %d segments", crashAt, tear, q)
			}
			// Identify the recovered generation from its own payload and
			// verify both pages of the run in full.
			gen := 0
			root := rp.Root()
			if root != 0 {
				got := rp.Run(root, 1)
				if got == nil {
					t.Fatalf("crashAt %d tear %d: recovered root unreadable", crashAt, tear)
				}
				if _, err := fmt.Sscanf(string(got[:6]), "gen%03d", &gen); err != nil {
					t.Fatalf("crashAt %d tear %d: recovered root carries no generation tag", crashAt, tear)
				}
				for idx := 0; idx < 2; idx++ {
					// The trailing 8 bytes are the page digest Commit
					// stamped over the payload; content is everything
					// before them.
					b := rp.Run(root+node.UnitID(idx), 1)
					if b == nil || !bytes.Equal(b[:4096-8], payload(4096, gen, idx)[:4096-8]) {
						t.Fatalf("crashAt %d tear %d: gen %d page %d torn or lost", crashAt, tear, gen, idx)
					}
					if _, err := rp.Frame(root+node.UnitID(idx), 1); err != nil {
						t.Fatalf("crashAt %d tear %d: gen %d page %d digest: %v", crashAt, tear, gen, idx, err)
					}
				}
			}
			if gen < maxDurable || gen > maxDurable+1 {
				t.Fatalf("crashAt %d tear %d: recovered gen %d, durable floor %d", crashAt, tear, gen, maxDurable)
			}
			// Conservation at the recovered state: every allocated page
			// is exactly one of live (the recovered run), RPL-listed, or
			// a segment page.
			listed, segs := rplListed(t, rp)
			for id := metaUnits; id < node.UnitID(rp.Meta().HighWater); id++ {
				live := root != 0 && (id == root || id == root+1)
				n := 0
				for _, b := range []bool{live, listed[id], segs[id]} {
					if b {
						n++
					}
				}
				if n != 1 {
					t.Fatalf("crashAt %d tear %d: page %d in %d sets (gen %d)", crashAt, tear, id, n, gen)
				}
			}
			rp.Close()
			if p != nil {
				p.Close()
			}
		}
	}
}

// TestReusedPageDigestFresh: verification state never crosses a page
// version boundary that an open can observe — a page reused for new
// content is verified afresh on the next open, so at-rest corruption
// of the reused version is caught there. (Within one open the commit
// itself is the new version's verification: the bytes hashed are the
// bytes written.)
func TestReusedPageDigestFresh(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v, Checksums: true})
	if err != nil {
		t.Fatal(err)
	}
	seed := retireCommit(t, p)
	if _, err := p.Frame(seed, 1); err != nil {
		t.Fatal(err)
	}
	retireCommit(t, p, seed)
	// Reuse the seed for a new version.
	var got node.UnitID
	for i := 0; i < 6; i++ {
		id, buf := p.AllocRun(1)
		buf[0] = 0x01
		if err := p.Commit(id); err != nil {
			t.Fatal(err)
		}
		p.Snapshot()
		if id == seed {
			got = id
			break
		}
		p.Retire(id)
	}
	if got != seed {
		t.Skipf("seed not reused within the window; reuse order shifted")
	}
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	// Corrupt the reused version at rest; the next open must catch it
	// on first verification.
	rv := v.reboot()
	rv.corrupt(int64(seed)*4096 + 100)
	rp, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: rv, Checksums: true})
	if err != nil {
		t.Fatal(err)
	}
	defer rp.Close()
	if _, err := rp.Frame(seed, 1); err == nil {
		t.Fatal("corruption of a reused page went unverified across the reopen")
	}
}

// TestQuarantineCycle: a hand-forged Prev cycle (valid digests) is
// caught by the walk's seen-set — quarantined, never an unbounded
// open-time loop. The chain must span multiple segments: a stale Prev
// on the head itself is legitimate residue of head advancement and is
// correctly ignored (the meta bounds the walk).
func TestQuarantineCycle(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v, Checksums: true})
	if err != nil {
		t.Fatal(err)
	}
	// A fragmented retirement wide enough for two segments (cap 145).
	var frag []node.UnitID
	for i := 0; i < 500; i++ {
		id, buf := p.AllocRun(1)
		buf[0] = 0x01
		frag = append(frag, id)
	}
	root, rb := p.AllocRun(1)
	rb[0] = 0x01
	if err := p.Commit(root); err != nil {
		t.Fatal(err)
	}
	p.Snapshot()
	var retire []node.UnitID
	for i := 1; i < len(frag); i += 2 {
		retire = append(retire, frag[i])
	}
	root2 := retireCommit(t, p, retire...)
	_ = root2
	if len(p.rpl) < 2 {
		t.Fatalf("fixture needs a multi-segment chain, got %d", len(p.rpl))
	}
	tail := node.UnitID(p.meta.RPLTail)
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	rv := v.reboot()
	// Point the tail's Prev at itself and restamp the page digest so
	// only the cycle guard can reject it.
	off := int64(tail) * 4096
	le.PutUint64(rv.durable[off+8:], uint64(tail))
	le.PutUint64(rv.durable[off+4096-8:], xxh3.Hash(rv.durable[off:off+4096-8]))
	copy(rv.volatile[off:off+4096], rv.durable[off:off+4096])
	rp, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: rv, Checksums: true})
	if err != nil {
		t.Fatalf("cycle must quarantine, not fail the open: %v", err)
	}
	defer rp.Close()
	if rp.Quarantined() == 0 {
		t.Fatal("cycle went uncounted")
	}
	// Still fully operational.
	id, buf := rp.AllocRun(1)
	buf[0] = 0x01
	if err := rp.Commit(id); err != nil {
		t.Fatal(err)
	}
}

// TestConservationLargeChurn is the multi-segment stress: hundreds of
// pages retired per commit force multi-segment emissions and large
// peels, with the exhaustive partition audit after every commit — the
// net for peel-accounting bugs at segment-capacity boundaries.
func TestConservationLargeChurn(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v, Checksums: true})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	live := map[node.UnitID]bool{}
	var liveOrder []node.UnitID
	for round := 0; round < 14; round++ {
		// Allocate a few hundred pages, retire a few hundred of the
		// oldest live ones — counts tuned around the 145-entry segment
		// capacity, crossing it in both directions.
		allocN := 180 + (round%3)*120 // 180, 300, 420
		var last node.UnitID
		for i := 0; i < allocN; i++ {
			id, buf := p.AllocRun(1)
			buf[0] = 0x01
			if !live[id] {
				liveOrder = append(liveOrder, id)
			}
			live[id] = true
			last = id
		}
		retireN := min(len(liveOrder)-1, 150+(round%4)*110) // up to 480
		var retire []node.UnitID
		kept := liveOrder[:0]
		for _, id := range liveOrder {
			if len(retire) < retireN && id != last && live[id] {
				retire = append(retire, id)
				delete(live, id)
				continue
			}
			if live[id] {
				kept = append(kept, id)
			}
		}
		liveOrder = append([]node.UnitID(nil), kept...)
		p.Retire(retire...)
		if err := p.Commit(last); err != nil {
			t.Fatal(err)
		}
		p.Snapshot()
		listed, segs := rplListed(t, p)
		for id := metaUnits; id < node.UnitID(p.meta.HighWater); id++ {
			n := 0
			for _, b := range []bool{live[id], listed[id], segs[id]} {
				if b {
					n++
				}
			}
			if n != 1 {
				t.Fatalf("round %d: page %d in %d sets (live=%v listed=%v seg=%v; hw=%d)",
					round, id, n, live[id], listed[id], segs[id], p.meta.HighWater)
			}
		}
	}
}

// TestConservationPeelBoundary sweeps entry counts across the segment
// capacity boundary with an adjacent free run in the pool — the shape
// where an unused-peel fold that coalesced adjacent peeled ids would
// shrink the entry count below the settled segment budget and lose the
// truncated peel pages. The partition audit closes the trap.
func TestConservationPeelBoundary(t *testing.T) {
	for retireN := 380; retireN <= 440; retireN += 4 {
		v := newMemVFS()
		p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v, Checksums: true})
		if err != nil {
			t.Fatal(err)
		}
		// An adjacent run destined for the pool.
		runFirst, runBuf := p.AllocRun(8)
		for i := 0; i < 8; i++ {
			runBuf[i*4096] = 0x01
		}
		// A fragmented field: 2*retireN pages, odds to be retired.
		frag := make([]node.UnitID, 0, 2*retireN)
		for i := 0; i < 2*retireN; i++ {
			id, buf := p.AllocRun(1)
			buf[0] = 0x01
			frag = append(frag, id)
		}
		root, rb := p.AllocRun(1)
		rb[0] = 0x01
		if err := p.Commit(root); err != nil {
			t.Fatal(err)
		}
		p.Snapshot()
		live := map[node.UnitID]bool{root: true}
		for i := 0; i < 8; i++ {
			live[runFirst+node.UnitID(i)] = true
		}
		for _, id := range frag {
			live[id] = true
		}
		// Retire the adjacent run: one log entry, a future pool run.
		var runIDs []node.UnitID
		for i := 0; i < 8; i++ {
			runIDs = append(runIDs, runFirst+node.UnitID(i))
			delete(live, runFirst+node.UnitID(i))
		}
		root2, rb2 := p.AllocRun(1)
		rb2[0] = 0x01
		p.Retire(runIDs...)
		p.Retire(root)
		delete(live, root)
		live[root2] = true
		if err := p.Commit(root2); err != nil {
			t.Fatal(err)
		}
		p.Snapshot()
		// Fragmented retirement at the swept count: odds only, so no
		// two retired ids are adjacent — one entry each.
		var retire []node.UnitID
		for i := 1; i < len(frag) && len(retire) < retireN; i += 2 {
			retire = append(retire, frag[i])
			delete(live, frag[i])
		}
		root3, rb3 := p.AllocRun(1)
		rb3[0] = 0x01
		p.Retire(retire...)
		p.Retire(root2)
		delete(live, root2)
		live[root3] = true
		if err := p.Commit(root3); err != nil {
			t.Fatal(err)
		}
		p.Snapshot()
		// One more churn commit so the pool actually pulls the run.
		root4, rb4 := p.AllocRun(1)
		rb4[0] = 0x01
		p.Retire(root3)
		delete(live, root3)
		live[root4] = true
		if err := p.Commit(root4); err != nil {
			t.Fatal(err)
		}
		p.Snapshot()
		listed, segs := rplListed(t, p)
		for id := metaUnits; id < node.UnitID(p.meta.HighWater); id++ {
			n := 0
			for _, b := range []bool{live[id], listed[id], segs[id]} {
				if b {
					n++
				}
			}
			if n != 1 {
				t.Fatalf("retireN %d: page %d in %d sets (live=%v listed=%v seg=%v)",
					retireN, id, n, live[id], listed[id], segs[id])
			}
		}
		p.Close()
	}
}

// TestQuarantineSeqOrder: chain-wide RetireSeq order is validated at
// load — a per-segment-valid chain whose seqs regress across a segment
// boundary quarantines (the pull paths' early stop at the first
// over-floor entry relies on chain-wide order).
func TestQuarantineSeqOrder(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v, Checksums: true})
	if err != nil {
		t.Fatal(err)
	}
	var frag []node.UnitID
	for i := 0; i < 500; i++ {
		id, buf := p.AllocRun(1)
		buf[0] = 0x01
		frag = append(frag, id)
	}
	root, rb := p.AllocRun(1)
	rb[0] = 0x01
	if err := p.Commit(root); err != nil {
		t.Fatal(err)
	}
	p.Snapshot()
	var retire []node.UnitID
	for i := 1; i < len(frag); i += 2 {
		retire = append(retire, frag[i])
	}
	retireCommit(t, p, retire...)
	if len(p.rpl) < 2 {
		t.Fatalf("fixture needs a multi-segment chain, got %d", len(p.rpl))
	}
	head := node.UnitID(p.meta.RPLHead)
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	rv := v.reboot()
	// Inflate the head segment's LAST entry seq far above the next
	// segment's first — internally still non-decreasing, chain-wide
	// broken — and restamp the digest.
	off := int64(head) * 4096
	cnt := int(le.Uint16(rv.durable[off+2:]))
	entOff := off + 16 + int64((cnt-1)*20)
	le.PutUint64(rv.durable[entOff:], 999)
	le.PutUint64(rv.durable[off+4096-8:], xxh3.Hash(rv.durable[off:off+4096-8]))
	copy(rv.volatile[off:off+4096], rv.durable[off:off+4096])
	rp, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: rv, Checksums: true})
	if err != nil {
		t.Fatalf("order violation must quarantine, not fail the open: %v", err)
	}
	defer rp.Close()
	if rp.Quarantined() == 0 {
		t.Fatal("cross-segment order violation went uncounted")
	}
}

// maintProbePager opens a pager and installs a synthetic reclamation
// geometry for probe tests: a fixed high water, a fixed reclaim floor
// (via the anchor; no snapshots pinned), and caller-chosen pool/log
// state. MaintTailFree and MaintCanAlloc read only this in-memory
// state, so the shapes need no I/O to construct.
func maintProbePager(t *testing.T) *Pager {
	t.Helper()
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: newMemVFS()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { p.Close() })
	p.highWater = 100
	p.meta.Seq = 100
	p.anchor = 50
	return p
}

// resetMaintProbe clears pool, log, and cursor between shapes.
func resetMaintProbe(p *Pager) {
	p.poolReset()
	p.rpl = nil
	p.cursorSeg, p.cursorEnt = 0, 0
	p.headSkip = 0
}

// TestMaintTailFree: the release-feasibility probe answers the
// question doRelease asks — the top segment-reserve-plus-one pages
// must ALL be reclaimable — across the shapes that distinguish it
// from weaker probes (a lone free tip; an above-floor listing; a
// listing older than the bounded scan window).
func TestMaintTailFree(t *testing.T) {
	p := maintProbePager(t)
	const floor = 50 // == p.anchor

	// A lone pooled tip page: churn frees one constantly; it can
	// never clear the reserve and must not report a free tail.
	resetMaintProbe(p)
	setPool(p, []freeRun{{first: 99, n: 1}})
	if p.MaintTailFree() {
		t.Fatal("lone pooled tip reported a free tail")
	}

	// The whole top reserve+1 pool-held: releasable.
	resetMaintProbe(p)
	setPool(p, []freeRun{{first: 91, n: 9}})
	if !p.MaintTailFree() {
		t.Fatal("pool-held tail not reported free")
	}

	// Split between the pool and a floor-eligible listing: still
	// releasable after a drain.
	resetMaintProbe(p)
	setPool(p, []freeRun{{first: 95, n: 5}})
	p.rpl = []rplSeg{{entries: []rplEntry{{seq: floor - 1, first: 91, count: 4}}}}
	if !p.MaintTailFree() {
		t.Fatal("pool+listing tail not reported free")
	}

	// The tail listed ABOVE the floor: not yet reclaimable — a drain
	// could not pull it and must be skipped.
	resetMaintProbe(p)
	p.rpl = []rplSeg{{entries: []rplEntry{{seq: floor + 10, first: 91, count: 9}}}}
	if p.MaintTailFree() {
		t.Fatal("above-floor listing reported reclaimable")
	}

	// The tail listed floor-eligible but older than the bounded scan
	// window: conservatively pinned (the periodic full drain, not the
	// probe, bootstraps that migration).
	resetMaintProbe(p)
	old := rplSeg{entries: []rplEntry{{seq: floor - 10, first: 91, count: 9}}}
	p.rpl = []rplSeg{
		old,
		{entries: []rplEntry{{seq: floor - 8, first: 10, count: 1}}},
		{entries: []rplEntry{{seq: floor - 7, first: 11, count: 1}}},
		{entries: []rplEntry{{seq: floor - 6, first: 12, count: 1}}},
		{entries: []rplEntry{{seq: floor - 5, first: 13, count: 1}}},
	}
	if p.MaintTailFree() {
		t.Fatal("listing beyond the scan window reported reclaimable")
	}

	// A file too small to hold the reserve never reports free,
	// whatever the pool holds.
	resetMaintProbe(p)
	// The reserve alone, with no free unit above it: below need
	// (need = segReserveUnits + 1).
	p.highWater = metaUnits + p.segReserveUnits()
	if p.MaintTailFree() {
		t.Fatal("undersized file reported a free tail")
	}
	p.highWater = 100
}

// TestMaintCanAllocBoundAware: the pre-flight's demand pull judges
// eligibility on the below-bound window, so an above-bound run pulled
// first must not satisfy the pull target and stall the item — the
// loop keeps pulling until the window serves or eligibility runs out.
func TestMaintCanAllocBoundAware(t *testing.T) {
	p := maintProbePager(t)
	const floor = 50
	p.SetMaintBound(20)
	defer p.ClearMaintPlacement()

	// Above-bound run listed first, below-bound run deeper in the log:
	// both floor-eligible. A pull that stops at "a run of n anywhere"
	// never reaches the second entry and reports a false cannot.
	resetMaintProbe(p)
	p.rpl = []rplSeg{{entries: []rplEntry{
		{seq: floor - 2, first: 80, count: 4},
		{seq: floor - 1, first: 10, count: 4},
	}}}
	if !p.MaintCanAlloc(4, 0, 1) {
		t.Fatal("below-bound run deeper in the log not surfaced")
	}

	// Exhaustion terminates: only an above-floor entry listed.
	resetMaintProbe(p)
	p.rpl = []rplSeg{{entries: []rplEntry{{seq: floor + 5, first: 10, count: 4}}}}
	if p.MaintCanAlloc(4, 0, 1) {
		t.Fatal("ineligible log served an allocation")
	}

	// extra is scattered-total on top of the contiguous run.
	resetMaintProbe(p)
	p.rpl = []rplSeg{{entries: []rplEntry{
		{seq: floor - 3, first: 10, count: 4},
		{seq: floor - 2, first: 16, count: 2},
	}}}
	if !p.MaintCanAlloc(4, 2, 1) {
		t.Fatal("run plus scattered extra not served")
	}
	resetMaintProbe(p)
	p.rpl = []rplSeg{{entries: []rplEntry{{seq: floor - 3, first: 10, count: 4}}}}
	if p.MaintCanAlloc(4, 2, 1) {
		t.Fatal("missing extra pages served anyway")
	}
}

// TestMaintCanAllocMultiUnitFrameSlots pins multi-unit ancestor reservation
// soundness (NodeSizeExp > 0): single-unit scraps must never satisfy a 4-unit
// ancestor shadow slot, and adjacent pulled RPL runs coalesce before slot counting.
func TestMaintCanAllocMultiUnitFrameSlots(t *testing.T) {
	p := maintProbePager(t)
	const floor = 50
	p.SetMaintBound(40)
	defer p.ClearMaintPlacement()

	// One 5-unit run + three 1-unit scraps (total 8 units) CANNOT host a 4-unit
	// item plus one 4-unit ancestor shadow!
	resetMaintProbe(p)
	p.rpl = []rplSeg{{entries: []rplEntry{
		{seq: floor - 4, first: 10, count: 5},
		{seq: floor - 3, first: 20, count: 1},
		{seq: floor - 2, first: 22, count: 1},
		{seq: floor - 1, first: 24, count: 1},
	}}}
	if p.MaintCanAlloc(4, 1, 4) {
		t.Fatal("5-unit run + three 1-unit scraps falsely admitted (n=4, reserveFrames=1, frameUnits=4)")
	}

	// Two adjacent 4-unit RPL entries [10,14) and [14,18) coalesce to [10,18) (8 units = 2 slots of 4)
	// and DO host (n=4, reserveFrames=1, frameUnits=4)!
	resetMaintProbe(p)
	p.rpl = []rplSeg{{entries: []rplEntry{
		{seq: floor - 2, first: 14, count: 4},
		{seq: floor - 1, first: 10, count: 4},
	}}}
	if !p.MaintCanAlloc(4, 1, 4) {
		t.Fatal("coalesced 8-unit run refused (n=4, reserveFrames=1, frameUnits=4)")
	}
}

// hintRecorder wraps a VFS with the hint capability, recording calls —
// the hints are advisory so no behavior can pin them; what MUST hold
// is the bound: Populate covers exactly the recovered high-water
// pages, never the whole MaxSize reservation (populating a 1 TiB
// mapping would attempt to fault far past EOF).
type hintRecorder struct {
	VFS
	populated  []int64
	colded     []int64
	prefetched []int64
}

func (h *hintRecorder) Populate(region []byte) error {
	h.populated = append(h.populated, int64(len(region)))
	return nil
}
func (h *hintRecorder) Cold(region []byte) error {
	h.colded = append(h.colded, int64(len(region)))
	return nil
}
func (h *hintRecorder) Prefetch(region []byte) error {
	h.prefetched = append(h.prefetched, int64(len(region)))
	return nil
}

func TestMapHintsBounds(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	// Grow the file a little past the fresh state.
	var last node.UnitID
	for i := 0; i < 20; i++ {
		id, buf := p.AllocRun(1)
		buf[0] = 0x02
		last = id
	}
	if err := p.Commit(last); err != nil {
		t.Fatal(err)
	}
	hw := p.highWater
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	rec := &hintRecorder{VFS: v.reboot()}
	rp, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: rec,
		Hints: MapHints{Populate: true, Cold: true}})
	if err != nil {
		t.Fatal(err)
	}
	if len(rec.populated) != 1 {
		t.Fatalf("populate called %d times, want 1", len(rec.populated))
	}
	want := int64(hw) * 4096
	if rec.populated[0] != want {
		t.Fatalf("populate size %d, want high-water bound %d", rec.populated[0], want)
	}
	if err := rp.Close(); err != nil {
		t.Fatal(err)
	}
	if len(rec.colded) != 1 || rec.colded[0] != want {
		t.Fatalf("cold calls %v, want one at %d", rec.colded, want)
	}
	// Opt-in is load-bearing: the zero-value MapHints must hint
	// nothing (Populate costs a whole-file read at open).
	off := &hintRecorder{VFS: v.reboot()}
	op, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: off})
	if err != nil {
		t.Fatal(err)
	}
	if err := op.Close(); err != nil {
		t.Fatal(err)
	}
	if len(off.populated) != 0 || len(off.colded) != 0 {
		t.Fatalf("zero-value hints made calls: populate %v cold %v", off.populated, off.colded)
	}
}

// TestOpenRejectsMaxSizeBelowFrontier: REQ-core-recovery's
// yield-or-fail — a MaxSize that cannot cover the recovered frontier
// fails Open with an error, while a MaxSize exactly at the frontier
// reopens fine (the write side pins the same boundary in
// TestCommitAtMaxSize). The refusal forecloses the "fault later"
// shape: without it, the first dereference of a page past the
// mapping bound — a hint's madvise slice or a reader's p.m[off:] —
// panicked instead of erroring.
func TestOpenRejectsMaxSizeBelowFrontier(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	var last node.UnitID
	for i := 0; i < 20; i++ {
		id, buf := p.AllocRun(1)
		buf[0] = 0x02
		last = id
	}
	if err := p.Commit(last); err != nil {
		t.Fatal(err)
	}
	exact := int64(p.highWater) * 4096
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	// Exactly at the frontier: supported, must reopen.
	rp, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: exact, VFS: v.reboot()})
	if err != nil {
		t.Fatalf("Open at exact frontier MaxSize %d: %v", exact, err)
	}
	if err := rp.Close(); err != nil {
		t.Fatal(err)
	}
	// One byte short: refused cleanly.
	if _, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: exact - 1, VFS: v.reboot()}); err == nil {
		t.Fatal("Open accepted a MaxSize below the recovered frontier")
	}
}

// TestPrefetchHintRuns: with the Prefetch hint on, a run at or above
// the advising floor advises exactly its region; runs below the floor
// (small values, key tails) never pay the syscall, and the zero-value
// hint set advises nothing.
func TestPrefetchHintRuns(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	first, _ := p.AllocRun(prefetchMinPages)
	small, _ := p.AllocRun(prefetchMinPages - 1)
	single, _ := p.AllocRun(1)
	if err := p.Commit(single); err != nil {
		t.Fatal(err)
	}
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	rec := &hintRecorder{VFS: v.reboot()}
	rp, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: rec,
		Hints: MapHints{Prefetch: true}})
	if err != nil {
		t.Fatal(err)
	}
	s := rp.Snapshot()
	if b := s.Run(first, prefetchMinPages); b == nil {
		t.Fatal("run read failed")
	}
	want := int64(prefetchMinPages) * 4096
	if len(rec.prefetched) != 1 || rec.prefetched[0] != want {
		t.Fatalf("prefetch calls %v, want one of %d", rec.prefetched, want)
	}
	if b := s.Run(small, prefetchMinPages-1); b == nil {
		t.Fatal("below-floor run read failed")
	}
	if b := s.Run(single, 1); b == nil {
		t.Fatal("single run read failed")
	}
	if len(rec.prefetched) != 1 {
		t.Fatalf("below-floor or single-page run advised: %v", rec.prefetched)
	}
	// Opt-in is load-bearing: the zero-value hint set advises nothing
	// even when the VFS has the capability.
	if err := rp.Close(); err != nil {
		t.Fatal(err)
	}
	off := &hintRecorder{VFS: v.reboot()}
	op, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: off})
	if err != nil {
		t.Fatal(err)
	}
	defer op.Close()
	if b := op.Snapshot().Run(first, prefetchMinPages); b == nil {
		t.Fatal("run read failed")
	}
	if len(off.prefetched) != 0 {
		t.Fatalf("zero-value hints advised: %v", off.prefetched)
	}
}

// TestListedPagesSurface: the reclaim-backlog mirror across its three
// stated limbs. (a) Reopen: a database whose log carries a real
// backlog reports it BEFORE any commit — the recovery-time
// admission-control read. (b) A published state with a PARTIALLY
// consumed head segment (headSkip > 0) sums correctly — the
// large-log regime the signal exists for; the test asserts the
// regime is actually reached so the coverage cannot silently lapse.
func TestListedPagesSurface(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	// Enough separate entries to span MULTIPLE segments (~145 entries
	// per 4KiB segment): the partial-consumption limb below needs the
	// head to not be the open tail, whose replacement carries entries
	// and resets the skip.
	// Non-adjacent pages so the runs cannot coalesce: every other
	// allocated page is retired.
	var seeds []node.UnitID
	for i := 0; i < 480; i++ {
		id := retireCommit(t, p)
		if i%2 == 0 {
			seeds = append(seeds, id)
		}
	}
	retireCommit(t, p, seeds...)
	if len(p.rpl) < 2 {
		t.Fatalf("fixture: %d segments, want multi-segment chain", len(p.rpl))
	}
	if p.ListedUnits() == 0 {
		t.Fatal("fixture: no backlog listed")
	}
	wantListed, _ := rplListed(t, p)
	if got := p.ListedUnits(); got != uint64(len(wantListed)) {
		t.Fatalf("ListedUnits %d, walked chain lists %d", got, len(wantListed))
	}
	// (a) reopen: the backlog survives and reports before any commit.
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	rp, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v.reboot()})
	if err != nil {
		t.Fatal(err)
	}
	defer rp.Close()
	reListed, _ := rplListed(t, rp)
	if len(reListed) == 0 {
		t.Fatal("fixture: reopened chain empty")
	}
	if got := rp.ListedUnits(); got != uint64(len(reListed)) {
		t.Fatalf("reopened ListedUnits %d, walked chain lists %d", got, len(reListed))
	}
	// (b) partial head consumption at a published state: pull a few
	// entries (small allocations) and commit; drive until the durable
	// skip is nonzero, then re-check the sum.
	sawSkip := false
	for i := 0; i < 20 && !sawSkip; i++ {
		id, buf := rp.AllocRun(1)
		buf[0] = 0x01
		rp.Retire(id - 1)
		if err := rp.Commit(id); err != nil {
			t.Fatal(err)
		}
		rp.Snapshot()
		if rp.headSkip > 0 {
			sawSkip = true
			l, _ := rplListed(t, rp)
			if got := rp.ListedUnits(); got != uint64(len(l)) {
				t.Fatalf("headSkip=%d: ListedUnits %d, walked chain lists %d", rp.headSkip, got, len(l))
			}
		}
	}
	if !sawSkip {
		t.Fatal("fixture never reached a published headSkip > 0 — the partial-head limb is unexercised")
	}
}

// TestRPLReachBatchCursor: the sweep's accounting walk from the BATCH
// cursor, with a whole head segment consumed mid-batch (cursorSeg >
// 0) — the regime where the walk's cursor origin differs from the
// durable one. The listed set must equal the chain walked from the
// batch cursor plus the pool.
func TestRPLReachBatchCursor(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	var seeds []node.UnitID
	for i := 0; i < 480; i++ {
		id := retireCommit(t, p)
		if i%2 == 0 {
			seeds = append(seeds, id)
		}
	}
	retireCommit(t, p, seeds...)
	if len(p.rpl) < 2 {
		t.Fatalf("fixture: %d segments", len(p.rpl))
	}
	headEntries := len(p.rpl[0].entries) - p.headSkip
	// Consume past the whole head segment inside one batch.
	for i := 0; i < headEntries+3; i++ {
		id, buf := p.AllocRun(1)
		buf[0] = 0x01
		_ = id
	}
	if p.cursorSeg == 0 {
		t.Fatalf("fixture: batch cursor still in the head segment (ent %d of %d)", p.cursorEnt, len(p.rpl[0].entries))
	}
	got := map[node.UnitID]int{}
	p.RPLReach(func(first node.UnitID, count int) {
		for i := 0; i < count; i++ {
			got[first+node.UnitID(i)]++
		}
	})
	want := map[node.UnitID]int{}
	for _, seg := range p.rpl {
		want[seg.id]++
	}
	for si := p.cursorSeg; si < len(p.rpl); si++ {
		start := 0
		if si == p.cursorSeg {
			start = p.cursorEnt
		}
		for _, e := range p.rpl[si].entries[start:] {
			for i := uint32(0); i < e.count; i++ {
				want[e.first+node.UnitID(i)]++
			}
		}
	}
	for _, r := range p.freePool {
		for i := 0; i < r.n; i++ {
			want[r.first+node.UnitID(i)]++
		}
	}
	if len(got) != len(want) {
		t.Fatalf("RPLReach listed %d pages, walk says %d", len(got), len(want))
	}
	for id, n := range want {
		if got[id] != n {
			t.Fatalf("page %d: RPLReach %d, walk %d", id, got[id], n)
		}
	}
	if err := p.Commit(node.UnitID(2)); err != nil { // publish to keep accounting whole
		t.Fatal(err)
	}
}

// TestWrittenBytesAccounting: the write-amplification numerator is
// EXACT — it equals memVFS's own byte tally of every Pwrite plus the
// window pages' mapped bytes. Plain (slab) and windowed variants; an
// over- or under-count of any write class fails the equality.
func TestWrittenBytesAccounting(t *testing.T) {
	for _, noWin := range []bool{true, false} {
		name := "windowed"
		if noWin {
			name = "slab"
		}
		t.Run(name, func(t *testing.T) {
			v := newMemVFS()
			v.noWindows = noWin
			p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v})
			if err != nil {
				t.Fatal(err)
			}
			defer p.Close()
			winPages := 0
			for round := 0; round < 6; round++ {
				var last node.UnitID
				for i := 0; i < 4+round; i++ {
					id, buf := p.AllocRun(1)
					buf[0] = 0x01
					last = id
				}
				if !noWin {
					// A windowed run: bytes land through the mapping.
					if first, wbuf, ok := p.AllocWindowRun(3); ok {
						for i := range wbuf {
							wbuf[i] = 0x02
						}
						winPages += 3
						last = first
					}
				}
				if err := p.Commit(last); err != nil {
					t.Fatal(err)
				}
				p.Snapshot()
			}
			want := uint64(v.pwrote) + uint64(winPages)*4096
			if got := p.WrittenBytes(); got != want {
				t.Fatalf("WrittenBytes %d, oracle %d (pwrote %d + %d window pages)", got, want, v.pwrote, winPages)
			}
			if winPages == 0 && !noWin {
				t.Fatal("windowed variant opened no windows")
			}
		})
	}
}

// setPool installs a fabricated free pool the way production code
// would: through the maintained invariant metadata (unsorted until
// the next normalization, conservative max-run).
func setPool(p *Pager, runs []freeRun) {
	p.freePool = append(p.freePool[:0:0], runs...)
	p.poolLo, p.poolSorted, p.poolDirtyN, p.poolDeadN = 0, false, 1, 0
	p.poolMaxRun = 0
	for _, r := range runs {
		if r.n > p.poolMaxRun {
			p.poolMaxRun = r.n
		}
	}
}

// TestQuarantineForeignTypePublishesTruncation pins two clauses of the
// quarantine contract: the recovery walk validates a segment's type
// byte (a foreign type quarantines the segment and everything older,
// never fails the open), and the next commit publishes the truncated
// chain — a reopen after that commit finds a clean chain and
// quarantines nothing.
func TestQuarantineForeignTypePublishesTruncation(t *testing.T) {
	v := newMemVFS()
	// Checksums off: the type byte is then the sole check that can
	// reject the relabelled segment, so the pin isolates it.
	opts := Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v}
	p, err := openOrCreate("", opts)
	if err != nil {
		t.Fatal(err)
	}
	var seeds []node.UnitID
	for i := 0; i < 3; i++ {
		seeds = append(seeds, retireCommit(t, p))
	}
	retireCommit(t, p, seeds...)
	tail := node.UnitID(p.meta.RPLTail)
	if tail == 0 {
		t.Fatal("no RPL tail after retiring commits")
	}
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	// Relabel the tail segment's type byte.
	rv := v.reboot()
	rv.corrupt(int64(tail) * 4096)
	rp, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: rv})
	if err != nil {
		t.Fatalf("a foreign segment type must not fail the open: %v", err)
	}
	if got := rp.Quarantined(); got != 1 {
		t.Fatalf("quarantined %d truncations, want 1", got)
	}
	// The next commit publishes the truncated chain.
	id, buf := rp.AllocRun(1)
	buf[0] = 0x01
	if err := rp.Commit(id); err != nil {
		t.Fatal(err)
	}
	if err := rp.Close(); err != nil {
		t.Fatal(err)
	}
	rv2 := rv.reboot()
	rp2, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: rv2})
	if err != nil {
		t.Fatal(err)
	}
	defer rp2.Close()
	if got := rp2.Quarantined(); got != 0 {
		t.Fatalf("the published chain still quarantines %d truncations after reopen", got)
	}
	if node.UnitID(rp2.meta.RPLTail) == tail {
		t.Fatal("the published chain still names the quarantined segment as its tail")
	}
}

// TestQuarantineEntryOrderWithinSegment pins the entry-order check
// inside one segment: entries carry ascending retire seqs, and a
// segment whose later entry names an earlier seq is invalid — the
// chain truncates there and the open succeeds (checksums off, so the
// order check is the sole detector).
func TestQuarantineEntryOrderWithinSegment(t *testing.T) {
	v := newMemVFS()
	opts := Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v}
	p, err := openOrCreate("", opts)
	if err != nil {
		t.Fatal(err)
	}
	// Retire the seeds one per commit so the segment holds several
	// entries with distinct retire seqs.
	var seeds []node.UnitID
	for i := 0; i < 4; i++ {
		seeds = append(seeds, retireCommit(t, p))
	}
	for _, s := range seeds {
		retireCommit(t, p, s)
	}
	tail := node.UnitID(p.meta.RPLTail)
	if tail == 0 {
		t.Fatal("no RPL tail after retiring commits")
	}
	seg := p.Run(tail, 1)
	if cnt := int(le.Uint16(seg[2:])); cnt < 2 {
		t.Fatalf("fixture: tail segment holds %d entries, want at least 2", cnt)
	}
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	rv := v.reboot()
	// Entry 1's RetireSeq set below entry 0's.
	base := int64(tail)*4096 + rplHeaderSize
	seq0 := le.Uint64(rv.durable[base : base+8])
	le.PutUint64(rv.durable[base+rplEntrySize:], seq0-1)
	le.PutUint64(rv.volatile[base+rplEntrySize:], seq0-1)
	rp, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: rv})
	if err != nil {
		t.Fatalf("an out-of-order segment must not fail the open: %v", err)
	}
	defer rp.Close()
	if got := rp.Quarantined(); got != 1 {
		t.Fatalf("quarantined %d truncations, want 1", got)
	}
}

// TestReclaimMetricsConsistency pins the Metrics() observability
// surface: between batches the filtered backlog equals the published
// stat (one definition of "listed"), the raw chain count bounds it from
// above, and the work counters are monotone with serving activity
// accounted.
func TestReclaimMetricsConsistency(t *testing.T) {
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: newMemVFS()})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	var prev ReclaimMetrics
	var prevPrev node.UnitID
	for i := 0; i < 40; i++ {
		id, b := p.AllocRun(1)
		b[0] = 0x01
		if prevPrev != 0 {
			p.Retire(prevPrev)
		}
		prevPrev = id
		if err := p.Commit(id); err != nil {
			t.Fatal(err)
		}
		m := p.Metrics()
		if m.ListedUnits != int(p.ListedUnits()) {
			t.Fatalf("batch %d: Metrics.ListedUnits %d != published backlog %d — two definitions of listed", i, m.ListedUnits, p.ListedUnits())
		}
		if m.ChainEntries < m.ListedEntries || m.ChainUnits < m.ListedUnits {
			t.Fatalf("batch %d: raw chain (%d/%d) below the filtered backlog (%d/%d)", i, m.ChainEntries, m.ChainUnits, m.ListedEntries, m.ListedUnits)
		}
		if m.Pulls < prev.Pulls || m.BlockedMoves < prev.BlockedMoves || m.FrontierAllocs < prev.FrontierAllocs || m.PoolServes < prev.PoolServes {
			t.Fatalf("batch %d: a work counter went backwards", i)
		}
		prev = m
	}
	if prev.PoolServes == 0 && prev.FrontierAllocs == 0 {
		t.Fatal("no demand was served at all: the fixture exercised nothing")
	}

	// Suppress one listed entry white-box (as a targeted take would;
	// nothing commits after) and verify the two definitions diverge:
	// Listed* filters suppression, Chain* does not.
	var victim rplEntry
	p.walkListed(p.cursorSeg, p.cursorEnt, func(e rplEntry) {
		if victim.count == 0 {
			victim = e
		}
	})
	if victim.count == 0 {
		t.Fatal("fixture: nothing listed to suppress")
	}
	p.consumedMk[victim.key()] = struct{}{}
	m := p.Metrics()
	if m.ChainUnits <= m.ListedUnits {
		t.Fatalf("suppressed entry: chain %d units must strictly exceed listed %d — the raw and filtered walks are not distinct", m.ChainUnits, m.ListedUnits)
	}
	if want := int(sumListedNow(p)); m.ListedUnits != want {
		t.Fatalf("filtered walk %d units, canonical filtered walk says %d", m.ListedUnits, want)
	}
}

// sumListedNow re-derives the filtered backlog from the in-memory
// cursor — the test-side twin of the canonical walk, for probes taken
// after white-box suppression (the published stat refreshes only at
// publish).
func sumListedNow(p *Pager) uint64 {
	var n uint64
	p.walkListed(p.cursorSeg, p.cursorEnt, func(e rplEntry) { n += uint64(e.count) })
	return n
}

func TestPrepareCommitPeelAndReleaseReportEpoch2UnderSavepoint(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v, Checksums: true})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	keep, keepBuf := p.AllocRun(1)
	keepBuf[0] = 0x01
	var lowSeeds []node.UnitID
	for i := 0; i < 4; i++ {
		id, b := p.AllocRun(1)
		b[0] = 0x01
		lowSeeds = append(lowSeeds, id)
	}
	if err := p.Commit(keep); err != nil {
		t.Fatal(err)
	}
	p.Snapshot()

	// Retire lowSeeds so subsequent RPL segment storage peels low unit IDs instead of growing highWater.
	p.Retire(lowSeeds...)
	if err := p.Commit(keep); err != nil {
		t.Fatal(err)
	}
	p.Snapshot()

	// Allocate tailUnits at the top of the file in commit 3, then retire them in commit 4
	// (whose RPL segment peels from lowSeeds, leaving tailUnits covering the top of committedHW).
	var tailUnits []node.UnitID
	for i := 0; i < 24; i++ {
		id, b := p.AllocRun(1)
		b[0] = 0x01
		tailUnits = append(tailUnits, id)
	}
	if err := p.Commit(keep); err != nil {
		t.Fatal(err)
	}
	p.Snapshot()

	p.Retire(tailUnits...)
	if err := p.Commit(keep); err != nil {
		t.Fatal(err)
	}
	p.Snapshot()
	committedHW := node.UnitID(p.Meta().HighWater)

	// Open a batch with an active savepoint (savedAllocLen > 0, frozen == committedHW):
	// c0ID reuses one low unit from lowSeeds, then preSP captures the pre-prepareCommit state.
	c0ID, c0Buf := p.AllocRun(1)
	c0Buf[0] = 0x01
	reusedBeforePrepare := p.ReusedUnits()
	var preSP Savepoint
	p.SaveInto(&preSP)
	if got := p.MaxAllocEpoch(c0ID, 1); got != 1 {
		t.Fatalf("expected c0ID=%d frozen at epoch 1, got %d", c0ID, got)
	}

	// Pull all remaining listed entries into freePool so ArmRelease sees the contiguous tail.
	for p.pullOne() == pulled {
	}
	p.Retire(keep)
	p.ArmRelease()
	p.prepareCommit()

	if p.ReusedUnits() != reusedBeforePrepare {
		t.Fatalf("prepareCommit segment peel changed ReusedUnits from %d to %d", reusedBeforePrepare, p.ReusedUnits())
	}
	peeledTail := node.UnitID(p.pendingRPL.tail)
	if peeledTail == 0 || peeledTail >= p.frozen {
		t.Fatalf("expected peeled RPL tail below frozen=%d, got %d", p.frozen, peeledTail)
	}
	if got := p.MaxAllocEpoch(peeledTail, 1); got != 2 {
		t.Fatalf("peeled RPL segment %d MaxAllocEpoch = %d under active savepoint, want 2", peeledTail, got)
	}
	if bad, ok := p.FirstAllocEpochAbove([]node.UnitID{c0ID, peeledTail}, 1, 1); !ok || bad != peeledTail {
		t.Fatalf("FirstAllocEpochAbove([c0, peeled=%d], max=1) = (%d, %v), want (%d, true)", peeledTail, bad, ok, peeledTail)
	}

	cHW := p.committedReadableHW()
	if cHW >= committedHW {
		t.Fatalf("expected prepareCommit doRelease to lower committedReadableHW below %d, got %d", committedHW, cHW)
	}
	releasedID := cHW

	checkReleasedInvariants := func(label string, target node.UnitID) {
		t.Helper()
		if got := p.MaxAllocEpoch(target, 1); got != 2 {
			t.Fatalf("%s: released unit %d MaxAllocEpoch = %d, want 2", label, target, got)
		}
		if bad, ok := p.FirstAllocEpochAbove([]node.UnitID{c0ID, target}, 1, 1); !ok || bad != target {
			t.Fatalf("%s: FirstAllocEpochAbove([c0, released=%d], max=1) = (%d, %v), want (%d, true)", label, target, bad, ok, target)
		}
		if bad, ok := p.FirstAllocEpochAbove([]node.UnitID{peeledTail, target}, 1, 1); !ok || bad != peeledTail {
			t.Fatalf("%s: FirstAllocEpochAbove([peeled=%d, released=%d], max=1) = (%d, %v), want (%d, true)", label, peeledTail, target, bad, ok, peeledTail)
		}
		if p.Readable(target, 1) || p.Run(target, 1) != nil || p.rawRun(target, 1) != nil {
			t.Fatalf("%s: expected released unit %d to be unreadable", label, target)
		}
		if _, ferr := p.Frame(target, 1); !errors.Is(ferr, node.ErrCorrupt) {
			t.Fatalf("%s: Frame(released=%d) err = %v, want node.ErrCorrupt", label, target, ferr)
		}
		if _, _, terr := p.FrameTrackVerified(target, 1); !errors.Is(terr, node.ErrCorrupt) {
			t.Fatalf("%s: FrameTrackVerified(released=%d) err = %v, want node.ErrCorrupt", label, target, terr)
		}
		if _, jerr := p.ReadJudged(nil, target, 1); !errors.Is(jerr, node.ErrCorrupt) {
			t.Fatalf("%s: ReadJudged(released=%d) err = %v, want node.ErrCorrupt", label, target, jerr)
		}
		var fakeHB [UnitSize]byte
		if _, eerr := p.ExtentBody(target, fakeHB[:], 16); !errors.Is(eerr, node.ErrCorrupt) {
			t.Fatalf("%s: ExtentBody(released=%d) err = %v, want node.ErrCorrupt", label, target, eerr)
		}
		if _, ejerr := p.ExtentBodyJudged(nil, target, fakeHB[:], 16); !errors.Is(ejerr, node.ErrCorrupt) {
			t.Fatalf("%s: ExtentBodyJudged(released=%d) err = %v, want node.ErrCorrupt", label, target, ejerr)
		}
		if _, _, serr := p.Shadow(target, 1); !errors.Is(serr, node.ErrCorrupt) {
			t.Fatalf("%s: Shadow(released=%d) err = %v, want node.ErrCorrupt", label, target, serr)
		}
		// Zero-dirty Shard created after release must also report Epoch 2 and unreadable on released units.
		sh := p.NewShard()
		if sh.committedHW != cHW {
			t.Fatalf("%s: Shard.committedHW = %d, want %d", label, sh.committedHW, cHW)
		}
		if got := sh.MaxAllocEpoch(target, 1); got != 2 {
			t.Fatalf("%s: Shard.MaxAllocEpoch(released=%d) = %d, want 2", label, target, got)
		}
		if bad, ok := sh.FirstAllocEpochAbove([]node.UnitID{target}, 1, 1); !ok || bad != target {
			t.Fatalf("%s: Shard.FirstAllocEpochAbove(released=%d) = (%d, %v), want (%d, true)", label, target, bad, ok, target)
		}
		if sh.Readable(target, 1) || sh.Run(target, 1) != nil {
			t.Fatalf("%s: Shard left released unit %d readable", label, target)
		}
		if _, sferr := sh.Frame(target, 1); !errors.Is(sferr, node.ErrCorrupt) {
			t.Fatalf("%s: Shard.Frame(released=%d) = %v, want node.ErrCorrupt", label, target, sferr)
		}
	}

	checkReleasedInvariants("post-prepare", releasedID)

	// Simulate post-doRelease frontier growth (e.g. composeRPL allocFresh or rolled-back shard allocations
	// raising p.highWater above stagedShrink/UnitSize while non-dirty excised units remain in [cHW, committedHW)):
	// stagedShrink MUST still clamp committedReadableHW() to cHW!
	savedHW := p.highWater
	p.highWater = committedHW + 2
	if got := p.committedReadableHW(); got != cHW {
		p.highWater = savedHW
		t.Fatalf("stagedShrink failed to clamp committedReadableHW when highWater grew: got %d, want %d", got, cHW)
	}
	checkReleasedInvariants("stagedShrink-clamp", committedHW-1)
	p.highWater = savedHW

	if got := p.MaxAllocEpoch(committedHW+10, 1); got != 0 {
		t.Fatalf("out-of-bounds MaxAllocEpoch(%d) = %d, want 0", committedHW+10, got)
	}
	if bad, ok := p.FirstAllocEpochAbove([]node.UnitID{committedHW + 10}, 1, 1); ok {
		t.Fatalf("out-of-bounds FirstAllocEpochAbove(%d) = (%d, true), want (0, false)", committedHW+10, bad)
	}

	// Enforce terminal post-prepareCommit invariant: mutations and SaveInto must panic while hasPendingRPL is set.
	mustPanicAfterPrepare := func(name string, fn func()) {
		t.Helper()
		defer func() {
			r := recover()
			if r == nil || !strings.Contains(fmt.Sprint(r), "after prepareCommit") {
				t.Fatalf("%s: recover() = %v, want panic containing 'after prepareCommit'", name, r)
			}
		}()
		fn()
	}
	mustPanicAfterPrepare("SaveInto", func() {
		var sp2 Savepoint
		p.SaveInto(&sp2)
	})
	mustPanicAfterPrepare("AllocRun", func() { p.AllocRun(1) })
	mustPanicAfterPrepare("AllocFrames", func() { p.AllocFrames(1, 1) })
	mustPanicAfterPrepare("AllocWindowRun", func() { p.AllocWindowRun(1) })
	mustPanicAfterPrepare("Shadow", func() { _, _, _ = p.Shadow(keep, 1) })
	mustPanicAfterPrepare("Retire", func() { p.Retire(keep) })
	mustPanicAfterPrepare("RetireRun", func() { p.RetireRun(keep, 1) })
	mustPanicAfterPrepare("ArmRelease", func() { p.ArmRelease() })
	mustPanicAfterPrepare("MaintDrainLog", func() { p.MaintDrainLog() })
	mustPanicAfterPrepare("MarkLeak", func() { p.MarkLeak() })
	mustPanicAfterPrepare("SettleLeak", func() { p.SettleLeak() })
	mustPanicAfterPrepare("PoolDrainRegion", func() { p.PoolDrainRegion(metaUnits, committedHW) })
	mustPanicAfterPrepare("MarkPacked", func() { p.MarkPacked(metaUnits, metaUnits+4) })
	mustPanicAfterPrepare("MaintCanAlloc", func() { p.MaintCanAlloc(1, 0, 1) })
	emptyShard := p.NewShard()
	mustPanicAfterPrepare("Shard.AllocRun", func() { emptyShard.AllocRun(1) })
	mustPanicAfterPrepare("Shard.AllocFrames", func() { emptyShard.AllocFrames(1, 1) })
	mustPanicAfterPrepare("Shard.Shadow", func() { _, _, _ = emptyShard.Shadow(keep, 1) })
	mustPanicAfterPrepare("Shard.Retire", func() { emptyShard.Retire(keep) })
	mustPanicAfterPrepare("Shard.RetireRun", func() { emptyShard.RetireRun(keep, 1) })
	mustPanicAfterPrepare("Shard.SaveInto", func() {
		var ssp ShardSavepoint
		emptyShard.SaveInto(&ssp)
	})
	mustPanicAfterPrepare("Fold", func() { p.Fold(emptyShard) })

	// 1. RollbackTo(preSP) must unwind prepareCommit's segment peel, stagedShrink, and hasPendingRPL,
	// keeping c0ID alive in the batch!
	p.RollbackTo(preSP)
	if p.hasPendingRPL || p.ReleaseOwed() || p.ReleaseOwedAtomic() {
		t.Fatalf("RollbackTo failed to clear prepared state: pendingRPL=%v releaseOwed=%v", p.hasPendingRPL, p.ReleaseOwed())
	}
	if p.highWater != committedHW || p.MaxAllocEpoch(releasedID, 1) != 0 || !p.Readable(releasedID, 1) {
		t.Fatalf("RollbackTo failed to restore released unit %d: hw=%d (want %d) epoch=%d readable=%v",
			releasedID, p.highWater, committedHW, p.MaxAllocEpoch(releasedID, 1), p.Readable(releasedID, 1))
	}
	if got := p.MaxAllocEpoch(c0ID, 1); got != 2 || p.Writable(c0ID, 1) == nil {
		t.Fatalf("RollbackTo(preSP) failed to unfreeze c0ID=%d back to Epoch 2: epoch=%d writable=%v",
			c0ID, got, p.Writable(c0ID, 1) != nil)
	}

	// 2. Re-prepare and verify Abort unwinds everything back to clean committed state
	// without leaving p.allocMu wedged after Shard panic recoveries.
	for p.pullOne() == pulled {
	}
	p.Retire(keep)
	p.ArmRelease()
	p.prepareCommit()
	if !p.hasPendingRPL || !p.ReleaseOwed() {
		t.Fatalf("re-prepare did not arm pendingRPL/releaseOwed")
	}
	p.Abort()
	if p.hasPendingRPL || p.ReleaseOwed() || p.highWater != committedHW || p.MaxAllocEpoch(releasedID, 1) != 0 || !p.Readable(releasedID, 1) {
		t.Fatalf("Abort failed to unwind prepareCommit: pending=%v owed=%v hw=%d (want %d) epoch=%d readable=%v",
			p.hasPendingRPL, p.ReleaseOwed(), p.highWater, committedHW, p.MaxAllocEpoch(releasedID, 1), p.Readable(releasedID, 1))
	}
	freshShard := p.NewShard()
	shID, shBuf := freshShard.AllocRun(1)
	shBuf[0] = 0x01
	p.Fold(freshShard)
	if p.Writable(shID, 1) == nil {
		t.Fatalf("expected post-Abort Shard.AllocRun unit %d to be batch-writable", shID)
	}
	p.Abort()

	// 3. If prepareCommit runs without ArmRelease (leaving free tail runs in freePool),
	// ArmRelease panics, and a retried prepareCommit is a strict no-op (never running
	// doRelease or recomposing pendingRPL over already-peeled segments).
	for p.pullOne() == pulled {
	}
	p.Retire(keep)
	p.prepareCommit()
	if !p.hasPendingRPL || p.highWater != committedHW || p.stagedShrink != 0 {
		t.Fatalf("unarmed prepareCommit unexpected state: pending=%v hw=%d (want %d) stagedShrink=%d",
			p.hasPendingRPL, p.highWater, committedHW, p.stagedShrink)
	}
	mustPanicAfterPrepare("ArmRelease-unarmed", func() { p.ArmRelease() })
	if p.releaseArmed {
		t.Fatal("ArmRelease mutated releaseArmed before panicking")
	}
	hwBefore := p.highWater
	shrinkBefore := p.stagedShrink
	rplBefore := p.pendingRPL
	allocsBefore := len(p.batchAllocs)
	p.prepareCommit()
	if p.highWater != hwBefore || p.stagedShrink != shrinkBefore ||
		p.pendingRPL.head != rplBefore.head || p.pendingRPL.tail != rplBefore.tail ||
		p.pendingRPL.headSkip != rplBefore.headSkip || len(p.batchAllocs) != allocsBefore {
		t.Fatalf("second prepareCommit mutated prepared state: hw=%d/%d shrink=%d/%d tail=%d/%d allocs=%d/%d",
			p.highWater, hwBefore, p.stagedShrink, shrinkBefore,
			p.pendingRPL.tail, rplBefore.tail, len(p.batchAllocs), allocsBefore)
	}
	// Whitebox retry check: even if releaseArmed were true on a retried prepareCommit,
	// p.hasPendingRPL short-circuits at the top of prepareCommit before doRelease.
	p.releaseArmed = true
	p.prepareCommit()
	if p.highWater != hwBefore || p.stagedShrink != shrinkBefore ||
		p.pendingRPL.tail != rplBefore.tail || len(p.batchAllocs) != allocsBefore {
		t.Fatalf("retried prepareCommit ran doRelease over composed pendingRPL: hw=%d/%d shrink=%d/%d",
			p.highWater, hwBefore, p.stagedShrink, shrinkBefore)
	}
	p.Abort()
}
