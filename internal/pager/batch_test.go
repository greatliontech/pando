package pager

import (
	"bytes"
	"errors"
	"io/fs"
	"path/filepath"
	"testing"

	"github.com/greatliontech/pando/internal/node"
)

func openMem(t *testing.T, opt Options) (*Pager, *memVFS) {
	t.Helper()
	v := newMemVFS()
	opt.VFS = v
	if opt.MaxSize == 0 {
		opt.MaxSize = 1 << 24 // memVFS capacity
	}
	p, err := openOrCreate("mem", opt)
	if err != nil {
		t.Fatal(err)
	}
	return p, v
}

// TestRetireBatchScoped: the retire accumulator is batch state — commit
// consumes it, abort discards it, savepoint rollback truncates it. A
// sticky retire would hand reclamation pages the durable state still
// references.
func TestRetireBatchScoped(t *testing.T) {
	p, _ := openMem(t, Options{poisonRecycled: true})
	id, _ := p.AllocRun(1)
	p.Retire(7, 8)
	sp := p.Save()
	p.Retire(9)
	if got := len(p.Retired()); got != 3 {
		t.Fatalf("retired %d, want 3", got)
	}
	p.RollbackTo(sp)
	if got := len(p.Retired()); got != 2 {
		t.Fatalf("after rollback: retired %d, want 2", got)
	}
	if err := p.Commit(id); err != nil {
		t.Fatal(err)
	}
	if got := len(p.Retired()); got != 0 {
		t.Fatalf("after commit: retired %d, want 0", got)
	}
	p.Retire(11)
	p.Abort()
	if got := len(p.Retired()); got != 0 {
		t.Fatalf("after abort: retired %d, want 0", got)
	}
}

// TestSavepointRollback: pages allocated after a savepoint vanish on
// rollback — unreadable, not writable, allocation frontier rewound —
// while pre-savepoint batch pages freeze (shadow-only) and survive.
func TestSavepointRollback(t *testing.T) {
	p, _ := openMem(t, Options{poisonRecycled: true})
	pre, preBuf := p.AllocRun(1)
	preBuf[0] = 0x11
	sp := p.Save()
	if p.Writable(pre, 1) != nil {
		t.Fatal("pre-savepoint page still writable after Save — the freeze is what makes rollback structural")
	}
	post, postBuf := p.AllocRun(1)
	postBuf[0] = 0x22
	if p.Writable(post, 1) == nil {
		t.Fatal("post-savepoint page not writable")
	}
	p.RollbackTo(sp)
	if p.Run(post, 1) != nil {
		t.Fatalf("rolled-back page %d still readable", post)
	}
	if got := p.Run(pre, 1); got == nil || got[0] != 0x11 {
		t.Fatalf("pre-savepoint page lost: %v", got)
	}
	if p.Writable(pre, 1) == nil {
		t.Fatal("pre-savepoint page not writable again after rollback restored the frontier")
	}
	// The next allocation reuses the rolled-back id range.
	again, _ := p.AllocRun(1)
	if again != post {
		t.Fatalf("allocation frontier not rewound: got %d want %d", again, post)
	}
}

// TestExtentFollowersUnstamped: commit must not write trailing page
// digests into overflow follower pages — their last 8 bytes are extent
// content. This is the regression net for the digest-stamp loop.
func TestExtentFollowersUnstamped(t *testing.T) {
	p, _ := openMem(t, Options{poisonRecycled: true, Checksums: true})
	// Content exactly two follower pages, every byte 0x5A — including
	// the followers' trailing 8 bytes.
	content := bytes.Repeat([]byte{0x5a}, 2*p.UnitSize())
	head, headBuf, buf := p.AllocExtent(uint64(len(content)))
	for i := range headBuf {
		headBuf[i] = 0
	}
	headBuf[0] = 0x06
	copy(buf, content)
	if err := p.Commit(head); err != nil {
		t.Fatal(err)
	}
	got := p.Run(head+1, 2)
	if got == nil {
		t.Fatal("committed run unreadable")
	}
	if !bytes.Equal(got, content) {
		for i := range got {
			if got[i] != content[i] {
				t.Fatalf("extent content differs first at byte %d (page %d, offset %d): %#x",
					i, int(head)+1+i/p.UnitSize(), i%p.UnitSize(), got[i])
			}
		}
	}
	// The head page, by contrast, is digest-stamped and verifies.
	if _, err := p.Frame(head, 1); err != nil {
		t.Fatalf("head page digest: %v", err)
	}
}

// TestRunBatchAndCommitted: Run resolves batch-local frames through their
// slab buffer at their exact declared frame length and committed runs
// through the mapping as one contiguous slice.
func TestRunBatchAndCommitted(t *testing.T) {
	p, _ := openMem(t, Options{poisonRecycled: true})
	id, buf := p.AllocFrames(2, 2)
	for i := range buf {
		buf[i] = byte(i)
	}
	second := p.Run(id+2, 2)
	if second == nil {
		t.Fatal("batch-local second frame unreadable")
	}
	if &second[0] != &buf[2*p.UnitSize():][0] {
		t.Fatal("batch-local Run did not alias the slab buffer")
	}
	if p.Run(id, 4) != nil || p.Run(id+1, 2) != nil {
		t.Fatal("batch-local Run straddled declared frame boundary")
	}
	if err := p.Commit(id); err != nil {
		t.Fatal(err)
	}
	all := p.Run(id, 4)
	if all == nil || !bytes.Equal(all, buf) {
		t.Fatal("committed run does not match written bytes")
	}
	if p.Run(id+2, 4) != nil {
		t.Fatal("run past the frontier must be unreadable")
	}
	if p.Run(0, 1) != nil {
		t.Fatal("meta-head run must be unreadable")
	}
	_ = node.UnitID(0)
}

// TestVerifyOncePerVersion pins the digest cadence: a page verifies on
// its first read this open and never re-hashes (corruption arriving
// AFTER a successful verification is invisible until reopen — the
// accepted trade of the per-version cadence); a fresh open sees it. A
// batch's own pages are verified by construction at commit, and
// reallocating an id clears its verified state.
func TestVerifyOncePerVersion(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, Checksums: true, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	id, buf := p.AllocRun(1)
	buf[0] = 0x01
	if err := p.Commit(id); err != nil {
		t.Fatal(err)
	}
	// Commit marked it verified: the first VerifyPage is the cached path
	// even though we corrupt the durable bytes first.
	v.corrupt(int64(id)*4096 + 100)
	if _, err := p.Frame(id, 1); err != nil {
		t.Fatalf("verified-by-construction page re-hashed: %v", err)
	}
	// A fresh open has fresh verified state and must catch it.
	rp, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v.reboot()})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rp.Frame(id, 1); err == nil {
		t.Fatal("fresh open did not verify the corrupt page")
	}
	// Reallocation clears verified state.
	p.pageVerified.set(77, 1)
	if !p.pageVerified.has(77, 1) {
		t.Fatal("set/has roundtrip")
	}
	for p.highWater < 77 {
		p.AllocRun(1)
	}
	id2, _ := p.AllocRun(1)
	if id2 != 77 {
		t.Fatalf("expected to reallocate id 77, got %d", id2)
	}
	if p.pageVerified.has(77, 1) {
		t.Fatal("reallocation did not clear the verified bit")
	}
}

// TestBatchStateResetsAtCommit: every piece of batch state — retire
// list, log composition memo, in-place eligibility, exemptions,
// run index, savepoint frontier — is reset at commit; stale carry-over
// would double-list retires, reuse a stale log composition, let a
// committed page mutate in place, leave a reused follower id
// digest-exempt, or serve a stale run buffer.
func TestBatchStateResetsAtCommit(t *testing.T) {
	p, v := openMem(t, Options{poisonRecycled: true, Checksums: true})
	// Batch 1: a 4-page run and an extent; commit.
	run, rb := p.AllocRun(4)
	copy(rb, payload(p.UnitSize(), 1, 0))
	head, hb, content := p.AllocExtent(uint64(2*p.UnitSize() + 5))
	clear(hb)
	hb[0] = 0x06
	for i := range content {
		content[i] = 0xEE
	}
	if err := p.Commit(run); err != nil {
		t.Fatal(err)
	}
	if !p.RunVerified(head) {
		t.Fatal("committed extent head not marked run-verified")
	}
	// Committed pages: neither writable (frozen watermark advanced) nor
	// served as batch runs.
	for _, id := range []node.UnitID{run, run + 3, head + 1} {
		if p.Writable(id, 1) != nil {
			t.Fatalf("committed page %d writable after commit", id)
		}
	}
	// Batch 2: retire the run and the extent, commit. Batch 3: no
	// retires — the log must list each retired page exactly once (a
	// carried retire list or a stale composition would double-list).
	x, err := commitGen(t, p, 2)
	if err != nil {
		t.Fatal(err)
	}
	p.Retire(run, run+1, run+2, run+3, head, head+1, head+2, head+3)
	if err := p.Commit(x); err != nil {
		t.Fatal(err)
	}
	// Batch 3 allocates fresh only (bypassing reuse) so every retired
	// page must still be listed — exactly once (rplListed fails on a
	// double listing).
	y, yb := p.allocFresh(2)
	copy(yb, payload(p.UnitSize(), 3, 0))
	if err := p.Commit(y); err != nil {
		t.Fatal(err)
	}
	listed, segs := rplListed(t, p)
	for _, id := range []node.UnitID{run, run + 3, head, head + 3} {
		// The composition may peel an eligible retired page for its own
		// segment storage; every other retired page is still listed.
		if !listed[id] && !segs[id] {
			t.Fatalf("retired page %d neither listed nor a segment", id)
		}
	}
	// Batch 4: reuse. The old run's second page comes back as a single
	// slab page: Run() must serve the NEW buffer (a stale run index
	// would return batch 1's recycled buffer), and a former extent
	// follower reallocated as a node page must be digest-stamped (a
	// stale exemption would leave it unverifiable).
	var nodeAtFollower node.UnitID
	ids := map[node.UnitID][]byte{}
	for i := 0; i < 8; i++ {
		id, b := p.AllocRun(1)
		ids[id] = b
		copy(b, payload(p.UnitSize(), 4, i))
		if id > head && id <= head+3 {
			nodeAtFollower = id
		}
	}
	if nodeAtFollower == 0 {
		t.Fatal("harness: no allocation landed on a former follower id")
	}
	// Repeated: a stale run index would answer from whichever entry
	// the map iteration meets first.
	for round := 0; round < 32; round++ {
		for id, b := range ids {
			if got := p.Run(id, 1); got == nil || &got[0] != &b[0] {
				t.Fatalf("Run(%d) served a buffer other than the batch's own", id)
			}
		}
	}
	root := node.UnitID(0)
	for id := range ids {
		root = id
	}
	if err := p.Commit(root); err != nil {
		t.Fatal(err)
	}
	rp, err := openOrCreate("mem", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v.reboot()})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rp.Frame(nodeAtFollower, 1); err != nil {
		t.Fatalf("node page at a former follower id: %v", err)
	}
	if p.Writable(nodeAtFollower, 1) != nil {
		t.Fatal("reused page writable after its batch committed")
	}
}

// TestSavepointRollbackRestoresEverything: rollback restores the
// retire list, extent heads, allocation frontier, log cursor and pool,
// and drops in-place eligibility for rolled-back reused ids — and a
// rolled-back run adjacent to a kept run never disturbs the kept one.
func TestSavepointRollbackRestoresEverything(t *testing.T) {
	p, _ := openMem(t, Options{poisonRecycled: true, Checksums: true})
	// Manufacture 4 adjacent reusable pages.
	old, err := commitGen(t, p, 1)
	if err != nil {
		t.Fatal(err)
	}
	old2, _ := p.AllocRun(2)
	if err := p.Commit(old2); err != nil {
		t.Fatal(err)
	}
	x, err := commitGen(t, p, 2)
	if err != nil {
		t.Fatal(err)
	}
	p.Retire(old, old+1, old2, old2+1)
	if err := p.Commit(x); err != nil {
		t.Fatal(err)
	}
	// Kept: the first two reused pages. Then a savepoint; rolled back:
	// the adjacent next two, a retire, and an extent.
	keep, kb := p.AllocRun(2)
	if keep != old {
		t.Fatalf("expected reuse of %d, got %d", old, keep)
	}
	copy(kb, payload(p.UnitSize(), 7, 0))
	sp := p.Save()
	hw, retLen, allocLen := p.highWater, len(p.retired), len(p.batchAllocs)
	gone, gb := p.AllocRun(2)
	if gone != keep+2 {
		t.Fatalf("expected the adjacent run %d, got %d", keep+2, gone)
	}
	gb[0] = 0xEE
	p.Retire(x)
	eh, _, _ := p.AllocExtent(uint64(p.UnitSize()))
	p.RollbackTo(sp)
	if p.highWater != hw || len(p.retired) != retLen || len(p.batchAllocs) != allocLen {
		t.Fatalf("rollback left frontier/retire/alloc state: hw %d (want %d), retired %d (want %d), allocs %d (want %d)",
			p.highWater, hw, len(p.retired), retLen, len(p.batchAllocs), allocLen)
	}
	if _, dirty := p.dirty[gone]; dirty || p.Writable(gone, 1) != nil || p.Run(eh, 1) != nil {
		t.Fatal("rolled-back pages still in the batch")
	}
	if got := p.Run(keep, 1); got == nil || !bytes.Equal(got, payload(p.UnitSize(), 7, 0)) {
		t.Fatal("kept run disturbed by rolling back its adjacent neighbour")
	}
	// The rolled-back reused run is available again, in order.
	again, _ := p.AllocRun(2)
	if again != gone {
		t.Fatalf("rolled-back reuse not un-pulled: got %d want %d", again, gone)
	}
	if err := p.Commit(keep); err != nil {
		t.Fatal(err)
	}
	listed, _ := rplListed(t, p)
	if listed[x] {
		t.Fatal("a rolled-back retire reached the log")
	}
}

// TestAbortRewindsLogCursor: an aborted batch's log pulls are undone —
// the next batch pulls the same entries again.
func TestAbortRewindsLogCursor(t *testing.T) {
	p, _ := openMem(t, Options{poisonRecycled: true})
	old, err := commitGen(t, p, 1)
	if err != nil {
		t.Fatal(err)
	}
	x, err := commitGen(t, p, 2)
	if err != nil {
		t.Fatal(err)
	}
	p.Retire(old, old+1)
	if err := p.Commit(x); err != nil {
		t.Fatal(err)
	}
	if id, _ := p.AllocRun(2); id != old {
		t.Fatalf("expected reuse of %d, got %d", old, id)
	}
	p.Abort()
	if id, _ := p.AllocRun(2); id != old {
		t.Fatalf("abort did not rewind the log cursor: got %d want %d", id, old)
	}
	p.Abort()
}

// TestCommitFailurePaths: growth failure and the MaxSize frontier check
// surface as errors before any page write; a transient growth failure
// leaves the batch retryable; a Size failure fails Open cleanly.
func TestCommitFailurePaths(t *testing.T) {
	p, v := openMem(t, Options{poisonRecycled: true})
	id, buf := p.AllocRun(3)
	copy(buf, payload(p.UnitSize(), 1, 0))
	v.failNext(1) // the growth Truncate
	if err := p.Commit(id); err == nil {
		t.Fatal("commit succeeded through a failed growth")
	}
	if v.ops != 0 && v.unsynced {
		t.Fatal("pages written before the growth error")
	}
	if err := p.Commit(id); err != nil {
		t.Fatalf("retry after growth failure: %v", err)
	}
	// Frontier past MaxSize.
	small, err := openOrCreate("mem", Options{poisonRecycled: true, MaxSize: 8 * 4096, VFS: newMemVFS()})
	if err != nil {
		t.Fatal(err)
	}
	sid, _ := small.AllocRun(7) // 2 meta + 7 > 8 pages
	if err := small.Commit(sid); err == nil {
		t.Fatal("commit past MaxSize succeeded")
	}
	// Open with a failing Size.
	fv := newMemVFS()
	fv.failSize = true
	if _, err := openOrCreate("mem", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: fv}); err == nil {
		t.Fatal("Open succeeded through a failed Size")
	}
}

// TestOpenDefaults: zero options mean the default page size and a
// generous MaxSize.
func TestOpenDefaults(t *testing.T) {
	p, _ := openMem(t, Options{poisonRecycled: true})
	if p.UnitSize() != UnitSize {
		t.Fatalf("default page size %d", p.UnitSize())
	}
	if p.maxSize != 1<<24 { // openMem's own MaxSize
		t.Fatalf("MaxSize %d", p.maxSize)
	}
	q, err := openOrCreate("mem", Options{poisonRecycled: true, VFS: slabOnlyVFS{newMemVFS()}})
	if err == nil {
		// memVFS refuses to map the 1 TiB default; a nil error here
		// would mean the default was not applied.
		q.Close()
		t.Fatal("default MaxSize not applied (memVFS cannot map 1 TiB)")
	}
}

// TestAllocExtentGeometry: an extent run is exactly one head plus
// ceil(content/pageSize) followers, every follower digest-exempt and
// nothing past the run.
func TestAllocExtentGeometry(t *testing.T) {
	p, _ := openMem(t, Options{poisonRecycled: true, Checksums: true})
	ps := uint64(p.UnitSize())
	for _, n := range []uint64{1, ps - 1, ps, ps + 1, 3*ps - 1, 3 * ps} {
		head, hb, content := p.AllocExtent(n)
		want := int((n + ps - 1) / ps)
		if len(hb) != int(ps) || len(content) != want*int(ps) {
			t.Fatalf("n=%d: head %d content %d (want %d pages)", n, len(hb), len(content), want)
		}
		for i := 1; i <= want; i++ {
			if _, ok := p.exempt[head+node.UnitID(i)]; !ok {
				t.Fatalf("n=%d: follower %d not exempt", n, i)
			}
		}
		if _, ok := p.exempt[head+node.UnitID(want+1)]; ok {
			t.Fatalf("n=%d: page past the run exempt", n)
		}
		if _, ok := p.exempt[head]; ok {
			t.Fatalf("n=%d: head exempt", n)
		}
	}
	p.Abort()
}

// TestOpenFailurePaths: an unopenable path, an empty file (never a
// store: a creation holds no slot before its first commit), and a
// create over a file that is not empty surface as errors. The
// unopenable path derives from the test's own temp dir so
// runtime-input observation (mutation and witness caching) sees a
// bracket-covered input, not a bare absolute path outside every root.
func TestOpenFailurePaths(t *testing.T) {
	unopenable := filepath.Join(t.TempDir(), "missing-dir", "sub", "x.db")
	if _, err := Open(unopenable, Options{poisonRecycled: true}); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("Open on an unopenable path = %v, want fs.ErrNotExist", err)
	}
	if _, err := Create(unopenable, Options{poisonRecycled: true}); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("Create under a missing directory = %v, want fs.ErrNotExist", err)
	}
	v := newMemVFS()
	if _, err := Open("mem", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v}); !errors.Is(err, node.ErrStructure) {
		t.Fatalf("Open of an empty file = %v, want the structure verdict", err)
	}
	p, err := Create("mem", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Commit(0); err != nil {
		t.Fatal(err)
	}
	p.Close()
	if _, err := Create("mem", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v}); err == nil {
		t.Fatal("Create over a file that is not empty succeeded")
	}
}

// TestReopenAnchorsRecoveredState: the recovered meta is the anchor, so
// pages retired below it are reusable in the very first batch after
// reopen (a zero anchor would refuse every reuse until a commit).
func TestReopenAnchorsRecoveredState(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("mem", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	old, err := commitGen(t, p, 1)
	if err != nil {
		t.Fatal(err)
	}
	x, err := commitGen(t, p, 2)
	if err != nil {
		t.Fatal(err)
	}
	p.Retire(old, old+1)
	if err := p.Commit(x); err != nil {
		t.Fatal(err)
	}
	p.Close()
	rp, err := openOrCreate("mem", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v.reboot()})
	if err != nil {
		t.Fatal(err)
	}
	if id, _ := rp.AllocRun(2); id != old {
		t.Fatalf("first batch after reopen did not reuse %d (got %d): the recovered state is not the anchor", old, id)
	}
	rp.Abort()
}

// TestCommitAtMaxSize: a frontier exactly at MaxSize commits (the
// bound is inclusive), a window run ending exactly at MaxSize opens,
// and a page-write failure inside the writeback loop fails the commit.
func TestCommitAtMaxSize(t *testing.T) {
	const pages = 16
	v := newMemVFS()
	p, err := openOrCreate("mem", Options{poisonRecycled: true, MaxSize: pages * 4096, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	id, buf, ok := p.AllocWindowRun(pages - int(metaUnits)) // fills to MaxSize exactly
	if !ok {
		t.Fatal("window ending exactly at MaxSize refused")
	}
	copy(buf, payload(4096, 1, 0))
	if err := p.Commit(id); err != nil {
		t.Fatalf("commit exactly at MaxSize: %v", err)
	}
	// Writeback failure.
	q, qv := openMem(t, Options{poisonRecycled: true})
	qid, qb := q.AllocRun(2)
	copy(qb, payload(4096, 2, 0))
	if err := q.Commit(qid); err != nil { // grows the file
		t.Fatal(err)
	}
	qid2, qb2 := q.AllocRun(1)
	copy(qb2, payload(4096, 2, 1))
	q.Retire(qid)  // no growth needed: reuse
	qv.failNext(1) // the page pwrite
	if err := q.Commit(qid2); err == nil {
		t.Fatal("commit succeeded through a failed page write")
	}
	if err := q.Commit(qid2); err != nil {
		t.Fatalf("retry: %v", err)
	}
}

// TestHeadSkipSurvivesReopen: the consumed prefix of the head segment
// is meta state — a reopen must not re-list (and re-reuse) entries the
// previous open already consumed.
func TestHeadSkipSurvivesReopen(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("mem", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	// Two retired runs in one segment; consume the first, commit, reopen.
	a, err := commitGen(t, p, 1)
	if err != nil {
		t.Fatal(err)
	}
	b, err := commitGen(t, p, 2)
	if err != nil {
		t.Fatal(err)
	}
	x, err := commitGen(t, p, 3)
	if err != nil {
		t.Fatal(err)
	}
	p.Retire(a, a+1)
	if err := p.Commit(x); err != nil {
		t.Fatal(err)
	}
	p.Retire(b, b+1)
	if err := p.Commit(x); err != nil {
		t.Fatal(err)
	}
	// Consume a reused run (whichever the log serves first) and commit
	// it as live content.
	ra, rb := p.AllocRun(2)
	if p.ReusedUnits() != 2 {
		t.Fatalf("expected a reused run, got %d (reused %d)", ra, p.ReusedUnits())
	}
	copy(rb, payload(4096, 4, 0))
	if err := p.Commit(ra); err != nil {
		t.Fatal(err)
	}
	p.Close()
	rp, err := openOrCreate("mem", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v.reboot()})
	if err != nil {
		t.Fatal(err)
	}
	listed, _ := rplListed(t, rp)
	if listed[ra] || listed[ra+1] {
		t.Fatal("consumed head entries re-listed after reopen (head skip not persisted)")
	}
	for i := 0; i < 4; i++ {
		if id, _ := rp.AllocRun(1); id == ra || id == ra+1 {
			t.Fatal("reopen re-served pages that are live content")
		}
	}
	rp.Abort()
}

// TestSavepointRollbackStateIsGone: after a rollback the discarded
// allocations leave no trace that a later rollback or commit could act
// on — re-allocated ids survive a later savepoint's rollback, no
// buffer is pooled twice (two later allocations never alias), and a
// rolled-back extent's follower ids reallocated as node pages are
// digest-stamped.
func TestSavepointRollbackStateIsGone(t *testing.T) {
	p, v := openMem(t, Options{poisonRecycled: true, Checksums: true})
	sp1 := p.Save()
	eh, _, _ := p.AllocExtent(uint64(2 * p.UnitSize()))
	_, _ = p.AllocRun(1)
	p.RollbackTo(sp1)
	// The same ids come back: as node pages this time.
	n1, b1 := p.AllocRun(1)
	n2, b2 := p.AllocRun(1)
	n3, b3 := p.AllocRun(1)
	if n1 != eh || &b1[0] == &b2[0] || &b2[0] == &b3[0] || &b1[0] == &b3[0] {
		t.Fatalf("re-allocation aliasing or wrong ids: %d %d %d (extent head was %d)", n1, n2, n3, eh)
	}
	copy(b1, payload(4096, 1, 0))
	copy(b2, payload(4096, 1, 1))
	copy(b3, payload(4096, 1, 2))
	sp2 := p.Save()
	_, _ = p.AllocRun(1)
	p.RollbackTo(sp2) // must not touch n1..n3 (a stale record of the sp1 rollback would)
	for i, id := range []node.UnitID{n1, n2, n3} {
		if got := p.Run(id, 1); got == nil || !bytes.Equal(got, payload(4096, 1, i)) {
			t.Fatalf("page %d lost by a later rollback", id)
		}
	}
	if err := p.Commit(n1); err != nil {
		t.Fatal(err)
	}
	// Next batch: two fresh single-page allocations must not alias.
	x, xb := p.AllocRun(1)
	y, yb := p.AllocRun(1)
	if &xb[0] == &yb[0] {
		t.Fatalf("pages %d and %d share a buffer (double-pooled)", x, y)
	}
	p.Abort()
	rp, err := openOrCreate("mem", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v.reboot()})
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []node.UnitID{n1, n2, n3} {
		if _, err := rp.Frame(id, 1); err != nil {
			t.Fatalf("node page %d at a rolled-back extent's id: %v", id, err)
		}
	}
}
