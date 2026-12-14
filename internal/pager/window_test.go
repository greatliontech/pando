package pager

import (
	"bytes"
	"errors"
	"testing"

	"github.com/greatliontech/pando/internal/file"
	"github.com/greatliontech/pando/internal/node"
)

// openWindows counts the batch's still-open windows.
func (p *Pager) openWindows() int {
	n := 0
	for _, a := range p.batchAllocs {
		if a.window && a.open {
			n++
		}
	}
	return n
}

func (p *Pager) windowUnits() int {
	n := 0
	for _, a := range p.batchAllocs {
		if a.window {
			n += a.n
		}
	}
	return n
}

func (p *Pager) isWindowUnit(id node.UnitID) bool {
	for _, a := range p.batchAllocs {
		if a.window && a.n > 0 && id >= a.first && id < a.first+node.UnitID(a.n) {
			return true
		}
	}
	return false
}

// commitGenWindowed mirrors commitGen through the window path: two
// pages written in place through the mapping, committed as the root.
func commitGenWindowed(t *testing.T, p *Pager, gen int) (node.UnitID, error) {
	t.Helper()
	id, buf, ok := p.AllocWindowRun(2)
	if !ok {
		// A crashed VFS refuses WindowOpen; the caller's contractual
		// fallback keeps the op sequence going so the sweep's commit
		// fails at its own schedule point rather than here.
		id, buf = p.AllocRun(2)
	}
	copy(buf[:p.UnitSize()], payload(p.UnitSize(), gen, 0))
	copy(buf[p.UnitSize():], payload(p.UnitSize(), gen, 1))
	return id, p.Commit(id)
}

// TestWindowCommitAndRecover: window-written pages survive commit and
// reopen byte-for-byte, the ordering witness stays clean (no Sync ran
// with a window open), and no window state leaks past the commit.
func TestWindowCommitAndRecover(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	root, err := commitGenWindowed(t, p, 1)
	if err != nil {
		t.Fatal(err)
	}
	if p.openWindows() != 0 || p.windowUnits() != 0 {
		t.Fatalf("window state leaked past commit: %d open, %d pages", p.openWindows(), p.windowUnits())
	}
	if v.syncedOpenWindows {
		t.Fatal("a data barrier ran while a window was open")
	}
	if v.wroteAfterClose {
		t.Fatal("a closed window was written")
	}
	rp, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v.reboot()})
	if err != nil {
		t.Fatal(err)
	}
	for idx := 0; idx < 2; idx++ {
		got := rp.Run(root+node.UnitID(idx), 1)
		if got == nil || !bytes.Equal(got, payload(rp.UnitSize(), 1, idx)) {
			t.Fatalf("window page %d wrong after recovery", idx)
		}
	}
}

// TestWindowDigestsStamped: with checksums enabled, closeWindows stamps
// the trailing page digest into window pages while they are writable —
// VerifyPage on the recovered file proves the stamped bytes are the
// durable bytes.
func TestWindowDigestsStamped(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, Checksums: true, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	id, buf, ok := p.AllocWindowRun(2)
	if !ok {
		t.Fatal("window refused on a supporting VFS")
	}
	for i := range buf {
		buf[i] = byte(i * 7)
	}
	if err := p.Commit(id); err != nil {
		t.Fatal(err)
	}
	rp, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v.reboot()})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		if _, err := rp.Frame(id+node.UnitID(i), 1); err != nil {
			t.Fatalf("window page %d digest: %v", i, err)
		}
	}
}

// TestWindowExtentRouting: AllocExtent takes the window path at and
// above windowExtentMin and the slab path below it.
func TestWindowExtentRouting(t *testing.T) {
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: newMemVFS()})
	if err != nil {
		t.Fatal(err)
	}
	small, _, _ := p.AllocExtent(windowExtentMin - 1)
	if p.isWindowUnit(small) {
		t.Fatal("sub-threshold extent took the window path")
	}
	big, hb, content := p.AllocExtent(windowExtentMin)
	if !p.isWindowUnit(big) {
		t.Fatal("threshold extent did not take the window path")
	}
	if len(hb) != UnitSize || len(content) < int(windowExtentMin) {
		t.Fatalf("window extent buffers misshaped: head %d content %d", len(hb), len(content))
	}
	// The extent's followers must be digest-exempt exactly like the
	// slab path's.
	for i := 1; i <= extPages(UnitSize, windowExtentMin)-1; i++ {
		if _, ok := p.exempt[big+node.UnitID(i)]; !ok {
			t.Fatalf("window extent follower %d not digest-exempt", i)
		}
	}
	p.Abort()
	// The per-pager threshold override: a pager opened with the
	// threshold at one byte routes the same sub-threshold extent
	// through the window — the size sweep's premise, pinned.
	lp, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: newMemVFS(), windowExtentMin: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer lp.Close()
	low, _, _ := lp.AllocExtent(windowExtentMin - 1)
	if !lp.isWindowUnit(low) {
		t.Fatal("the lowered threshold did not route a sub-threshold extent through the window")
	}
	lp.Abort()
}

// extPages is the page count of an extent run for n content bytes.
func extPages(unitSize int, n uint64) int {
	return 1 + int((n+uint64(unitSize)-1)/uint64(unitSize))
}

// TestWindowFallback: a VFS without window support serves the same
// allocation through the slab path — identical results, no window
// state — and a refused open returns its pool pull to the free pool
// (a dropped pull would violate reclamation's conservation: consumed
// from the log, neither reallocated nor re-listed).
func TestWindowFallback(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	// Manufacture reusable pages: gen 1's run retired by a later commit,
	// floor passes at that commit's publication.
	old, err := commitGen(t, p, 1)
	if err != nil {
		t.Fatal(err)
	}
	next, err := commitGen(t, p, 2)
	if err != nil {
		t.Fatal(err)
	}
	p.Retire(old, old+1)
	if err := p.Commit(next); err != nil {
		t.Fatal(err)
	}
	v.noWindows = true
	if _, _, ok := p.AllocWindowRun(2); ok {
		t.Fatal("window opened on a refusing VFS")
	}
	// The refused open pulled the retired run from the log; the slab
	// path must still be able to reuse it.
	// Two single-page pulls: the reuse counter accumulates (not
	// resets) and the second pull is the run's second page.
	before := p.ReusedUnits()
	id, buf := p.AllocRun(1)
	id2, buf2 := p.AllocRun(1)
	if p.ReusedUnits() != before+2 || id2 != id+1 {
		t.Fatalf("refused window lost its pool pull: reused %d -> %d (ids %d, %d)", before, p.ReusedUnits(), id, id2)
	}
	copy(buf, payload(p.UnitSize(), 3, 0))
	copy(buf2, payload(p.UnitSize(), 3, 1))
	eid, _, _ := p.AllocExtent(windowExtentMin)
	if p.isWindowUnit(eid) {
		t.Fatal("extent took the window path on a refusing VFS")
	}
	if err := p.Commit(id); err != nil {
		t.Fatal(err)
	}
	rp, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v.reboot()})
	if err != nil {
		t.Fatal(err)
	}
	if got := rp.Run(id, 1); got == nil || !bytes.Equal(got, payload(rp.UnitSize(), 3, 0)) {
		t.Fatal("fallback content wrong after recovery")
	}
}

// TestWindowSavepointRollback: a window opened after a savepoint closes
// on rollback; one opened before it survives, stays writable, and
// commits — the rollback boundary is the savepoint, not the batch.
func TestWindowSavepointRollback(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	keep, kb, ok := p.AllocWindowRun(1)
	if !ok {
		t.Fatal("window refused")
	}
	copy(kb, payload(p.UnitSize(), 7, 0))
	sp := p.Save()
	_, wb, ok := p.AllocWindowRun(3)
	if !ok {
		t.Fatal("window refused")
	}
	wb[0] = 0xEE
	p.RollbackTo(sp)
	if p.openWindows() != 1 || p.windowUnits() != 1 {
		t.Fatalf("rollback boundary wrong: %d open, %d pages", p.openWindows(), p.windowUnits())
	}
	if v.openWins != 1 {
		t.Fatalf("VFS sees %d open windows after rollback, want the pre-savepoint one", v.openWins)
	}
	// The surviving window is still writable; its final bytes are what
	// commit publishes.
	kb[8] ^= 0xFF
	want := payload(p.UnitSize(), 7, 0)
	want[8] ^= 0xFF
	if err := p.Commit(keep); err != nil {
		t.Fatal(err)
	}
	rp, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v.reboot()})
	if err != nil {
		t.Fatal(err)
	}
	if got := rp.Run(keep, 1); got == nil || !bytes.Equal(got, want) {
		t.Fatal("pre-savepoint window page wrong after rollback commit")
	}
}

// TestWindowAbortCloses: Abort protects every window back and drops the
// batch.
func TestWindowAbortCloses(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, ok := p.AllocWindowRun(2); !ok {
		t.Fatal("window refused")
	}
	p.Abort()
	if v.openWins != 0 {
		t.Fatalf("abort left %d windows open", v.openWins)
	}
	if p.openWindows() != 0 || p.windowUnits() != 0 {
		t.Fatal("abort left window state")
	}
}

// TestWindowReuse: a window run can be served from the retired-page
// log once the floor allows — reused pages are below every committed
// state's reach, which is exactly what makes them window-safe.
func TestWindowReuse(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	// Gen 1 allocates two pages; gen 2 retires them.
	old, err := commitGen(t, p, 1)
	if err != nil {
		t.Fatal(err)
	}
	next, err := commitGen(t, p, 2)
	if err != nil {
		t.Fatal(err)
	}
	p.Retire(old, old+1)
	if err := p.Commit(next); err != nil {
		t.Fatal(err)
	}
	before := p.ReusedUnits()
	id, buf, ok := p.AllocWindowRun(2)
	if !ok {
		t.Fatal("window refused")
	}
	if p.ReusedUnits() != before+2 || id != old {
		t.Fatalf("window run not served from the log: reused %d -> %d (id %d, retired run %d)", before, p.ReusedUnits(), id, old)
	}
	if p.Writable(id, 1) == nil || p.Writable(id+1, 1) == nil {
		t.Fatal("reused window pages not writable in their batch")
	}
	copy(buf[:p.UnitSize()], payload(p.UnitSize(), 3, 0))
	copy(buf[p.UnitSize():], payload(p.UnitSize(), 3, 1))
	if err := p.Commit(id); err != nil {
		t.Fatal(err)
	}
	rp, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v.reboot()})
	if err != nil {
		t.Fatal(err)
	}
	if got := rp.Run(id, 1); got == nil || !bytes.Equal(got, payload(rp.UnitSize(), 3, 0)) {
		t.Fatal("reused window page wrong after recovery")
	}
}

// TestWindowCommitRetry: a transient failure after windows closed (the
// meta slot pwrite) leaves a retryable commit; the retry must not
// re-stamp or re-close (the window list is empty) and must publish.
func TestWindowCommitRetry(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, Checksums: true, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	id, buf, ok := p.AllocWindowRun(1)
	if !ok {
		t.Fatal("window refused")
	}
	for i := range buf {
		buf[i] = 0x5C
	}
	v.failNext(1) // the batch has no slab pages: the slot pwrite fails
	if err := p.Commit(id); err == nil {
		t.Fatal("commit succeeded through an injected failure")
	}
	if err := p.Commit(id); err != nil {
		t.Fatalf("retry: %v", err)
	}
	if v.openWins != 0 {
		t.Fatalf("VFS sees %d open windows after the retried commit (a double close or a missed one)", v.openWins)
	}
	// Window buffers are mapping memory: the next batch's slab pool must
	// not have adopted the committed window page's slice (poisonRecycled
	// would stomp the committed bytes right here).
	id2, b2 := p.AllocRun(1)
	for i := range b2 {
		b2[i] = 0xFF
	}
	if got := p.Run(id, 1); got == nil || got[0] != 0x5C {
		t.Fatalf("slab pool aliased a committed window page (id %d stomped via id2 %d)", id, id2)
	}
	p.Abort()
	if v.wroteAfterClose {
		t.Fatal("retry or the following batch wrote into a closed window")
	}
	rp, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v.reboot()})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rp.Frame(id, 1); err != nil {
		t.Fatalf("digest after retried commit: %v", err)
	}
}

// TestWindowAlignmentGuard: on an OS whose page exceeds the pager page,
// a run that is not OS-page-aligned in offset or length is refused
// (slab fallback), never opened over neighbours; an aligned run opens.
func TestWindowAlignmentGuard(t *testing.T) {
	v := newMemVFS()
	v.osPage = 16384
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	// highWater is 2 (the meta pages): offset 8192 is misaligned to
	// 16K, and a 3-page run is misaligned in length.
	if _, _, ok := p.AllocWindowRun(3); ok {
		t.Fatal("misaligned-length window opened")
	}
	if _, _, ok := p.AllocWindowRun(4); ok {
		t.Fatal("misaligned-offset window opened")
	}
	// Advance the frontier to an aligned offset with a slab run: now a
	// 3-page run is aligned in offset but not length — refused by the
	// length guard alone — and a 4-page (16K) window is aligned in both.
	p.AllocRun(2) // frontier now 4 -> offset 16384
	if _, _, ok := p.AllocWindowRun(3); ok {
		t.Fatal("aligned-offset misaligned-length window opened")
	}
	id, _, ok := p.AllocWindowRun(4)
	if !ok || id != 4 {
		t.Fatalf("aligned window refused (ok=%v id=%d)", ok, id)
	}
	if v.openWins != 1 {
		t.Fatalf("VFS sees %d open windows", v.openWins)
	}
	p.Abort()
}

// TestWindowCloseFailureRetried: a failed protect-back keeps the window
// recorded open, the commit reports the error, and the retry closes it
// — a writable page is never published.
func TestWindowCloseFailureRetried(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	id, buf, ok := p.AllocWindowRun(1)
	if !ok {
		t.Fatal("window refused")
	}
	copy(buf, payload(p.UnitSize(), 1, 0))
	v.failClose = 1
	if err := p.Commit(id); err == nil {
		t.Fatal("commit succeeded through a failed window close")
	}
	if p.openWindows() != 1 || v.openWins != 1 {
		t.Fatalf("failed close forgot the window: %d recorded, %d at VFS", p.openWindows(), v.openWins)
	}
	if err := p.Commit(id); err != nil {
		t.Fatalf("retry: %v", err)
	}
	if p.openWindows() != 0 || v.openWins != 0 {
		t.Fatalf("retry left windows open: %d recorded, %d at VFS", p.openWindows(), v.openWins)
	}
	rp, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v.reboot()})
	if err != nil {
		t.Fatal(err)
	}
	if got := rp.Run(id, 1); got == nil || !bytes.Equal(got, payload(rp.UnitSize(), 1, 0)) {
		t.Fatal("window page wrong after retried close")
	}
}

// TestWindowCheckpointMidBatch: an anchored-mode Checkpoint while the
// next batch holds an open window is legal — the barrier flushes
// unreferenced in-flight bytes, the slot names only committed state —
// and the window stays writable and commits afterwards.
func TestWindowCheckpointMidBatch(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, Anchored: true, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := commitGenWindowed(t, p, 1); err != nil {
		t.Fatal(err)
	}
	id, buf, ok := p.AllocWindowRun(2)
	if !ok {
		t.Fatal("window refused")
	}
	copy(buf[:p.UnitSize()], payload(p.UnitSize(), 2, 0))
	if err := p.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	if !v.syncedOpenWindows {
		t.Fatal("harness: the mid-batch checkpoint did not run with the window open")
	}
	if p.openWindows() != 1 {
		t.Fatal("checkpoint closed the open batch's window")
	}
	// Recovery at this point sees gen 1 only.
	rp, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v.reboot()})
	if err != nil {
		t.Fatal(err)
	}
	if got := rp.Run(id, 1); got != nil {
		t.Fatal("in-flight window page visible after a mid-batch checkpoint")
	}
	// The window is still writable: finish and commit.
	copy(buf[p.UnitSize():], payload(p.UnitSize(), 2, 1))
	if err := p.Commit(id); err != nil {
		t.Fatal(err)
	}
	if err := p.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	if v.wroteAfterClose {
		t.Fatal("a closed window was written")
	}
	rp2, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v.reboot()})
	if err != nil {
		t.Fatal(err)
	}
	if got := rp2.Run(id+1, 1); got == nil || !bytes.Equal(got, payload(rp2.UnitSize(), 2, 1)) {
		t.Fatal("window commit after mid-batch checkpoint wrong")
	}
}

// TestWindowAnchored: anchored-mode commits close their windows at
// commit (in-memory publication is publication), and the checkpoint
// barrier covers the window bytes.
func TestWindowAnchored(t *testing.T) {
	v := newMemVFS()
	p, err := Create("", Options{poisonRecycled: true, MaxSize: 1 << 24, Anchored: true, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	// The store established: its empty first commit anchored.
	if err := p.Commit(0); err != nil {
		t.Fatal(err)
	}
	if err := p.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	root, err := commitGenWindowed(t, p, 1)
	if err != nil {
		t.Fatal(err)
	}
	if p.openWindows() != 0 {
		t.Fatal("anchored commit left windows open")
	}
	// Before the checkpoint the commit is volatile: a reboot recovers
	// the empty database.
	rp, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v.reboot()})
	if err != nil {
		t.Fatal(err)
	}
	if rp.Root() != 0 {
		t.Fatalf("unanchored window commit visible after crash: root %d", rp.Root())
	}
	if err := p.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	if v.syncedOpenWindows {
		t.Fatal("checkpoint barrier ran with a window open")
	}
	rp2, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v.reboot()})
	if err != nil {
		t.Fatal(err)
	}
	if got := rp2.Run(root, 1); got == nil || !bytes.Equal(got, payload(rp2.UnitSize(), 1, 0)) {
		t.Fatal("anchored window commit wrong after checkpoint recovery")
	}
}

// TestWindowCrashScheduleEveryPoint is the crash sweep over windowed
// commits: at every schedule point, with three tear shapes, recovery
// lands exactly on the newest durable generation — window writes that
// never reached a barrier are invisible, ones covered by a returned
// commit survive.
func TestWindowCrashScheduleEveryPoint(t *testing.T) {
	golden := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: golden})
	if err != nil {
		t.Fatal(err)
	}
	genRoots := map[node.UnitID]int{}
	for gen := 1; gen <= 3; gen++ {
		root, err := commitGenWindowed(t, p, gen)
		if err != nil {
			t.Fatal(err)
		}
		genRoots[root] = gen
	}
	if golden.syncedOpenWindows {
		t.Fatal("golden run: a barrier ran with a window open")
	}
	totalOps := golden.ops
	if totalOps < 10 {
		t.Fatalf("golden run only %d ops; harness broken", totalOps)
	}
	for crashAt := 0; crashAt < totalOps; crashAt++ {
		for _, tear := range []int{0, 13, 1 << 20} {
			v := newMemVFS()
			v.crashAt = crashAt
			v.tearAt = tear
			p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v})
			maxDurableGen := -1
			if err == nil {
				for gen := 1; gen <= 3; gen++ {
					if _, err := commitGenWindowed(t, p, gen); err != nil {
						break
					}
					maxDurableGen = gen
				}
			}
			rv := v.reboot()
			rp, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: rv})
			if err != nil {
				if errors.Is(err, file.ErrNoValidMeta) && maxDurableGen == -1 {
					continue
				}
				t.Fatalf("crashAt %d tear %d: recovery failed: %v (max durable gen %d)",
					crashAt, tear, err, maxDurableGen)
			}
			gen := checkState(t, rp, genRoots)
			if gen < maxDurableGen {
				t.Fatalf("crashAt %d tear %d: recovered gen %d below durable gen %d",
					crashAt, tear, gen, maxDurableGen)
			}
			if gen > maxDurableGen {
				t.Fatalf("crashAt %d tear %d: recovered gen %d beyond durable gen %d",
					crashAt, tear, gen, maxDurableGen)
			}
		}
	}
}

// slabOnlyVFS hides memVFS's window capability: the provider must fall
// back to slab allocation without a window ever being requested.
type slabOnlyVFS struct{ VFS }

// TestWindowRefusalPaths: every refusal path of AllocWindowRun — the
// build/bench switch, a VFS without the capability, a run past MaxSize
// — reports ok=false with nothing allocated (frontier, pool, and
// VFS state untouched), and the batch proceeds on the slab path.
func TestWindowRefusalPaths(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	hw := p.highWater
	// The pager-level refusal: a sibling pager opened with forceSlab
	// on its own memVFS refuses with nothing allocated.
	fv := newMemVFS()
	fp, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: fv, Windows: WindowsOff})
	if err != nil {
		t.Fatal(err)
	}
	defer fp.Close()
	fhw := fp.highWater
	if _, _, ok := fp.AllocWindowRun(2); ok {
		t.Fatal("window opened under forceSlab")
	}
	if fp.highWater != fhw || fv.openWins != 0 || len(fp.batchAllocs) != 0 {
		t.Fatal("refused window left allocation state behind")
	}
	// Past MaxSize: MaxSize/UnitSize pages minus the meta head, plus one.
	if _, _, ok := p.AllocWindowRun(int(p.maxSize/UnitSize) - int(metaUnits) + 1); ok {
		t.Fatal("window opened past MaxSize")
	}
	if p.highWater != hw || v.openWins != 0 {
		t.Fatal("MaxSize refusal left allocation state behind")
	}
	// A VFS without the capability.
	sp, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: slabOnlyVFS{newMemVFS()}})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, ok := sp.AllocWindowRun(2); ok {
		t.Fatal("window opened on a VFS without the capability")
	}
	id, buf := sp.AllocRun(2)
	copy(buf, payload(sp.UnitSize(), 1, 0))
	if err := sp.Commit(id); err != nil {
		t.Fatal(err)
	}
	if got := sp.Run(id, 1); !bytes.Equal(got, payload(sp.UnitSize(), 1, 0)) {
		t.Fatal("slab-only commit content wrong")
	}
}

// TestWindowBatchMixed: a batch mixing a window run, a slab page above
// it, and a slab page below it commits every page, closes exactly the
// window (never a slab range), and counts no reuse for fresh runs.
func TestWindowBatchMixed(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	lo, lb := p.AllocRun(1)
	copy(lb, payload(p.UnitSize(), 3, 0))
	wid, wb, ok := p.AllocWindowRun(2)
	if !ok {
		t.Fatal("window refused")
	}
	copy(wb[:p.UnitSize()], payload(p.UnitSize(), 3, 1))
	copy(wb[p.UnitSize():], payload(p.UnitSize(), 3, 2))
	hi, hb := p.AllocRun(1)
	copy(hb, payload(p.UnitSize(), 3, 3))
	if p.ReusedUnits() != 0 {
		t.Fatalf("fresh allocations counted as reused: %d", p.ReusedUnits())
	}
	if err := p.Commit(wid); err != nil {
		t.Fatal(err)
	}
	if v.openWins != 0 {
		t.Fatalf("VFS sees %d open windows after commit", v.openWins)
	}
	rp, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v.reboot()})
	if err != nil {
		t.Fatal(err)
	}
	for i, id := range []node.UnitID{lo, wid, wid + 1, hi} {
		if got := rp.Run(id, 1); got == nil || !bytes.Equal(got, payload(rp.UnitSize(), 3, i)) {
			t.Fatalf("page %d (index %d) wrong after recovery", id, i)
		}
	}
}

// TestWindowStateDoesNotOutliveBatch: window bookkeeping is batch
// state — a page id that was a window page in one batch and is a slab
// page in a later one is written by the later commit, and a reused
// page's in-place eligibility does not survive its batch.
func TestWindowStateDoesNotOutliveBatch(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	// Batch 1: a window run, committed.
	wid, wb, ok := p.AllocWindowRun(2)
	if !ok {
		t.Fatal("window refused")
	}
	copy(wb, payload(p.UnitSize(), 1, 0))
	if err := p.Commit(wid); err != nil {
		t.Fatal(err)
	}
	if p.Writable(wid, 1) != nil {
		t.Fatal("committed window page still writable")
	}
	// Batch 2: retire it and commit; batch 3: the same ids come back
	// through the log as a SLAB run.
	next, err := commitGen(t, p, 2)
	if err != nil {
		t.Fatal(err)
	}
	p.Retire(wid, wid+1)
	if err := p.Commit(next); err != nil {
		t.Fatal(err)
	}
	id, buf := p.AllocRun(2)
	if id != wid {
		t.Fatalf("expected the retired window run %d back, got %d", wid, id)
	}
	if p.Writable(id, 1) == nil {
		t.Fatal("reused slab page not writable in its own batch")
	}
	copy(buf[:p.UnitSize()], payload(p.UnitSize(), 4, 0))
	copy(buf[p.UnitSize():], payload(p.UnitSize(), 4, 1))
	if err := p.Commit(id); err != nil {
		t.Fatal(err)
	}
	if p.Writable(id, 1) != nil {
		t.Fatal("reused page writable after its batch committed")
	}
	rp, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v.reboot()})
	if err != nil {
		t.Fatal(err)
	}
	if got := rp.Run(id, 1); got == nil || !bytes.Equal(got, payload(rp.UnitSize(), 4, 0)) {
		t.Fatal("slab page at a former window id not written")
	}
	if got := rp.Run(id+1, 1); got == nil || !bytes.Equal(got, payload(rp.UnitSize(), 4, 1)) {
		t.Fatal("slab page at a former window id not written (second page)")
	}
}

// slabPolicy is the window policy a benchmark's slab flag names.
func slabPolicy(slab bool) WindowPolicy {
	if slab {
		return WindowsOff
	}
	return WindowsOn
}

func TestAllocWindowFramesMetricsAndInvalidWindowPolicy(t *testing.T) {
	if _, err := Open("unused", Options{Windows: WindowPolicy(99)}); err == nil || errors.Is(err, node.ErrCorrupt) {
		t.Fatalf("Open with invalid WindowPolicy(99) = %v, want configuration refusal", err)
	}
	if _, err := Create("unused", Options{Windows: WindowPolicy(-1)}); err == nil || errors.Is(err, node.ErrCorrupt) {
		t.Fatalf("Create with invalid WindowPolicy(-1) = %v, want configuration refusal", err)
	}

	v := newMemVFS()
	p, err := Create("", Options{MaxSize: 1 << 24, Windows: WindowsOn, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	wid, buf, ok := p.AllocWindowFrames(1, 2)
	if !ok {
		t.Fatal("expected fresh AllocWindowFrames to succeed on memVFS")
	}
	copy(buf, payload(2*UnitSize, 1, 0))
	if err := p.Commit(wid); err != nil {
		t.Fatal(err)
	}
	m1 := p.Metrics()
	if m1.FrontierAllocs != 1 || m1.PoolServes != 0 {
		t.Fatalf("after fresh AllocWindowFrames: FrontierAllocs=%d PoolServes=%d, want 1, 0", m1.FrontierAllocs, m1.PoolServes)
	}

	// Retire wid..wid+1, advance one commit so it becomes reclaimable, and
	// re-serve via AllocWindowFrames: PoolServes must increment by 1.
	keepID, keepBuf := p.AllocFrames(1, 1)
	copy(keepBuf, payload(UnitSize, 2, 0))
	p.RetireRun(wid, 2)
	if err := p.Commit(keepID); err != nil {
		t.Fatal(err)
	}
	beforeReuse := p.Metrics()

	// Failed WindowOpen must return to pool without incrementing PoolServes.
	v.noWindows = true
	if _, _, ok := p.AllocWindowFrames(1, 2); ok {
		t.Fatal("AllocWindowFrames succeeded while v.noWindows=true")
	}
	if afterFail := p.Metrics(); afterFail.PoolServes != beforeReuse.PoolServes || afterFail.FrontierAllocs != beforeReuse.FrontierAllocs {
		t.Fatalf("failed AllocWindowFrames mutated metrics: %+v vs %+v", afterFail, beforeReuse)
	}

	v.noWindows = false
	rid, rbuf, ok := p.AllocWindowFrames(1, 2)
	if !ok || rid != wid {
		t.Fatalf("reused AllocWindowFrames = (%d, ok=%v), want (%d, true)", rid, ok, wid)
	}
	copy(rbuf, payload(2*UnitSize, 3, 0))
	if err := p.Commit(rid); err != nil {
		t.Fatal(err)
	}
	afterReuse := p.Metrics()
	if afterReuse.PoolServes != beforeReuse.PoolServes+1 {
		t.Fatalf("PoolServes = %d, want %d", afterReuse.PoolServes, beforeReuse.PoolServes+1)
	}
}
