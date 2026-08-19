package pager

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"testing"

	"github.com/greatliontech/pando/internal/file"
	"github.com/greatliontech/pando/internal/node"
)

// memVFS is the fault-injecting in-memory vfs: it counts effectful
// operations and can crash (fail permanently) at the nth one, tearing
// the in-flight Pwrite at an arbitrary byte boundary. Sync barriers
// model volatile-vs-durable: unsynced writes may be lost at a crash.
//
// Two deliberate optimisms, safe for the current commit ordering and
// pointed at the godst tier for the general treatment: truncate growth
// is modeled as immediately durable (real filesystems may revert the
// size — harmless here because a durable meta naming grown state
// implies a completed barrier, whose contract covers size), and
// unsynced writes are always lost at a crash (real crashes may durably
// persist any subset — early data persistence is harmless, early meta
// persistence is just an early commit, and a durably-torn slot falls to
// the CRC). Under subset-persistence the crash property weakens to
// gen >= maxDurableGen bounded by attempted gens; remember that at the
// godst port. Truncate SHRINK follows the same rule: the shrink is
// volatile until the next Sync (a crash before it reboots with the
// pre-shrink size and the old tail bytes — the conservative
// real-world outcome), and the barrier makes it durable (reboot sizes
// small). The engine's release design is safe under both: the slot
// naming the lowered frontier is durable before any truncation, and a
// longer-than-needed file is harmless residue.
type memVFS struct {
	durable  []byte // survives a crash (fixed capacity, [:hi] meaningful)
	volatile []byte // the page-cache view; mappings alias it live
	size     int64
	hi       int64 // highest byte ever written; bounds Sync/reboot copies

	ops       int // effectful operations performed
	pwrote    int // total bytes accepted by Pwrite (write-amp oracle)
	crashAt   int // crash before performing op #crashAt (-1 = never)
	tearAt    int // byte offset within the crashing Pwrite that persists (volatile)
	failOps   int // transient: fail this many effectful ops without crashing
	crashed   bool
	maxSize   int64
	unsynced  bool
	noWindows bool  // refuse WindowOpen: exercises the slab fallback
	osPage    int64 // OSPageSize override (0 = 4096)
	failClose int   // fail this many WindowClose calls (window stays open)

	// Window witnesses. openWins counts open windows; syncedOpenWindows
	// records a Sync that ran while one was open (a commit's data
	// barrier must never — a mid-batch Checkpoint legitimately may, so
	// tests assert per scenario). closed holds a snapshot of every
	// range protected back; Sync compares the live bytes against it —
	// Go slices trap nothing, so this is how memVFS notices a write
	// into a window after its close (a SIGSEGV on the real vfs). The
	// check runs only at barriers: asserting wroteAfterClose proves
	// nothing unless a Sync ran after the suspect write.
	openWins          int
	syncedOpenWindows bool
	closed            []closedWin
	wroteAfterClose   bool
	// openRanges records every open window by exact (off, length); a
	// WindowClose that names a range not opened is a protection bug the
	// real mprotect would silently misapply, so the model panics.
	openRanges map[[2]int64]bool
	failSize   bool // Size returns an error once
}

type closedWin struct {
	off  int64
	snap []byte
}

// failNext makes the next n effectful operations fail transiently —
// the error path without the crash (Commit retry tests).
func (v *memVFS) failNext(n int) { v.failOps = n }

var errTransient = errors.New("memVFS: transient failure")

func init() { poisonRecycled = true }

var errCrashed = errors.New("memVFS: crashed")

func newMemVFS() *memVFS {
	const capacity = 1 << 24
	return &memVFS{
		crashAt:  -1,
		maxSize:  capacity,
		durable:  make([]byte, capacity),
		volatile: make([]byte, capacity),
	}
}

func (v *memVFS) grow(n int64) {
	if n > v.maxSize {
		panic("memVFS: write beyond fixed capacity")
	}
	if n > v.hi {
		v.hi = n
	}
}

// step consumes one effectful operation; reports whether to crash now.
func (v *memVFS) step() bool {
	if v.crashed {
		return true
	}
	if v.ops == v.crashAt {
		v.crashed = true
		return true
	}
	v.ops++
	return false
}

func (v *memVFS) Pwrite(b []byte, off int64) error {
	if v.crashed {
		return errCrashed
	}
	if v.failOps > 0 {
		v.failOps--
		return errTransient
	}
	v.pwrote += len(b)
	if v.ops == v.crashAt {
		// The crashing write tears: an arbitrary prefix reaches the
		// volatile layer (and is then lost unless something synced it —
		// it cannot be, the crash is now).
		v.crashed = true
		n := v.tearAt
		if n > len(b) {
			n = len(b)
		}
		v.grow(off + int64(n))
		copy(v.volatile[off:], b[:n])
		return errCrashed
	}
	v.ops++
	v.grow(off + int64(len(b)))
	copy(v.volatile[off:], b)
	v.forgetClosed(off, int64(len(b)))
	v.unsynced = true
	return nil
}

func (v *memVFS) Sync() error {
	if v.step() {
		return errCrashed
	}
	if v.openWins > 0 {
		v.syncedOpenWindows = true
	}
	v.checkClosed()
	copy(v.durable[:v.hi], v.volatile[:v.hi])
	if v.size < v.hi {
		// The barrier makes an earlier shrink durable: reboot sizes
		// from hi, so hi tracks the synced size downward too.
		v.hi = v.size
	}
	v.unsynced = false
	return nil
}

func (v *memVFS) Truncate(size int64) error {
	if v.failOps > 0 {
		v.failOps--
		return errTransient
	}
	if v.step() {
		return errCrashed
	}
	v.grow(size)
	if size < v.size {
		for i := size; i < v.size; i++ {
			v.volatile[i] = 0
		}
		v.forgetClosed(size, v.size-size)
	}
	v.size = size
	return nil
}

// Map returns a LIVE alias of the page-cache view — matching real mmap,
// where the mapping reflects writes whether or not they are synced.
// Post-crash reads happen only through reboot(), which sees durable.
func (v *memVFS) Map(maxSize int64) ([]byte, error) {
	if maxSize > v.maxSize {
		return nil, fmt.Errorf("memVFS: map %d beyond capacity %d", maxSize, v.maxSize)
	}
	return v.volatile[:maxSize], nil
}

func (v *memVFS) Unmap(m []byte) error { return nil }

// OSPageSize is 4096 in the model — the smallest real granularity, so
// every pager page size is window-eligible; the alignment guard's own
// test drives a larger value through memVFSBigPage.
func (v *memVFS) OSPageSize() int64 {
	if v.osPage != 0 {
		return v.osPage
	}
	return 4096
}

// WindowOpen models the map-write window over the live volatile alias:
// the mapping IS the page-cache view, so window writes land unsynced
// exactly like real map writes — lost at a crash unless a Sync flushed
// them. The fallocate is one effectful op that extends the size like
// the real thing; a re-opened range drops its closed snapshot.
func (v *memVFS) WindowOpen(m []byte, off, length int64) error {
	if v.noWindows {
		return errTransient
	}
	if v.step() {
		return errCrashed
	}
	v.grow(off + length)
	if off+length > v.size {
		v.size = off + length
	}
	v.unsynced = true
	v.openWins++
	if v.openRanges == nil {
		v.openRanges = map[[2]int64]bool{}
	}
	v.openRanges[[2]int64{off, length}] = true
	v.forgetClosed(off, length)
	return nil
}

// forgetClosed drops closed-window snapshots overlapping [off, off+n):
// pwrite bypasses mapping protection (a reused page is legitimately
// rewritten by a later batch's slab path), a re-opened window is
// writable again, and a truncate-shrink zeroes the tail.
func (v *memVFS) forgetClosed(off, n int64) {
	for i := 0; i < len(v.closed); {
		c := v.closed[i]
		if c.off < off+n && off < c.off+int64(len(c.snap)) {
			v.closed = append(v.closed[:i], v.closed[i+1:]...)
			continue
		}
		i++
	}
}

// WindowClose is protection-only in the real vfs; the model snapshots
// the range so a later Sync can notice a write after close.
func (v *memVFS) WindowClose(m []byte, off, length int64) error {
	if v.failClose > 0 {
		v.failClose--
		return errTransient
	}
	if !v.openRanges[[2]int64{off, length}] {
		panic(fmt.Sprintf("memVFS: WindowClose [%d,+%d) names no open window", off, length))
	}
	delete(v.openRanges, [2]int64{off, length})
	v.openWins--
	if v.crashed {
		return errCrashed
	}
	v.closed = append(v.closed, closedWin{off: off, snap: append([]byte(nil), v.volatile[off:off+length]...)})
	return nil
}

// checkClosed flags any closed window whose bytes changed since its
// close — the protection violation the real mapping would fault on.
func (v *memVFS) checkClosed() {
	for _, c := range v.closed {
		if !bytes.Equal(c.snap, v.volatile[c.off:c.off+int64(len(c.snap))]) {
			v.wroteAfterClose = true
		}
	}
}

func (v *memVFS) Size() (int64, error) {
	if v.failSize {
		v.failSize = false
		return 0, errTransient
	}
	return v.size, nil
}

func (v *memVFS) Close() error { return nil }

// corrupt flips one byte in BOTH layers — the only sound way to model
// at-rest damage now that mappings alias the volatile layer; a
// single-layer flip would silently test nothing.
func (v *memVFS) corrupt(off int64) {
	v.durable[off] ^= 0xff
	v.volatile[off] ^= 0xff
}

// reset zeroes the written range for harness reuse (benchmarks).
func (v *memVFS) reset() {
	clear(v.durable[:v.hi])
	clear(v.volatile[:v.hi])
	v.hi, v.size, v.ops, v.crashed = 0, 0, 0, false
}

// reboot returns a fresh vfs over the durable image — what a crash and
// restart would find. The volatile (page-cache) layer is discarded.
func (v *memVFS) reboot() *memVFS {
	nv := newMemVFS()
	copy(nv.durable[:v.hi], v.durable[:v.hi])
	copy(nv.volatile[:v.hi], v.durable[:v.hi])
	nv.hi = v.hi
	nv.size = v.hi
	return nv
}

// liveVFS returns a pass-through (never crashing) memVFS view sharing
// state — but memVFS is single-owner; tests construct fresh pagers per
// phase instead.

// writePage builds a recognizable single-page payload.
func payload(pageSize int, gen, idx int) []byte {
	b := make([]byte, pageSize)
	for i := range b {
		b[i] = byte(gen*31 + idx*7 + i)
	}
	copy(b[0:], fmt.Sprintf("gen%03d-idx%03d", gen, idx))
	return b
}

// commitGen runs one commit: allocate two pages with generation-tagged
// contents, commit with the first as root. Returns the root id.
func commitGen(t *testing.T, p *Pager, gen int) (node.PageID, error) {
	t.Helper()
	id, buf := p.AllocRun(2)
	copy(buf[:p.PageSize()], payload(p.PageSize(), gen, 0))
	copy(buf[p.PageSize():], payload(p.PageSize(), gen, 1))
	return id, p.Commit(id)
}

// checkState verifies that the recovered pager names a consistent
// committed state: its root's pages carry exactly that generation's
// payloads and the meta agrees with itself.
// checkState also re-reads EVERY generation at or below the recovered
// one: append-only allocation must preserve all committed states — the
// copy-on-write witness at this tier.
func checkState(t *testing.T, p *Pager, genRoots map[node.PageID]int) int {
	t.Helper()
	root := p.Root()
	if root == 0 {
		if p.Meta().Seq != 0 {
			t.Fatalf("empty root with nonzero seq %d", p.Meta().Seq)
		}
		return -1
	}
	gen, ok := genRoots[root]
	if !ok {
		t.Fatalf("recovered root %d matches no committed generation", root)
	}
	for idx := 0; idx < 2; idx++ {
		got := p.Page(root + node.PageID(idx))
		if got == nil {
			t.Fatalf("gen %d page %d unreadable after recovery", gen, idx)
		}
		if !bytes.Equal(got, payload(p.PageSize(), gen, idx)) {
			t.Fatalf("gen %d page %d content mismatch after recovery", gen, idx)
		}
	}
	if p.Meta().HighWater < uint64(root)+2 {
		t.Fatalf("high water %d below the recovered root's pages", p.Meta().HighWater)
	}
	for r, g := range genRoots {
		if g > gen {
			continue
		}
		for idx := 0; idx < 2; idx++ {
			got := p.Page(r + node.PageID(idx))
			if got == nil || !bytes.Equal(got, payload(p.PageSize(), g, idx)) {
				t.Fatalf("older durable gen %d page %d lost or altered (recovered gen %d)", g, idx, gen)
			}
		}
	}
	return gen
}

// TestCrashScheduleEveryPoint drives a fixed three-commit workload and
// crashes at EVERY effectful operation index (with three tear points for
// the crashing write). After each crash, recovery must land on a
// consistent committed state — the newest fully durable generation or an
// older one, never a mix, never a loss of an older durable generation.
func TestCrashScheduleEveryPoint(t *testing.T) {
	for _, ps := range []int{4096, 8192} {
		t.Run(fmt.Sprintf("ps%d", ps), func(t *testing.T) { crashScheduleLap(t, ps) })
	}
}

func crashScheduleLap(t *testing.T, pageSize int) {
	// First, a golden run to count operations and record generation
	// roots.
	golden := newMemVFS()
	p, err := Open("", Options{PageSize: pageSize, MaxSize: 1 << 24, vfs: golden})
	if err != nil {
		t.Fatal(err)
	}
	genRoots := map[node.PageID]int{}
	rootsInOrder := []node.PageID{}
	for gen := 1; gen <= 3; gen++ {
		root, err := commitGen(t, p, gen)
		if err != nil {
			t.Fatal(err)
		}
		genRoots[root] = gen
		rootsInOrder = append(rootsInOrder, root)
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
			p, err := Open("", Options{PageSize: pageSize, MaxSize: 1 << 24, vfs: v})
			maxDurableGen := -1
			if err == nil {
				for gen := 1; gen <= 3; gen++ {
					if _, err := commitGen(t, p, gen); err != nil {
						break
					}
					maxDurableGen = gen
				}
			}
			// Reboot from the durable image and recover.
			rv := v.reboot()
			rp, err := Open("", Options{MaxSize: 1 << 24, vfs: rv})
			if err != nil {
				// Only a crash before the very first meta barrier may
				// leave no valid slot.
				if errors.Is(err, file.ErrNoValidMeta) && maxDurableGen == -1 {
					continue
				}
				t.Fatalf("crashAt %d tear %d: recovery failed: %v (max durable gen %d)",
					crashAt, tear, err, maxDurableGen)
			}
			gen := checkState(t, rp, genRoots)
			// Durability floor: a commit that RETURNED must survive.
			if gen < maxDurableGen {
				t.Fatalf("crashAt %d tear %d: recovered gen %d below durable gen %d",
					crashAt, tear, gen, maxDurableGen)
			}
			// And never a generation that was not fully committed.
			if gen > maxDurableGen {
				t.Fatalf("crashAt %d tear %d: recovered gen %d beyond durable gen %d",
					crashAt, tear, gen, maxDurableGen)
			}
		}
	}
}

// TestRecoveryPicksNewestSlot: both slots valid, differing seq — the
// newer wins; a torn newer slot falls back to the older.
func TestRecoveryPicksNewestSlot(t *testing.T) {
	v := newMemVFS()
	p, err := Open("", Options{PageSize: 4096, MaxSize: 1 << 24, vfs: v})
	if err != nil {
		t.Fatal(err)
	}
	r1, err := commitGen(t, p, 1)
	if err != nil {
		t.Fatal(err)
	}
	r2, err := commitGen(t, p, 2)
	if err != nil {
		t.Fatal(err)
	}
	if r1 == r2 {
		t.Fatal("roots must differ")
	}
	// Clean reboot: newest (gen 2) wins.
	rp, err := Open("", Options{PageSize: 4096, MaxSize: 1 << 24, vfs: v.reboot()})
	if err != nil {
		t.Fatal(err)
	}
	if rp.Root() != r2 {
		t.Fatalf("recovered root %d, want newest %d", rp.Root(), r2)
	}
	// Corrupt the newest slot in the durable image: fall back to gen 1.
	rv := v.reboot()
	slotOff := int64(rp.Meta().Seq%metaPages) * 4096
	rv.corrupt(slotOff + 20)
	rp2, err := Open("", Options{PageSize: 4096, MaxSize: 1 << 24, vfs: rv})
	if err != nil {
		t.Fatal(err)
	}
	if rp2.Root() != r1 {
		t.Fatalf("with the newest slot torn, recovered root %d, want %d", rp2.Root(), r1)
	}
}

// TestAbortRollsBack: an aborted batch leaves allocation and state at
// the committed frontier; reads of the aborted pages fail.
func TestAbortRollsBack(t *testing.T) {
	v := newMemVFS()
	p, err := Open("", Options{PageSize: 4096, MaxSize: 1 << 24, vfs: v})
	if err != nil {
		t.Fatal(err)
	}
	root, err := commitGen(t, p, 1)
	if err != nil {
		t.Fatal(err)
	}
	hw := p.highWater
	id, buf := p.AllocRun(3)
	copy(buf, []byte("doomed"))
	if p.Page(id) == nil {
		t.Fatal("writer must read its own uncommitted page")
	}
	p.Abort()
	if p.highWater != hw {
		t.Fatalf("high water %d after abort, want %d", p.highWater, hw)
	}
	if p.Page(id) != nil {
		t.Fatal("aborted page still readable")
	}
	if p.Root() != root {
		t.Fatal("abort disturbed the committed root")
	}
}

// TestPageBounds: the reachability guard — meta head, the allocation
// frontier, and beyond-file ids all return nil.
func TestPageBounds(t *testing.T) {
	v := newMemVFS()
	p, err := Open("", Options{PageSize: 4096, MaxSize: 1 << 24, vfs: v})
	if err != nil {
		t.Fatal(err)
	}
	if p.Page(0) != nil || p.Page(1) != nil {
		t.Fatal("meta head readable as a node page")
	}
	if p.Page(2) != nil {
		t.Fatal("unallocated page readable")
	}
	root, err := commitGen(t, p, 1)
	if err != nil {
		t.Fatal(err)
	}
	if p.Page(root) == nil {
		t.Fatal("committed page unreadable")
	}
	if p.Page(p.highWater) != nil {
		t.Fatal("frontier page readable")
	}
	if p.Page(1<<30) != nil {
		t.Fatal("wild id readable")
	}
}

// TestPageDigests: commits write the trailing XXH3-64; VerifyPage
// passes on intact pages, fails on a flipped byte, and the setting is a
// creation property adopted at reopen.
func TestPageDigests(t *testing.T) {
	v := newMemVFS()
	p, err := Open("", Options{PageSize: 4096, MaxSize: 1 << 24, Checksums: true, vfs: v})
	if err != nil {
		t.Fatal(err)
	}
	root, err := commitGen(t, p, 1)
	if err != nil {
		t.Fatal(err)
	}
	rp, err := Open("", Options{MaxSize: 1 << 24, vfs: v.reboot()})
	if err != nil {
		t.Fatal(err)
	}
	if !rp.Checksums() {
		t.Fatal("checksums flag not adopted at reopen")
	}
	if err := rp.VerifyPage(root); err != nil {
		t.Fatalf("intact page failed verification: %v", err)
	}
	// Flip one payload byte in the durable image: verification fails.
	rv := v.reboot()
	off := int64(root) * 4096
	rv.corrupt(off + 100)
	rp2, err := Open("", Options{MaxSize: 1 << 24, vfs: rv})
	if err != nil {
		t.Fatal(err)
	}
	if err := rp2.VerifyPage(root); !errors.Is(err, ErrPageDigest) {
		t.Fatalf("corrupt page verification: got %v, want ErrPageDigest", err)
	}
	// Open-batch pages verify as no-ops (digest written at commit).
	id, _ := rp2.AllocPage()
	if err := rp2.VerifyPage(id); err != nil {
		t.Fatalf("open-batch page: %v", err)
	}
}

// TestRecoveryNonDefaultPageSize is the slot-offset regression: a
// database created at 8 KiB whose newest commit sits in slot B must
// recover that commit when reopened with PageSize 0 — slot B's offset
// is file state, learned from slot A, never assumed from the options.
func TestRecoveryNonDefaultPageSize(t *testing.T) {
	v := newMemVFS()
	p, err := Open("", Options{PageSize: 8192, MaxSize: 1 << 24, vfs: v})
	if err != nil {
		t.Fatal(err)
	}
	root, err := commitGen(t, p, 1) // seq 1 -> slot B at offset 8192
	if err != nil {
		t.Fatal(err)
	}
	rp, err := Open("", Options{MaxSize: 1 << 24, vfs: v.reboot()})
	if err != nil {
		t.Fatal(err)
	}
	if rp.PageSize() != 8192 {
		t.Fatalf("recovered page size %d, want 8192", rp.PageSize())
	}
	if rp.Root() != root {
		t.Fatalf("recovered root %d, want %d — the slot-B commit vanished", rp.Root(), root)
	}
	// The torn-slot-A corner: damage A durably; the probe must still
	// find slot B at 8192.
	rv := v.reboot()
	rv.corrupt(9)
	rp2, err := Open("", Options{MaxSize: 1 << 24, vfs: rv})
	if err != nil {
		t.Fatal(err)
	}
	if rp2.Root() != root {
		t.Fatalf("with slot A torn, recovered root %d, want %d", rp2.Root(), root)
	}
}

// TestForgedSlotCannotOutrankValidA: with slot A valid and the true
// slot B torn, planted fake-slot bytes inside a committed page (an
// overflow-follower shape: headerless consumer content) must NOT be
// taken as slot B — recovery lands on A.
func TestForgedSlotCannotOutrankValidA(t *testing.T) {
	v := newMemVFS()
	p, err := Open("", Options{PageSize: 4096, MaxSize: 1 << 24, vfs: v})
	if err != nil {
		t.Fatal(err)
	}
	// Two commits: seq 2 lives in slot A (offset 0), the newest state.
	if _, err := commitGen(t, p, 1); err != nil {
		t.Fatal(err)
	}
	rootA, err := commitGen(t, p, 2)
	if err != nil {
		t.Fatal(err)
	}
	rv := v.reboot()
	// Tear the true slot B (seq 1, offset 4096).
	rv.corrupt(4096 + 9)
	// Plant a fabricated slot with a huge seq inside a committed page at
	// offset 8192 (page id 2 — consumer-writable bytes in real files).
	forged := make([]byte, file.SlotSize)
	file.EncodeMeta(forged, file.Meta{Version: file.FormatVersion,
		PageSize: 8192, Seq: 999, HighWater: 4, Root: 2})
	copy(rv.durable[8192:], forged)
	copy(rv.volatile[8192:], forged)
	rp, err := Open("", Options{MaxSize: 1 << 24, vfs: rv})
	if err != nil {
		t.Fatal(err)
	}
	if rp.Meta().Seq == 999 {
		t.Fatal("forged slot adopted")
	}
	if rp.Root() != rootA {
		t.Fatalf("recovered root %d, want slot A's %d", rp.Root(), rootA)
	}
	// And in the A-invalid probe case, a forged slot whose PageSize does
	// not match its offset is rejected too.
	rv2 := v.reboot()
	rv2.corrupt(9)                   // slot A torn
	rv2.corrupt(4096 + 9)            // true B torn
	copy(rv2.durable[8192:], forged) // forged claims PageSize 8192 at offset 8192!
	copy(rv2.volatile[8192:], forged)
	// PageSize==offset holds for the forgery here, so it CAN be adopted —
	// this is the documented both-slots-torn residue. Assert only that a
	// mismatched forgery is rejected: re-plant claiming 4096.
	forged2 := make([]byte, file.SlotSize)
	file.EncodeMeta(forged2, file.Meta{Version: file.FormatVersion,
		PageSize: 4096, Seq: 999, HighWater: 4, Root: 2})
	copy(rv2.durable[8192:], forged2)
	copy(rv2.volatile[8192:], forged2)
	if _, err := Open("", Options{MaxSize: 1 << 24, vfs: rv2}); err == nil {
		t.Fatal("both-slots-torn with only a mismatched forgery must fail recovery, not adopt it")
	}
}

// TestShadowCoW: the copy-on-write primitive — the shadow starts as a
// byte copy, mutates independently, and the source page's committed
// bytes survive the shadow's commit.
func TestShadowCoW(t *testing.T) {
	v := newMemVFS()
	p, err := Open("", Options{PageSize: 4096, MaxSize: 1 << 24, vfs: v})
	if err != nil {
		t.Fatal(err)
	}
	root, err := commitGen(t, p, 1)
	if err != nil {
		t.Fatal(err)
	}
	nid, buf, err := p.Shadow(root)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(buf, payload(4096, 1, 0)) {
		t.Fatal("shadow does not start as a byte copy")
	}
	copy(buf, "mutated-shadow")
	if !bytes.Equal(p.Page(root), payload(4096, 1, 0)) {
		t.Fatal("mutating the shadow disturbed the source")
	}
	if err := p.Commit(nid); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(p.Page(root), payload(4096, 1, 0)) {
		t.Fatal("source page altered after the shadow committed")
	}
	if string(p.Page(nid)[:14]) != "mutated-shadow" {
		t.Fatal("shadowed content lost")
	}
	if _, _, err := p.Shadow(1 << 30); err == nil {
		t.Fatal("shadow of an unreadable page must error")
	}
	// Shadow then Abort: the committed source survives, the shadow dies;
	// a batch-local source and its shadow die together.
	sid, _, err := p.Shadow(nid)
	if err != nil {
		t.Fatal(err)
	}
	bid, bbuf := p.AllocPage()
	bbuf[0] = 0x42
	bsid, _, err := p.Shadow(bid)
	if err != nil {
		t.Fatal(err)
	}
	p.Abort()
	if p.Page(sid) != nil || p.Page(bid) != nil || p.Page(bsid) != nil {
		t.Fatal("aborted shadow or batch-local pages still readable")
	}
	if string(p.Page(nid)[:14]) != "mutated-shadow" {
		t.Fatal("committed source disturbed by aborted shadows")
	}
}

// BenchmarkCommitOS measures the real commit path — fsync-bound — over
// a temp file: the number that matters for the write-path budget.
func BenchmarkCommitOS(b *testing.B) {
	for _, pages := range []int{1, 8, 64} {
		b.Run(fmt.Sprintf("run%d", pages), func(b *testing.B) {
			// NOT b.TempDir(): TMPDIR is tmpfs on the bench box, where
			// fsync is a lie. The working directory sits on the real
			// filesystem.
			dir, err := os.MkdirTemp(".", "pagerbench")
			if err != nil {
				b.Fatal(err)
			}
			defer os.RemoveAll(dir)
			p, err := Open(dir+"/bench.pando", Options{PageSize: 4096, MaxSize: 1 << 32})
			if err != nil {
				b.Fatal(err)
			}
			defer p.Close()
			for b.Loop() {
				id, buf := p.AllocRun(pages)
				buf[0] = 1
				if err := p.Commit(id); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkPageRead: the mapped read path (bounds checks + slice
// arithmetic — the per-descent-step pager cost).
func BenchmarkPageRead(b *testing.B) {
	v := newMemVFS()
	p, err := Open("", Options{PageSize: 4096, MaxSize: 1 << 24, vfs: v})
	if err != nil {
		b.Fatal(err)
	}
	id, buf := p.AllocRun(64)
	buf[0] = 1
	if err := p.Commit(id); err != nil {
		b.Fatal(err)
	}
	var sink byte
	for i := 0; b.Loop(); i++ {
		pg := p.Page(id + node.PageID(i%64))
		sink += pg[0]
	}
	_ = sink
}

// BenchmarkShadow: the CoW copy cost per page.
func BenchmarkShadow(b *testing.B) {
	v := newMemVFS()
	p, err := Open("", Options{PageSize: 4096, MaxSize: 1 << 24, vfs: v})
	if err != nil {
		b.Fatal(err)
	}
	id, buf := p.AllocRun(1)
	buf[0] = 1
	if err := p.Commit(id); err != nil {
		b.Fatal(err)
	}
	i := 0
	for b.Loop() {
		if i++; i%256 == 0 {
			b.StopTimer()
			v.reset()
			if p, err = Open("", Options{PageSize: 4096, MaxSize: 1 << 24, vfs: v}); err != nil {
				b.Fatal(err)
			}
			id, buf = p.AllocRun(1)
			buf[0] = 1
			if err := p.Commit(id); err != nil {
				b.Fatal(err)
			}
			b.StartTimer()
		}
		if _, _, err := p.Shadow(id); err != nil {
			b.Fatal(err)
		}
	}
}

// TestVersionGate: a coherent future-version file refuses by name; a
// slot torn in its version bytes must NOT mask a valid sibling.
func TestVersionGate(t *testing.T) {
	v := newMemVFS()
	p, err := Open("", Options{PageSize: 4096, MaxSize: 1 << 24, vfs: v})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := commitGen(t, p, 1); err != nil {
		t.Fatal(err)
	}
	// Torn version byte in slot A, valid slot B: recovery succeeds.
	rv := v.reboot()
	rv.corrupt(8) // version field
	if _, err := Open("", Options{MaxSize: 1 << 24, vfs: rv}); err != nil {
		t.Fatalf("torn version byte masked the valid sibling: %v", err)
	}
	// Both slots claim version 2 with intact magic: refuse by name.
	rv2 := v.reboot()
	for _, off := range []int64{0, 4096} {
		copy(rv2.durable[off:], magicBytes())
		copy(rv2.volatile[off:], magicBytes())
		rv2.durable[off+8] = 2
		rv2.volatile[off+8] = 2
	}
	_, err = Open("", Options{MaxSize: 1 << 24, vfs: rv2})
	if err == nil || !bytes.Contains([]byte(err.Error()), []byte("format version 2")) {
		t.Fatalf("future-version file: got %v, want refusal naming version 2", err)
	}
	// Fully-torn slot A (magic destroyed) beside a v2 slot B: the probe
	// must preserve the version evidence and refuse by name, not
	// misdiagnose as torn.
	rv3 := v.reboot()
	for i := int64(0); i < 8; i++ {
		rv3.corrupt(i) // slot A's magic
	}
	copy(rv3.durable[4096:], magicBytes())
	copy(rv3.volatile[4096:], magicBytes())
	rv3.durable[4096+8] = 2
	rv3.volatile[4096+8] = 2
	_, err = Open("", Options{MaxSize: 1 << 24, vfs: rv3})
	if err == nil || !bytes.Contains([]byte(err.Error()), []byte("format version 2")) {
		t.Fatalf("torn-A + v2-B: got %v, want refusal naming version 2", err)
	}
}

func magicBytes() []byte { return []byte{'p', 'a', 'n', 'd', 'o', 0, 'd', 'b'} }

// releaseWorkload is the schedule-swept releasing sequence: seed a
// generation, retire a fat contiguous tail, drain+arm+commit (the
// release rides this commit's slot in every-commit sync), then one
// more ordinary commit. Returns the last successfully committed gen.
func releaseWorkload(t *testing.T, p *Pager) int {
	t.Helper()
	last := -1
	root1, err := commitGen(t, p, 1)
	if err != nil {
		return last
	}
	last = 1
	tail := make([]node.PageID, 0, 40)
	first, _ := p.AllocRun(40)
	for i := 0; i < 40; i++ {
		tail = append(tail, first+node.PageID(i))
	}
	// The run is dirty batch state; commit it referenced-by-nothing,
	// then retire it so a real free tail exists.
	if err := p.Commit(root1); err != nil {
		return last
	}
	last = 2
	p.Retire(tail...)
	if err := p.Commit(root1); err != nil {
		return last
	}
	last = 3
	// Release rounds: the retire commit's own log segments pin the
	// file top at first; lowest-first reuse migrates them down within
	// a couple of arm+commit cycles until the tail frees.
	for r := 0; r < 4; r++ {
		p.MaintDrainLog()
		p.ArmRelease()
		if _, err := commitGen(t, p, 4); err != nil {
			return last
		}
		last = 4
	}
	if _, err := commitGen(t, p, 5); err != nil {
		return last
	}
	return 5
}

// TestReleaseCrashSchedule: power loss at EVERY operation across a
// frontier-lowering sequence — recovery must always land on a
// consistent state: a readable root, no quarantine (the unsynced-lost
// model plus commit ordering never tears the chain), and a working
// engine afterward (a further commit and, when armed, a further
// release both succeed).
func TestReleaseCrashSchedule(t *testing.T) {
	golden := newMemVFS()
	p, err := Open("", Options{MaxSize: 1 << 24, vfs: golden})
	if err != nil {
		t.Fatal(err)
	}
	if got := releaseWorkload(t, p); got != 5 {
		t.Fatalf("golden run stopped at gen %d", got)
	}
	if p.ReleasedPages() == 0 {
		t.Fatal("golden run released nothing; the schedule exercises no release")
	}
	totalOps := golden.ops
	for crashAt := 0; crashAt < totalOps; crashAt++ {
		for _, tear := range []int{0, 13, 1 << 20} {
			v := newMemVFS()
			v.crashAt = crashAt
			v.tearAt = tear
			p, err := Open("", Options{MaxSize: 1 << 24, vfs: v})
			if err == nil {
				releaseWorkload(t, p)
			}
			rv := v.reboot()
			rp, err := Open("", Options{MaxSize: 1 << 24, vfs: rv})
			if err != nil {
				if errors.Is(err, file.ErrNoValidMeta) {
					continue // crashed before the first slot barrier
				}
				t.Fatalf("crashAt=%d tear=%d: recovery failed: %v", crashAt, tear, err)
			}
			if q := rp.Quarantined(); q != 0 {
				t.Fatalf("crashAt=%d tear=%d: crash quarantined %d segments", crashAt, tear, q)
			}
			if root := rp.Root(); root != 0 {
				b := rp.Page(root)
				if b == nil {
					t.Fatalf("crashAt=%d tear=%d: recovered root %d unreadable", crashAt, tear, root)
				}
			}
			// The recovered engine still works, releases included.
			rp.MaintDrainLog()
			rp.ArmRelease()
			if _, err := commitGen(t, rp, 9); err != nil {
				t.Fatalf("crashAt=%d tear=%d: post-recovery commit: %v", crashAt, tear, err)
			}
			rp.Abort()
		}
	}
}
