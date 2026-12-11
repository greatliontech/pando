package pager

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"runtime"
	"slices"
	"testing"

	"github.com/greatliontech/pando/internal/file"
	"github.com/greatliontech/pando/internal/node"
)

// memVFS is the fault-injecting in-memory VFS: it counts effectful
// operations and can crash (fail permanently) at the nth one, tearing
// the in-flight Pwrite at an arbitrary byte boundary. Sync barriers
// model volatile-vs-durable: unsynced writes may be lost at a crash.
//
// Crash policies: the default reboot() loses every unsynced write
// (the durable-image restore — one legal outcome and the simplest);
// rebootSubset() models SUBSET PERSISTENCE — each dirty 4 KiB page
// independently persists, is lost, or tears at a byte boundary,
// deterministically per seed — under which the crash property is
// gen in [maxDurableGen, attempted gens] with full consistency
// (early data persistence is harmless: copy-on-write pages are
// unreferenced until their meta lands; early meta persistence is an
// early commit — the slot is written only after its data's barrier;
// a torn slot falls to the digest). The godst tier models the same
// policy pair via Options.CrashTear. One remaining deliberate
// optimism: truncate growth
// is modeled as immediately durable (real filesystems may revert the
// size — harmless here because a durable meta naming grown state
// implies a completed barrier, whose contract covers size).
// Truncate SHRINK follows the volatile rule: the shrink is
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

	ops    int // effectful operations performed
	pwrote int // total bytes accepted by Pwrite (write-amp oracle)
	// dirty tracks the 4 KiB pages written since the last Sync — the
	// writeback units whose persistence is undecided at a crash. The
	// default reboot() loses them all (the durable-image policy);
	// rebootSubset() draws each page's fate independently (persist,
	// lose, or tear at a byte boundary), the memVFS mirror of the
	// godst tier's CrashTear model.
	dirty     map[int64]struct{}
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
	// into a window after its close (a SIGSEGV on the real VFS). The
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
	removed    bool // Remove was called (a refused creation's undo)
	// The fsyncgate knobs: after skipSyncs barriers pass, the next
	// failSyncs barriers fail with a transient error AND drop every
	// dirty page from the writeback set — the kernel's contract since
	// Linux 4.13 — so a retried barrier succeeds over pages that never
	// reached the durable layer unless something wrote them again.
	skipSyncs int
	failSyncs int
}

type closedWin struct {
	off  int64
	snap []byte
}

// failNext makes the next n effectful operations fail transiently —
// the error path without the crash (Commit retry tests).
func (v *memVFS) failNext(n int) { v.failOps = n }

type memVFSErr string

func (e memVFSErr) Error() string { return string(e) }

const (
	errTransient memVFSErr = "memVFS: transient failure"
	errCrashed   memVFSErr = "memVFS: crashed"
)

func newMemVFS() *memVFS { return newMemVFSSized(1 << 24) }

// newMemVFSSized backs the few benchmarks whose workloads outgrow the
// default 16 MiB bubble (a measured-divergence arm fails LOUDLY at
// the capacity rather than silently truncating).
func newMemVFSSized(capacity int64) *memVFS {
	return &memVFS{
		crashAt:  -1,
		maxSize:  capacity,
		durable:  make([]byte, capacity),
		volatile: make([]byte, capacity),
		dirty:    map[int64]struct{}{},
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
		v.markDirty(off, int64(n))
		return errCrashed
	}
	v.ops++
	v.grow(off + int64(len(b)))
	copy(v.volatile[off:], b)
	v.markDirty(off, int64(len(b)))
	v.forgetClosed(off, int64(len(b)))
	v.unsynced = true
	return nil
}

// pageRange clamps dirty page pg to the written extent — the ONE
// home of the page/hi clamp its per-page copy sites (Sync's dirty
// writeback, rebootSubset's draws) share; reboot copies [:hi]
// wholesale and needs none.
func (v *memVFS) pageRange(pg int64) (lo, hi int64, ok bool) {
	lo, hi = pg*4096, (pg+1)*4096
	if lo >= v.hi {
		return 0, 0, false
	}
	if hi > v.hi {
		hi = v.hi
	}
	return lo, hi, true
}

// markDirty records the written range's 4 KiB pages as
// writeback-undecided until the next Sync.
func (v *memVFS) markDirty(off, n int64) {
	if n <= 0 {
		return
	}
	for pg := off / 4096; pg <= (off+n-1)/4096; pg++ {
		v.dirty[pg] = struct{}{}
	}
}

func (v *memVFS) Sync() error {
	if v.step() {
		return errCrashed
	}
	if v.skipSyncs > 0 {
		v.skipSyncs--
	} else if v.failSyncs > 0 {
		v.failSyncs--
		// Dropped, not deferred: the pages stay in volatile (a later
		// read serves them) and leave the writeback set; only a fresh
		// write puts one back. Pages under an open window stay
		// dropped too — a store through the mapping is not a write
		// event that dirties a dropped page, the stricter model.
		clear(v.dirty)
		return errTransient
	}
	if v.openWins > 0 {
		v.syncedOpenWindows = true
	}
	v.checkClosed()
	// Writeback is DIRTY-PAGE granular, like the real page cache — the
	// dirty ledger is load-bearing here exactly as it is for the
	// subset-persistence draws: a write channel that skipped marking
	// would leave durable stale past this barrier and fail recovery
	// in the crash sweeps. (A whole-file copy here once cost O(file)
	// per barrier and drowned every benchmark over this VFS.)
	for pg := range v.dirty {
		if lo, hi, ok := v.pageRange(pg); ok {
			copy(v.durable[lo:hi], v.volatile[lo:hi])
		}
	}
	clear(v.dirty)
	// Pages under a still-open window stay dirty ACROSS the barrier:
	// the mapping can redirty them at any moment (a mid-batch
	// checkpoint legitimately syncs with a window open), so clearing
	// them would let a later barrier miss post-sync window writes —
	// the whole-file copy this writeback replaced masked exactly
	// that hole, in the subset draws too.
	for r := range v.openRanges {
		v.markDirty(r[0], r[1])
	}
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
		// The zeroed tail is a WRITE: it must reach durable at the
		// next barrier, or a shrink-then-regrow would read
		// pre-truncate bytes post-crash where a real filesystem
		// serves zeros — dirty-granular Sync propagates only what
		// the ledger names.
		v.markDirty(size, v.size-size)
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
	// Window writes bypass Pwrite — they land through the mapping
	// alias — so the dirty ledger marks the WHOLE range at open: any
	// open-window byte may be written at any moment. Conservative, not
	// lossy: an untouched page's volatile bytes equal its durable ones
	// (or it was already dirty), so its subset draw is a no-op. The
	// property this line carries: the subset draws can DIVERGE from
	// the all-lost image for window bytes — a subset model that can
	// never diverge is silently degenerate (pinned per channel by
	// TestSubsetModelCoversWindowWrites).
	v.markDirty(off, length)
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

// WindowClose is protection-only in the real VFS; the model snapshots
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

// Remove records the creation's undo; the model has no name to unlink.
func (v *memVFS) Remove() error { v.removed = true; return nil }

// Install is a no-op: the model has no path to publish under.
func (v *memVFS) Install() error { return nil }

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
	clear(v.dirty)
	v.closed, v.openRanges = nil, nil
	v.openWins = 0
	v.hi, v.size, v.ops, v.crashed = 0, 0, 0, false
}

// reboot returns a fresh VFS over the durable image — what a crash and
// restart would find. The volatile (page-cache) layer is discarded.
func (v *memVFS) reboot() *memVFS {
	nv := newMemVFSSized(v.maxSize)
	copy(nv.durable[:v.hi], v.durable[:v.hi])
	copy(nv.volatile[:v.hi], v.durable[:v.hi])
	nv.hi = v.hi
	nv.size = v.hi
	return nv
}

// rebootSubset reboots under SUBSET PERSISTENCE: each dirty page
// independently persisted whole, lost, or torn at a byte boundary —
// drawn deterministically from subsetSeed — before the durable image
// is adopted. The synced portion of the image is untouched (only
// DIRTY pages have undecided fates), so every durability floor the
// all-lost reboot guarantees still holds; what varies is how much
// MORE persisted. Mapped writes share the same page-cache model:
// their bytes live in volatile like any Pwrite's, and their pages
// enter the dirty ledger when their window opens (WindowOpen).
// Harness cap: each sweep samples a handful of seeds out of up to
// 3^|dirty| persistence subsets per crash point.
func (v *memVFS) rebootSubset(subsetSeed uint64) *memVFS {
	nv := newMemVFSSized(v.maxSize)
	copy(nv.durable[:v.hi], v.durable[:v.hi])
	// Deterministic per (seed, page): a small xorshift chain, drawn in
	// sorted page order so the outcome is a pure function of the seed
	// and the dirty set.
	pages := make([]int64, 0, len(v.dirty))
	for pg := range v.dirty {
		pages = append(pages, pg)
	}
	slices.Sort(pages)
	rng := subsetSeed*2654435761 + 0x9E3779B97F4A7C15
	if rng == 0 {
		// xorshift's absorbing state: an unlucky seed would silently
		// degenerate every draw to "lost" (the all-lost policy).
		rng = 1
	}
	draw := func(n int64) int64 {
		rng ^= rng << 13
		rng ^= rng >> 7
		rng ^= rng << 17
		return int64(rng % uint64(n))
	}
	for _, pg := range pages {
		lo, hi, ok := v.pageRange(pg)
		if !ok {
			continue
		}
		switch draw(3) {
		case 0:
			// lost: the durable image stands
		case 1:
			copy(nv.durable[lo:hi], v.volatile[lo:hi]) // persisted whole
		case 2:
			k := draw(hi - lo + 1) // torn at a byte boundary
			copy(nv.durable[lo:lo+k], v.volatile[lo:lo+k])
		}
	}
	copy(nv.volatile[:v.hi], nv.durable[:v.hi])
	nv.hi = v.hi
	nv.size = v.hi
	return nv
}

// TestMemVFSShrinkZerosDurable pins the harness model on the
// shrink-then-regrow path: a truncate shrink's zeroed tail is a
// WRITE, so after the barrier the durable image — and any post-crash
// reboot — reads zeros there, exactly as a real filesystem serves a
// re-grown hole. Dirty-granular writeback once missed this: durable
// kept pre-truncate bytes and a post-crash read served a plausible
// stale page instead of zeros.
func TestMemVFSShrinkZerosDurable(t *testing.T) {
	v := newMemVFS()
	if err := v.Truncate(8192); err != nil {
		t.Fatal(err)
	}
	blk := make([]byte, 8192)
	for i := range blk {
		blk[i] = 0xAA
	}
	if err := v.Pwrite(blk, 0); err != nil {
		t.Fatal(err)
	}
	if err := v.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := v.Truncate(4096); err != nil {
		t.Fatal(err)
	}
	if err := v.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := v.Truncate(12288); err != nil {
		t.Fatal(err)
	}
	if err := v.Sync(); err != nil {
		t.Fatal(err)
	}
	if got := v.durable[4096]; got != 0 {
		t.Fatalf("durable re-grown hole reads %#x, want 0", got)
	}
	if got := v.reboot().volatile[4096]; got != 0 {
		t.Fatalf("post-crash re-grown hole reads %#x, want 0", got)
	}
}

// liveVFS returns a pass-through (never crashing) memVFS view sharing
// state — but memVFS is single-owner; tests construct fresh pagers per
// phase instead.

// writePage builds a recognizable single-page payload.
func payload(unitSize int, gen, idx int) []byte {
	b := make([]byte, unitSize)
	for i := range b {
		b[i] = byte(gen*31 + idx*7 + i)
	}
	copy(b[0:], fmt.Sprintf("gen%03d-idx%03d", gen, idx))
	return b
}

// commitGen runs one commit: allocate two pages with generation-tagged
// contents, commit with the first as root. Returns the root id.
func commitGen(t *testing.T, p *Pager, gen int) (node.UnitID, error) {
	t.Helper()
	id, buf := p.AllocRun(2)
	copy(buf[:p.UnitSize()], payload(p.UnitSize(), gen, 0))
	copy(buf[p.UnitSize():], payload(p.UnitSize(), gen, 1))
	return id, p.Commit(id)
}

// checkState verifies that the recovered pager names a consistent
// committed state: its root's pages carry exactly that generation's
// payloads and the meta agrees with itself.
// checkState also re-reads EVERY generation at or below the recovered
// one: append-only allocation must preserve all committed states — the
// copy-on-write witness at this tier.
func checkState(t *testing.T, p *Pager, genRoots map[node.UnitID]int) int {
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
		got := p.Run(root+node.UnitID(idx), 1)
		if got == nil {
			t.Fatalf("gen %d page %d unreadable after recovery", gen, idx)
		}
		if !bytes.Equal(got, payload(p.UnitSize(), gen, idx)) {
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
			got := p.Run(r+node.UnitID(idx), 1)
			if got == nil || !bytes.Equal(got, payload(p.UnitSize(), g, idx)) {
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
	crashScheduleLap(t)
}

func crashScheduleLap(t *testing.T) {
	// First, a golden run to count operations and record generation
	// roots.
	golden := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: golden})
	if err != nil {
		t.Fatal(err)
	}
	genRoots := map[node.UnitID]int{}
	rootsInOrder := []node.UnitID{}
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
			p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v})
			maxDurableGen := -1
			if err == nil {
				for gen := 1; gen <= 3; gen++ {
					if _, err := commitGen(t, p, gen); err != nil {
						break
					}
					maxDurableGen = gen
				}
			}
			// Reboot from the durable image and recover — through Open:
			// a 0-byte image (the model's crash before the first slot;
			// at an OS path the install keeps such a file off it) is
			// no store, which the reboot refuses rather than creates
			// over.
			rv := v.reboot()
			rp, err := Open("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: rv})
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
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v})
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
	rp, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v.reboot()})
	if err != nil {
		t.Fatal(err)
	}
	if rp.Root() != r2 {
		t.Fatalf("recovered root %d, want newest %d", rp.Root(), r2)
	}
	// Corrupt the newest slot in the durable image: fall back to gen 1.
	// The first commit lands in slot A, so seq s sits at index (s+1)%2.
	rv := v.reboot()
	slotOff := int64((rp.Meta().Seq+1)%2) * file.SlotBOffset
	rv.corrupt(slotOff + 20)
	rp2, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: rv})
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
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v})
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
	if p.Run(id, 1) == nil {
		t.Fatal("writer must read its own uncommitted page")
	}
	p.Abort()
	if p.highWater != hw {
		t.Fatalf("high water %d after abort, want %d", p.highWater, hw)
	}
	if p.Run(id, 1) != nil {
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
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	if p.Run(0, 1) != nil || p.Run(1, 1) != nil {
		t.Fatal("meta head readable as a node page")
	}
	if p.Run(2, 1) != nil {
		t.Fatal("unallocated page readable")
	}
	root, err := commitGen(t, p, 1)
	if err != nil {
		t.Fatal(err)
	}
	if p.Run(root, 1) == nil {
		t.Fatal("committed page unreadable")
	}
	if p.Run(p.highWater, 1) != nil {
		t.Fatal("frontier page readable")
	}
	if p.Run(1<<30, 1) != nil {
		t.Fatal("wild id readable")
	}
}

// TestPageDigests: commits write the trailing XXH3-64; VerifyPage
// passes on intact pages, fails on a flipped byte, and the setting is a
// creation property adopted at reopen.
func TestPageDigests(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, Checksums: true, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	root, err := commitGen(t, p, 1)
	if err != nil {
		t.Fatal(err)
	}
	rp, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v.reboot()})
	if err != nil {
		t.Fatal(err)
	}
	if !rp.Checksums() {
		t.Fatal("checksums flag not adopted at reopen")
	}
	if _, err := rp.Frame(root, 1); err != nil {
		t.Fatalf("intact page failed verification: %v", err)
	}
	// Flip one payload byte in the durable image: verification fails.
	rv := v.reboot()
	off := int64(root) * 4096
	rv.corrupt(off + 100)
	rp2, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: rv})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rp2.Frame(root, 1); !errors.Is(err, ErrPageDigest) {
		t.Fatalf("corrupt page verification: got %v, want ErrPageDigest", err)
	}
	// Open-batch pages verify as no-ops (digest written at commit).
	id, _ := rp2.AllocRun(1)
	if _, err := rp2.Frame(id, 1); err != nil {
		t.Fatalf("open-batch page: %v", err)
	}
}

// TestRecoverySlotBAndTornSlotA pins slot-B recovery at its fixed
// offset when slot A is older or torn, and structural refusal when
// the recovered meta carries a foreign UnitSize.
func TestRecoverySlotBAndTornSlotA(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := commitGen(t, p, 1); err != nil { // seq 1 -> slot A
		t.Fatal(err)
	}
	root, err := commitGen(t, p, 2) // seq 2 -> slot B at its fixed offset
	if err != nil {
		t.Fatal(err)
	}
	rp, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v.reboot()})
	if err != nil {
		t.Fatal(err)
	}
	if rp.UnitSize() != UnitSize {
		t.Fatalf("recovered unit size %d, want %d", rp.UnitSize(), UnitSize)
	}
	if rp.Root() != root {
		t.Fatalf("recovered root %d, want %d — the slot-B commit vanished", rp.Root(), root)
	}
	// The torn-slot-A corner: damage A durably; slot B at its fixed
	// offset (4 KiB-disjoint from A) must recover.
	rv := v.reboot()
	rv.corrupt(9)
	rp2, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: rv})
	if err != nil {
		t.Fatal(err)
	}
	if rp2.Root() != root {
		t.Fatalf("with slot A torn, recovered root %d, want %d", rp2.Root(), root)
	}
	// Foreign Meta.UnitSize values refuse with ErrStructure on reopen.
	for _, badUnit := range []uint32{2048, 8192} {
		fv := v.reboot()
		m := rp.Meta()
		m.UnitSize = badUnit
		var slot [file.SlotSize]byte
		file.EncodeMeta(slot[:], m)
		copy(fv.durable[file.SlotBOffset:], slot[:])
		copy(fv.volatile[file.SlotBOffset:], slot[:])
		fv.corrupt(9) // tear slot A so slot B is the only candidate
		if _, err := Open("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: fv}); !errors.Is(err, node.ErrStructure) {
			t.Fatalf("reopen over Meta.UnitSize=%d: got %v, want ErrStructure", badUnit, err)
		}
	}
}

// TestForgedSlotCannotOutrankValidA: recovery reads the two FIXED
// slot offsets and nothing else, so planted fake-slot bytes inside a
// committed page (an overflow-follower shape: headerless consumer
// content) are never read — with the true slot B torn, recovery
// lands on A; with both torn, it refuses.
func TestForgedSlotCannotOutrankValidA(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	// Two commits: seq 1 lives in slot A (offset 0), seq 2 in slot B,
	// the newest state.
	rootA, err := commitGen(t, p, 1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := commitGen(t, p, 2); err != nil {
		t.Fatal(err)
	}
	rv := v.reboot()
	// Tear the true slot B (seq 2, offset 4096).
	rv.corrupt(4096 + 9)
	// Plant a fabricated slot with a huge seq inside a committed page at
	// offset 8192 (page id 2 — consumer-writable bytes in real files).
	forged := make([]byte, file.SlotSize)
	file.EncodeMeta(forged, file.Meta{Version: file.FormatVersion,
		UnitSize: 8192, Seq: 999, HighWater: 4, Root: 2})
	copy(rv.durable[8192:], forged)
	copy(rv.volatile[8192:], forged)
	rp, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: rv})
	if err != nil {
		t.Fatal(err)
	}
	if rp.Meta().Seq == 999 {
		t.Fatal("forged slot adopted")
	}
	if rp.Root() != rootA {
		t.Fatalf("recovered root %d, want slot A's %d", rp.Root(), rootA)
	}
	// With BOTH fixed slots torn, planted forgeries anywhere else are
	// INERT: recovery reads exactly two fixed offsets and nothing
	// else, so the old probe-era residue (a forgery adoptable in a
	// both-slots-torn file) is gone entirely — refusal is the only
	// outcome.
	rv2 := v.reboot()
	rv2.corrupt(9)                   // slot A torn
	rv2.corrupt(4096 + 9)            // true B torn
	copy(rv2.durable[8192:], forged) // planted forgery: never read
	copy(rv2.volatile[8192:], forged)
	if _, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: rv2}); err == nil {
		t.Fatal("both-slots-torn must fail recovery; the planted forgery is never read")
	}
}

// TestShadowCoW: the copy-on-write primitive — the shadow starts as a
// byte copy, mutates independently, and the source page's committed
// bytes survive the shadow's commit.
func TestShadowCoW(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	root, err := commitGen(t, p, 1)
	if err != nil {
		t.Fatal(err)
	}
	nid, buf, err := p.Shadow(root, 1)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(buf, payload(4096, 1, 0)) {
		t.Fatal("shadow does not start as a byte copy")
	}
	copy(buf, "mutated-shadow")
	if !bytes.Equal(p.Run(root, 1), payload(4096, 1, 0)) {
		t.Fatal("mutating the shadow disturbed the source")
	}
	if err := p.Commit(nid); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(p.Run(root, 1), payload(4096, 1, 0)) {
		t.Fatal("source page altered after the shadow committed")
	}
	if string(p.Run(nid, 1)[:14]) != "mutated-shadow" {
		t.Fatal("shadowed content lost")
	}
	if _, _, err := p.Shadow(1<<30, 1); err == nil {
		t.Fatal("shadow of an unreadable page must error")
	}
	// Shadow then Abort: the committed source survives, the shadow dies;
	// a batch-local source and its shadow die together.
	sid, _, err := p.Shadow(nid, 1)
	if err != nil {
		t.Fatal(err)
	}
	bid, bbuf := p.AllocRun(1)
	bbuf[0] = 0x42
	bsid, _, err := p.Shadow(bid, 1)
	if err != nil {
		t.Fatal(err)
	}
	p.Abort()
	if p.Run(sid, 1) != nil || p.Run(bid, 1) != nil || p.Run(bsid, 1) != nil {
		t.Fatal("aborted shadow or batch-local pages still readable")
	}
	if string(p.Run(nid, 1)[:14]) != "mutated-shadow" {
		t.Fatal("committed source disturbed by aborted shadows")
	}
}

// BenchmarkCommitOS measures the real commit path — fsync-bound — over
// a temp file: the number that matters for the write-path budget.
//
//gofresh:pure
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
			p, err := openOrCreate(dir+"/bench.pando", Options{MaxSize: 1 << 32})
			if err != nil {
				b.Fatal(err)
			}
			defer p.Close()
			b.ReportAllocs()
			b.ResetTimer()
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
//
//gofresh:pure
func BenchmarkPageRead(b *testing.B) {
	v := newMemVFS()
	p, err := openOrCreate("", Options{MaxSize: 1 << 24, VFS: v})
	if err != nil {
		b.Fatal(err)
	}
	defer p.Close()
	id, buf := p.AllocRun(64)
	buf[0] = 1
	if err := p.Commit(id); err != nil {
		b.Fatal(err)
	}
	var sink byte
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; b.Loop(); i++ {
		pg := p.Run(id+node.UnitID(i%64), 1)
		sink += pg[0]
	}
	runtime.KeepAlive(sink)
}

// BenchmarkShadow: steady-state CoW copy cost per page against a warmed
// slab pool. Aborting the batch every 256 shadows returns buffers to
// p.pool[0] in place without StopTimer pauses or re-creating the Pager.
//
//gofresh:pure
func BenchmarkShadow(b *testing.B) {
	v := newMemVFS()
	p, err := openOrCreate("", Options{MaxSize: 1 << 24, VFS: v})
	if err != nil {
		b.Fatal(err)
	}
	defer p.Close()
	id, buf := p.AllocRun(1)
	buf[0] = 1
	if err := p.Commit(id); err != nil {
		b.Fatal(err)
	}
	for range 256 {
		if _, _, err := p.Shadow(id, 1); err != nil {
			b.Fatal(err)
		}
	}
	p.Abort()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; b.Loop(); i++ {
		if i > 0 && i&255 == 0 {
			p.Abort()
		}
		if _, _, err := p.Shadow(id, 1); err != nil {
			b.Fatal(err)
		}
	}
}

// TestVersionGate: a coherent future-version file refuses by name; a
// slot torn in its version bytes must NOT mask a valid sibling.
func TestVersionGate(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := commitGen(t, p, 1); err != nil {
		t.Fatal(err)
	}
	if _, err := commitGen(t, p, 2); err != nil {
		t.Fatal(err)
	}
	// Torn version byte in slot A (seq 1), valid slot B (seq 2):
	// recovery succeeds.
	rv := v.reboot()
	rv.corrupt(8) // version field
	if _, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: rv}); err != nil {
		t.Fatalf("torn version byte masked the valid sibling: %v", err)
	}
	// Both slots claim an unsupported version (v1/v2 past or future) with
	// intact magic: refuse by name without ErrCorrupt.
	for _, ver := range []byte{1, 2, byte(file.FormatVersion + 1)} {
		rv2 := v.reboot()
		for _, off := range []int64{0, file.SlotBOffset} {
			forgeVersion(t, rv2, off, ver)
		}
		_, err = openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: rv2})
		want := fmt.Sprintf("format version %d", ver)
		if err == nil || errors.Is(err, node.ErrCorrupt) || !bytes.Contains([]byte(err.Error()), []byte(want)) {
			t.Fatalf("unsupported v%d file: got %v, want refusal naming %q without ErrCorrupt", ver, err, want)
		}
	}
	// Fully-torn slot A (magic destroyed) beside an unsupported-version slot B:
	// the probe must preserve the version evidence and refuse by name, not
	// misdiagnose as torn.
	rv3 := v.reboot()
	for i := int64(0); i < 8; i++ {
		rv3.corrupt(i) // slot A's magic
	}
	for _, view := range rv3.views() {
		if file.ClassifyMeta(view.b[:file.SlotSize]) != 0 {
			t.Fatalf("test premise broken: slot A still classifies as a slot in the %s view", view.name)
		}
	}
	futureVer := byte(file.FormatVersion + 1)
	forgeVersion(t, rv3, file.SlotBOffset, futureVer)
	_, err = openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: rv3})
	wantFuture := fmt.Sprintf("format version %d", futureVer)
	if err == nil || !bytes.Contains([]byte(err.Error()), []byte(wantFuture)) {
		t.Fatalf("torn-A + v%d-B: got %v, want refusal naming %q", futureVer, err, wantFuture)
	}
	// A DIGEST-COHERENT unsupported-version slot pair (sealed whole by
	// EncodeMeta): classification must still be by magic and version alone
	// — same named refusal for both past v1/v2 and future versions.
	for _, ver := range []uint32{1, 2, file.FormatVersion + 1} {
		rv4 := v.reboot()
		slot := make([]byte, file.SlotSize)
		file.EncodeMeta(slot, file.Meta{Version: ver, UnitSize: 4096, Seq: 9, HighWater: 1})
		for _, off := range []int64{0, file.SlotBOffset} {
			copy(rv4.durable[off:], slot)
			copy(rv4.volatile[off:], slot)
		}
		_, err = openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: rv4})
		want := fmt.Sprintf("format version %d", ver)
		if err == nil || !bytes.Contains([]byte(err.Error()), []byte(want)) {
			t.Fatalf("digest-coherent v%d pair: got %v, want refusal naming %q", ver, err, want)
		}
	}
	// The complementary error class: slots that do not CLASSIFY (magic
	// destroyed in both) are damage — the refusal is the recovery
	// error, never "unrecognized format version 0".
	rv5 := v.reboot()
	rv5.durable[0] ^= 0xff
	rv5.volatile[0] ^= 0xff
	rv5.durable[file.SlotBOffset] ^= 0xff
	rv5.volatile[file.SlotBOffset] ^= 0xff
	_, err = openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: rv5})
	if err == nil {
		t.Fatal("a garbage-slot file opened")
	}
	if bytes.Contains([]byte(err.Error()), []byte("unrecognized format version")) {
		t.Fatalf("garbage slots misdiagnosed as a version: %v", err)
	}
}

// forgeVersion rewrites the version field of the committed slot at
// off, in the durable and the volatile views alike, so the slot keeps
// its magic and classifies as version ver while its digest no longer
// seals it — a slot the classifier admits and the verifier refuses.
// The premise that it classifies so is checked here, not inferred
// from the refusal it later provokes.
func forgeVersion(t *testing.T, v *memVFS, off int64, ver byte) {
	t.Helper()
	for _, view := range v.views() {
		view.b[off+8] = ver
		if got := file.ClassifyMeta(view.b[off : off+file.SlotSize]); got != uint32(ver) {
			t.Fatalf("forged slot at %d classifies as version %d in the %s view, want %d", off, got, view.name, ver)
		}
	}
}

// views names the memory VFS's two byte views for a check that must
// hold in each — the durable bytes a crash keeps and the volatile
// bytes the engine maps.
func (v *memVFS) views() []struct {
	name string
	b    []byte
} {
	return []struct {
		name string
		b    []byte
	}{{"durable", v.durable}, {"volatile", v.volatile}}
}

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
	tail := make([]node.UnitID, 0, 40)
	first, _ := p.AllocRun(40)
	for i := 0; i < 40; i++ {
		tail = append(tail, first+node.UnitID(i))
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
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: golden})
	if err != nil {
		t.Fatal(err)
	}
	if got := releaseWorkload(t, p); got != 5 {
		t.Fatalf("golden run stopped at gen %d", got)
	}
	if p.ReleasedUnits() == 0 {
		t.Fatal("golden run released nothing; the schedule exercises no release")
	}
	totalOps := golden.ops
	for crashAt := 0; crashAt < totalOps; crashAt++ {
		for _, tear := range []int{0, 13, 1 << 20} {
			v := newMemVFS()
			v.crashAt = crashAt
			v.tearAt = tear
			p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v})
			if err == nil {
				releaseWorkload(t, p)
			}
			rv := v.reboot()
			rp, err := Open("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: rv})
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
				b := rp.Run(root, 1)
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
