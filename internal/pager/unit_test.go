package pager

import (
	"bytes"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"runtime/debug"
	"slices"
	"strings"
	"syscall"
	"testing"

	"github.com/greatliontech/pando/internal/file"
	"github.com/greatliontech/pando/internal/node"
)

// cohortVFS wraps memVFS and asserts REQ-format-block-cohort on every
// data write: the written range's blocks hold only bytes the issuing
// batch owns — judged live against the pager's own batch allocation
// records (plus the open block tail), with the two meta-slot blocks
// the requirement's stated exemption.
type cohortVFS struct {
	*memVFS
	t         *testing.T
	p         **Pager // set after the pager opens; nil-pager writes are exempt
	dataBytes uint64  // bytes of non-meta data writes observed
	metaBytes uint64  // bytes of meta-slot writes observed
}

func (c *cohortVFS) Pwrite(b []byte, off int64) error {
	if off == 0 || off == file.SlotBOffset {
		c.metaBytes += uint64(len(b))
	}
	p := *c.p
	if p != nil && len(b) > 0 {
		loBlock := off / blockSize
		hiBlock := (off + int64(len(b)) - 1) / blockSize
		if loBlock != 0 && loBlock != file.SlotBOffset/blockSize {
			c.dataBytes += uint64(len(b))
			if p.blockUnits() > 1 && (off%blockSize != 0 || int64(len(b))%blockSize != 0) {
				// Below-block units: every data write is a composed
				// whole block — a sub-block or misaligned write IS a
				// cohort violation regardless of ownership.
				c.t.Errorf("non-composed data write [%d,%d) at sub-block units", off, off+int64(len(b)))
			}
		}
		for blk := loBlock; blk <= hiBlock; blk++ {
			if blk == 0 || blk == file.SlotBOffset/blockSize {
				continue // the meta-slot exemption
			}
			if !c.batchOwnsBlock(p, blk) {
				c.t.Errorf("cohort violation: write [%d,%d) touches block %d not owned by the batch", off, off+int64(len(b)), blk)
			}
		}
	}
	return c.memVFS.Pwrite(b, off)
}

// batchOwnsBlock reports whether every unit of block blk was acquired
// by the open batch: recorded in batchAllocs, the open bump tail, or
// (identically at unit == block) a single allocation covering it.
func (c *cohortVFS) batchOwnsBlock(p *Pager, blk int64) bool {
	bu := node.UnitID(p.blockUnits())
	lo, hi := node.UnitID(blk)*bu, node.UnitID(blk+1)*bu
	owned := make([]bool, bu)
	mark := func(first node.UnitID, n int) {
		for i := 0; i < n; i++ {
			id := first + node.UnitID(i)
			if id >= lo && id < hi {
				owned[id-lo] = true
			}
		}
	}
	for _, a := range p.batchAllocs {
		mark(a.first, a.n)
	}
	mark(p.bumpFirst, p.bumpLeft)
	// The batch's own-acquisition retires (the flushed tails) are
	// batch-owned; ORDINARY retires of prior batches' units are not —
	// their blocks still hold committed content — so the precise
	// flushedTail record is checked, never p.retired wholesale.
	for _, id := range p.flushedTail {
		if id >= lo && id < hi {
			owned[id-lo] = true
		}
	}
	for _, ok := range owned {
		if !ok {
			return false
		}
	}
	return true
}

// TestBlockCohortWrites drives mixed-size allocation, retirement, and
// reuse at a 1 KiB unit under the cohort-asserting VFS: every data
// write must land wholly in batch-owned blocks, across fresh growth,
// pool reuse, RPL segment storage, and release.
func TestBlockCohortWrites(t *testing.T) {
	var pp *Pager
	cv := &cohortVFS{memVFS: newMemVFS(), t: t, p: &pp}
	p, err := openOrCreate("", Options{poisonRecycled: true, UnitSize: 1024, MaxSize: 1 << 24, VFS: cv})
	if err != nil {
		t.Fatal(err)
	}
	pp = p
	var last node.UnitID
	// Several commits of mixed-size runs, with retires to feed reuse.
	var prev []node.UnitID
	for gen := 0; gen < 12; gen++ {
		var ids []node.UnitID
		for _, n := range []int{1, 3, 4, 2, 7} {
			id, buf := p.AllocRun(n)
			for i := range buf {
				buf[i] = byte(gen)
			}
			buf[0] = 0x05 // an innocuous type byte
			ids = append(ids, id)
			last = id
		}
		// Retire the previous generation's runs (sizes as allocated).
		if len(prev) > 0 {
			for i, id := range prev {
				n := []int{1, 3, 4, 2, 7}[i]
				runIDs := make([]node.UnitID, n)
				for u := 0; u < n; u++ {
					runIDs[u] = id + node.UnitID(u)
				}
				p.Retire(runIDs...)
			}
		}
		prev = ids
		if err := p.Commit(last); err != nil {
			t.Fatal(err)
		}
	}
	if t.Failed() {
		t.Fatal("cohort violations above")
	}
	// The frontier stays block-aligned throughout.
	if bu := node.UnitID(p.blockUnits()); p.highWater%bu != 0 {
		t.Fatalf("frontier %d not block-aligned (blockUnits %d)", p.highWater, bu)
	}
	// The physical numerator, pinned EXACTLY: WrittenBytes equals the
	// VFS-observed data bytes (whole composed blocks) plus the
	// observed meta-slot bytes — the write-amp numerator this tier is
	// measured on tolerates neither under- nor over-counting. Holds
	// because this test drives no window traffic: window bytes bypass
	// Pwrite and are counted at publish, outside the VFS's view.
	if cv.dataBytes == 0 {
		t.Fatal("no data writes observed")
	}
	if got, want := p.WrittenBytes(), cv.dataBytes+cv.metaBytes; got != want {
		t.Fatalf("WrittenBytes %d, want %d (data %d + meta %d)", got, want, cv.dataBytes, cv.metaBytes)
	}
}

// TestUnitBumpPacking pins the batch-local packing semantics at a
// 1 KiB unit: sub-block runs pack into one acquired block, a
// non-multiple acquisition leaves its tail in the bump, and the
// flushed tail re-lists as this commit's retire.
func TestUnitBumpPacking(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, UnitSize: 1024, MaxSize: 1 << 24, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	bu := p.blockUnits()
	if bu != 4 {
		t.Fatalf("blockUnits %d, want 4 at 1 KiB units", bu)
	}
	// Deterministic 0xAA fills: composed blocks must show absent units
	// as ZEROS, and only a fixture the batch never writes as zero can
	// tell "cleared" from "coincidentally blank".
	fill := func(buf []byte) {
		for i := range buf {
			buf[i] = 0xAA
		}
	}
	a, ab := p.AllocRun(1)
	b, bb := p.AllocRun(1)
	c, cb := p.AllocRun(2)
	fill(ab)
	fill(bb)
	fill(cb)
	if b != a+1 || c != a+2 {
		t.Fatalf("sub-block runs did not pack: %d, %d, %d", a, b, c)
	}
	if a%node.UnitID(bu) != 0 {
		t.Fatalf("acquisition start %d not block-aligned", a)
	}
	// A 5-unit run: rounds to 2 blocks, leaves 3 units in the bump.
	d, db := p.AllocRun(5)
	fill(db)
	if d%node.UnitID(bu) != 0 {
		t.Fatalf("multi-block acquisition start %d not block-aligned", d)
	}
	if p.bumpLeft != 3 {
		t.Fatalf("bump tail %d units, want 3", p.bumpLeft)
	}
	e, eb := p.AllocRun(2)
	fill(eb)
	if e != d+5 {
		t.Fatalf("bump serve at %d, want %d", e, d+5)
	}
	if p.bumpLeft != 1 {
		t.Fatalf("bump tail after a 2-unit serve is %d, want 1", p.bumpLeft)
	}
	// Exact fit: the last tail unit serves and the tail empties.
	f, fb := p.AllocRun(1)
	fill(fb)
	if f != d+7 || p.bumpLeft != 0 {
		t.Fatalf("exact-fit serve at %d (bump left %d), want %d with an empty tail", f, p.bumpLeft, d+7)
	}
	// A 5-unit run opens a 2-block acquisition with a 3-unit tail; a
	// 7-unit demand cannot fit it, so the WHOLE tail flushes — every
	// unit recorded, in order — before the new acquisition.
	g, gb := p.AllocRun(5)
	fill(gb)
	h, hb := p.AllocRun(7)
	fill(hb)
	wantTail := []node.UnitID{g + 5, g + 6, g + 7}
	if !slices.Equal(p.flushedTail, wantTail) {
		t.Fatalf("flushed tail %v, want %v", p.flushedTail, wantTail)
	}
	if p.bumpLeft != 1 {
		t.Fatalf("bump tail after the 7-unit acquisition is %d, want 1", p.bumpLeft)
	}
	// Every acquisition here was fresh growth: nothing counts as reuse.
	if got := p.ReusedUnits(); got != 0 {
		t.Fatalf("ReusedUnits %d on an all-fresh batch, want 0", got)
	}
	// Commit flushes the remaining 1-unit tail as a retire.
	if err := p.Commit(a); err != nil {
		t.Fatal(err)
	}
	if p.bumpLeft != 0 {
		t.Fatalf("bump tail survived commit: %d", p.bumpLeft)
	}
	listed := p.listedUnits.Load()
	if listed == 0 {
		t.Fatal("flushed bump tail not listed in the RPL")
	}
	// Flushed-tail units were never written by the batch; their
	// composed blocks must carry them as zeros on file — a reused block
	// buffer without the clear would leak the previous block's 0xAA.
	for _, u := range append(wantTail, h+7) {
		off := int64(u) * 1024
		for i, got := range v.volatile[off : off+1024] {
			if got != 0 {
				t.Fatalf("flushed-tail unit %d byte %d is %#x on file, want 0", u, i, got)
			}
		}
	}
}

// TestUnitBumpPackingAtTwoKiB pins that packing is live at every
// sub-block unit, not only the finest: at 2 KiB two single-unit runs
// share one block.
func TestUnitBumpPackingAtTwoKiB(t *testing.T) {
	p, err := openOrCreate("", Options{poisonRecycled: true, UnitSize: 2048, MaxSize: 1 << 24, VFS: newMemVFS()})
	if err != nil {
		t.Fatal(err)
	}
	a, _ := p.AllocRun(3) // rounds to 2 blocks: 4 units, a 1-unit tail
	if a%2 != 0 || p.bumpLeft != 1 || p.highWater%2 != 0 {
		t.Fatalf("2 KiB acquisition: start %d, tail %d, frontier %d — want an aligned 4-unit acquisition with a 1-unit tail", a, p.bumpLeft, p.highWater)
	}
	b, _ := p.AllocRun(1) // the tail serves it
	if b != a+3 || p.bumpLeft != 0 {
		t.Fatalf("2 KiB tail serve at %d (tail %d), want %d with an empty tail", b, p.bumpLeft, a+3)
	}
}

// TestUnitAllocTrackingWholeAcquisition pins alloc tracking below
// unit == block: every unit of a block-rounded acquisition records
// the batch's alloc seq at the point its fate is decided — the
// demanded units when their run registers, the tail when it flushes
// as a batch retire — and nothing beyond the acquisitions. An
// open tail carries no record: its units may yet be bump-served to
// a run, or discarded by a rollback (which must list them 0).
func TestUnitAllocTrackingWholeAcquisition(t *testing.T) {
	p, err := openOrCreate("", Options{poisonRecycled: true, UnitSize: 1024, MaxSize: 1 << 24, VFS: newMemVFS()})
	if err != nil {
		t.Fatal(err)
	}
	p.trackAllocs = true   // allocSeqs is live from Open; tracking only gates the writes
	id, _ := p.AllocRun(5) // rounds to 8: a 3-unit open tail
	want := p.meta.Seq + 1
	for i := 0; i < 5; i++ {
		got, ok := p.allocSeqs[id+node.UnitID(i)]
		if !ok || got != want {
			t.Fatalf("demanded unit %d: alloc seq %d (recorded %v), want %d at register", i, got, ok, want)
		}
	}
	for i := 5; i < 8; i++ {
		if got, ok := p.allocSeqs[id+node.UnitID(i)]; ok {
			t.Fatalf("open-tail unit %d carries alloc seq %d before its fate is decided", i, got)
		}
	}
	p.AllocRun(4) // exceeds the tail: flushes it as a batch retire
	for i := 5; i < 8; i++ {
		got, ok := p.allocSeqs[id+node.UnitID(i)]
		if !ok || got != want {
			t.Fatalf("flushed-tail unit %d: alloc seq %d (recorded %v), want %d at its retire", i, got, ok, want)
		}
	}
	for i := 8; i < 12; i++ { // the second acquisition, tailless
		got, ok := p.allocSeqs[id+node.UnitID(i)]
		if !ok || got != want {
			t.Fatalf("second acquisition's unit %d: alloc seq %d (recorded %v), want %d at register", i, got, ok, want)
		}
	}
	if _, ok := p.allocSeqs[id+12]; ok {
		t.Fatal("recorded a unit beyond the acquisitions")
	}
}

// TestRollbackDeletesAllocRecords pins the tracking map's rollback
// hygiene (REQ-reclaim-alloc-tracking): a serial rollback deletes
// the records of exactly what it discards — registered runs and the
// tails it un-flushes, restoring "recorded iff fate decided" — while
// pre-savepoint records, a pre-savepoint FLUSHED tail's included,
// survive untouched; an abort drops the whole batch's records.
func TestRollbackDeletesAllocRecords(t *testing.T) {
	p, err := openOrCreate("", Options{poisonRecycled: true, UnitSize: 1024, MaxSize: 1 << 24, VFS: newMemVFS()})
	if err != nil {
		t.Fatal(err)
	}
	p.trackAllocs = true
	keep, _ := p.AllocRun(5) // records [keep, keep+5); a 3-unit open tail
	mid, _ := p.AllocRun(5)  // flushes that tail as retires (3 records), opens its own
	sp := p.Save()
	gone, _ := p.AllocRun(4) // flushes mid's tail as retires, places 4 fresh
	if len(p.allocSeqs) != 20 {
		t.Fatalf("records before rollback: %d, want 20 (5 + 3 flushed + 5 + 3 flushed + 4)", len(p.allocSeqs))
	}
	p.RollbackTo(sp)
	for i := 0; i < 4; i++ {
		if seq, ok := p.allocSeqs[gone+node.UnitID(i)]; ok {
			t.Fatalf("rolled-back unit %d keeps alloc record %d", gone+node.UnitID(i), seq)
		}
	}
	for i := 5; i < 8; i++ {
		if seq, ok := p.allocSeqs[mid+node.UnitID(i)]; ok {
			t.Fatalf("un-flushed tail unit %d keeps alloc record %d (its fate is open again)", mid+node.UnitID(i), seq)
		}
	}
	// The pre-savepoint FLUSHED tail stays retired through the
	// rollback and must keep its true seq — an over-broad delete
	// would silently demote it to the conservative 0.
	for i := 5; i < 8; i++ {
		if seq, ok := p.allocSeqs[keep+node.UnitID(i)]; !ok || seq != 1 {
			t.Fatalf("pre-savepoint flushed-tail unit %d: record (%d, %v), want its true seq 1", keep+node.UnitID(i), seq, ok)
		}
	}
	for _, first := range []node.UnitID{keep, mid} {
		for i := 0; i < 5; i++ {
			if _, ok := p.allocSeqs[first+node.UnitID(i)]; !ok {
				t.Fatalf("pre-savepoint unit %d lost its record", first+node.UnitID(i))
			}
		}
	}
	p.Abort()
	if len(p.allocSeqs) != 0 {
		t.Fatalf("abort left %d alloc records for a batch that published nothing", len(p.allocSeqs))
	}
}

// TestOpenClosesFileOnFailure pins Open's failure-path ownership of
// the handle it opened itself: a refused file leaves no descriptor
// and no lock behind — the caller gets an error and nothing to close.
// The descriptor probe is the lowest free descriptor number (POSIX
// hands out the lowest available), read off a file this test opens
// and closes: a leaked descriptor moves it up, and the test reads
// nothing the host changes behind the process's back. Each failed
// Open gets its own file: a leaked handle keeps the store lock, and
// a second Open of the same path would then refuse at the lock —
// before the leak — and hide it; the same-path arm pins exactly that
// the lock is released. The collector is held off for the test's
// duration: a leaked *os.File is unreachable once Open returns, and
// its finalizer would close the descriptor — and release the lock —
// at the next cycle, masking the leak the test exists to see.
func TestOpenClosesFileOnFailure(t *testing.T) {
	defer debug.SetGCPercent(debug.SetGCPercent(-1))
	dir := t.TempDir()
	garbage := func(name string) string {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, bytes.Repeat([]byte{0xFF}, 8192), 0o644); err != nil {
			t.Fatal(err)
		}
		return path
	}
	lowestFree := func() uintptr {
		f, err := os.Open(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		return f.Fd()
	}
	const opens = 10
	before := lowestFree()
	for i := 0; i < opens; i++ {
		if _, err := openOrCreate(garbage(fmt.Sprintf("garbage%d", i)), Options{poisonRecycled: true}); err == nil {
			t.Fatal("Open accepted a file with no valid meta slot")
		}
	}
	// The slack of 2 absorbs unrelated runtime descriptors appearing
	// mid-test; even a partial leak (some failure paths closing,
	// others not) exceeds it across 10 Opens.
	if after := lowestFree(); after > before+2 {
		t.Fatalf("%d failed Opens moved the lowest free descriptor from %d to %d", opens, before, after)
	}
	same := garbage("same")
	for i := 0; i < opens; i++ {
		_, err := openOrCreate(same, Options{poisonRecycled: true})
		if err == nil {
			t.Fatal("Open accepted a file with no valid meta slot")
		}
		if errors.Is(err, ErrLocked) {
			t.Fatalf("open %d of the same refused file = %v: the earlier failure kept the store lock", i, err)
		}
	}
}

// TestUnitSegReserveDenomination pins the reserve's denomination
// (REQ-reclaim-log): maintSegReserve SEGMENTS, each a whole 4 KiB
// run, so the unit count scales with the block's unit width.
func TestUnitSegReserveDenomination(t *testing.T) {
	for _, c := range []struct {
		us   int
		want node.UnitID
	}{{1024, 32}, {2048, 16}, {4096, 8}} {
		p, err := openOrCreate("", Options{poisonRecycled: true, UnitSize: c.us, MaxSize: 1 << 24, VFS: newMemVFS()})
		if err != nil {
			t.Fatal(err)
		}
		if got := p.segReserveUnits(); got != c.want {
			t.Fatalf("unit %d: segment reserve %d units, want %d", c.us, got, c.want)
		}
		p.Close()
	}
}

// TestUnitMaintJudgeRunVersusTotal pins the two halves of the judge's
// answer separately: capacity that is sufficient in TOTAL but split
// across blocks no single run spans must be refused, and a run whose
// fitting subrange sits past a bar must be admitted — the walk must
// count every subrange, not stop at the first.
func TestUnitMaintJudgeRunVersusTotal(t *testing.T) {
	// Two separate whole blocks: total 8 >= the rounded need of a
	// 5-unit demand, but no 8-run exists.
	p, err := openOrCreate("", Options{poisonRecycled: true, UnitSize: 1024, MaxSize: 1 << 24, VFS: newMemVFS()})
	if err != nil {
		t.Fatal(err)
	}
	bu := node.UnitID(p.blockUnits())
	base := p.highWater
	p.highWater += 8 * bu
	p.poolAdd(base, int(bu))
	p.poolAdd(base+4*bu, int(bu))
	if p.MaintCanAllocPooled(5, 0) {
		t.Fatal("two disjoint blocks admitted a 5-unit item — total capacity without a spanning run")
	}
	// One 16-unit run with an interior bar: subranges of 4 and 8; the
	// 8 past the bar answers the demand.
	p2, err := openOrCreate("", Options{poisonRecycled: true, UnitSize: 1024, MaxSize: 1 << 24, VFS: newMemVFS()})
	if err != nil {
		t.Fatal(err)
	}
	base2 := p2.highWater
	p2.highWater += 16
	p2.poolAdd(base2, 16)
	p2.SetCircuitExclusions([]node.UnitRange{{Lo: base2 + 4, Hi: base2 + 8}})
	if !p2.MaintCanAllocPooled(5, 0) {
		t.Fatal("the 8-unit subrange past the bar was not admitted — the walk stopped early")
	}
}

// TestMaintJudgeCountsSingleUnitRun pins that a one-unit pooled run
// is capacity at unit == block: the tombstone skip must not swallow
// live single units.
func TestMaintJudgeCountsSingleUnitRun(t *testing.T) {
	p, err := openOrCreate("", Options{poisonRecycled: true, UnitSize: 4096, MaxSize: 1 << 24, VFS: newMemVFS()})
	if err != nil {
		t.Fatal(err)
	}
	base := p.highWater
	p.highWater += 4
	p.poolAdd(base, 1)
	if !p.MaintCanAllocPooled(1, 0) {
		t.Fatal("a pooled single unit was not judged servable")
	}
}

// TestMaintJudgeSkipsTombstones pins the walk across a tombstoned run
// — a fully consumed INTERIOR entry the lazy pool leaves in place,
// counted (the head position never holds one: full consumption
// there advances the consumed head): it is skipped, never a stop —
// the fitting run behind it still counts.
func TestMaintJudgeSkipsTombstones(t *testing.T) {
	p, err := openOrCreate("", Options{poisonRecycled: true, UnitSize: 4096, MaxSize: 1 << 24, VFS: newMemVFS()})
	if err != nil {
		t.Fatal(err)
	}
	base := p.highWater
	p.highWater += 16
	p.poolAdd(base, 2)    // too small for the demand
	p.poolAdd(base+4, 4)  // the interior entry, tombstoned below
	p.poolAdd(base+12, 4) // the fitting run behind it
	p.poolNorm()
	p.freePool[p.poolLo+1].n = 0 // the interior full-consume shape
	p.poolDeadN++
	if !p.MaintCanAllocPooled(4, 0) {
		t.Fatal("an interior tombstone stopped the judge's walk before the fitting run behind it")
	}
}

// TestUnitRollbackRestoresBump pins the savepoint capture: a rollback
// discards the tail the rolled-back work opened and restores the one
// before it.
func TestUnitRollbackRestoresBump(t *testing.T) {
	p, err := openOrCreate("", Options{poisonRecycled: true, UnitSize: 1024, MaxSize: 1 << 24, VFS: newMemVFS()})
	if err != nil {
		t.Fatal(err)
	}
	p.AllocRun(3) // bump holds 1
	if p.bumpLeft != 1 {
		t.Fatalf("bump %d, want 1", p.bumpLeft)
	}
	sp := p.Save()
	p.AllocRun(1) // consumes the tail
	p.AllocRun(3) // new acquisition, new tail
	p.RollbackTo(sp)
	if p.bumpLeft != 1 {
		t.Fatalf("rollback restored bump %d, want 1", p.bumpLeft)
	}
}

// TestUnitCrashSchedule runs the crash/tear sweep at a 1 KiB unit:
// recovery lands on a durable generation with RPL conservation
// intact, exactly as the 4 KiB schedule pins.
func TestUnitCrashSchedule(t *testing.T) {
	for crashAt := 1; crashAt <= 24; crashAt++ {
		for _, tear := range []int{0, 13} {
			v := newMemVFS()
			v.crashAt = crashAt
			v.tearAt = tear
			p, err := Create("", Options{poisonRecycled: true, UnitSize: 1024, MaxSize: 1 << 24, VFS: v})
			if err != nil {
				t.Fatal(err)
			}
			gens := 0
			for gen := 1; gen <= 3; gen++ {
				if _, err := commitGen(t, p, gen); err != nil {
					break
				}
				gens++
			}
			rp, err := Open("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v.reboot()})
			if err != nil {
				if gens == 0 && errors.Is(err, file.ErrNoValidMeta) {
					continue // crashed before the first commit's slot: no store exists
				}
				t.Fatalf("crashAt %d tear %d: recovery failed: %v", crashAt, tear, err)
			}
			if rp.UnitSize() != 1024 {
				t.Fatalf("crashAt %d: recovered unit %d", crashAt, rp.UnitSize())
			}
			if got := int(rp.Meta().Seq); got > gens {
				t.Fatalf("crashAt %d tear %d: recovered seq %d beyond durable %d", crashAt, tear, got, gens)
			}
		}
	}
}

// TestCrashSubsetSweep is the subset-persistence crash sweep: at every
// crash point, a seeded draw persists each dirty 4 KiB page whole,
// loses it, or tears it — and recovery must land on a CONSISTENT
// committed generation bounded by [the durable floor, the attempted
// gens]: subset persistence may only move recovery forward, never
// into inconsistency. Runs at every unit size; the durable floor
// holds because synced bytes are never subject to the draws.
func TestCrashSubsetSweep(t *testing.T) {
	for _, unitSize := range []int{1024, 2048, 4096} {
		t.Run(fmt.Sprintf("unit%d", unitSize), func(t *testing.T) {
			golden := newMemVFS()
			p, err := openOrCreate("", Options{poisonRecycled: true, UnitSize: unitSize, MaxSize: 1 << 24, VFS: golden})
			if err != nil {
				t.Fatal(err)
			}
			genRoots := map[node.UnitID]int{}
			for gen := 1; gen <= 3; gen++ {
				root, err := commitGen(t, p, gen)
				if err != nil {
					t.Fatal(err)
				}
				genRoots[root] = gen
			}
			totalOps := golden.ops
			for crashAt := 0; crashAt < totalOps; crashAt++ {
				for subsetSeed := uint64(1); subsetSeed <= 3; subsetSeed++ {
					v := newMemVFS()
					v.crashAt = crashAt
					v.tearAt = 13
					p, err := Create("", Options{poisonRecycled: true, UnitSize: unitSize, MaxSize: 1 << 24, VFS: v})
					if err != nil {
						t.Fatal(err)
					}
					maxDurableGen := 0
					for gen := 1; gen <= 3; gen++ {
						if _, err := commitGen(t, p, gen); err != nil {
							break
						}
						maxDurableGen = gen
					}
					rv := v.rebootSubset(subsetSeed)
					rp, err := Open("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: rv})
					if err != nil {
						if maxDurableGen == 0 && errors.Is(err, file.ErrNoValidMeta) {
							continue // crashed before the first commit's slot: no store need exist
						}
						t.Fatalf("unit %d crashAt %d subset %d: recovery failed: %v", unitSize, crashAt, subsetSeed, err)
					}
					gen := checkState(t, rp, genRoots)
					// gen -1 is the EMPTY database (root 0, seq 0):
					// legitimate when creation's own slots subset-
					// persisted before any commit anchored.
					if gen == -1 && maxDurableGen <= 0 {
						continue
					}
					if gen < maxDurableGen || gen > 3 {
						t.Fatalf("unit %d crashAt %d subset %d: recovered gen %d outside [%d, 3]",
							unitSize, crashAt, subsetSeed, gen, maxDurableGen)
					}
				}
			}
		})
	}
}

// TestWindowCrashSubsetSweep drives the subset-persistence sweep over
// WINDOW traffic — runs written through the map-write alias, the one
// write channel that bypasses Pwrite. Pins that window bytes are
// subject to the persistence draws like any unsynced write (the
// harness marks a window's range dirty at open) and that recovery
// stays consistent: every recovered generation's windowed run reads
// back exactly, at unit == block and below it.
func TestWindowCrashSubsetSweep(t *testing.T) {
	for _, unitSize := range []int{1024, 4096} {
		t.Run(fmt.Sprintf("unit%d", unitSize), func(t *testing.T) {
			pages := (128 << 10) / unitSize // 128 KiB: whole blocks at every unit
			commitWin := func(p *Pager, gen int) (node.UnitID, bool, error) {
				id, buf, ok := p.AllocWindowRun(pages)
				if !ok {
					return 0, false, nil
				}
				for u := 0; u < pages; u++ {
					copy(buf[u*unitSize:], payload(unitSize, gen, u))
				}
				return id, true, p.Commit(id)
			}
			golden := newMemVFS()
			p, err := openOrCreate("", Options{poisonRecycled: true, UnitSize: unitSize, MaxSize: 1 << 24, VFS: golden})
			if err != nil {
				t.Fatal(err)
			}
			genRoots := map[node.UnitID]int{}
			for gen := 1; gen <= 3; gen++ {
				root, ok, err := commitWin(p, gen)
				if !ok {
					if vfsWindowsEnabled {
						t.Fatalf("window path refused (pages %d, unit %d) with windows enabled", pages, unitSize)
					}
					// Windows are compiled out (the dst build): the
					// window arm of the crash model is memVFS-only.
					t.Skipf("window path disabled in this build; sweep not run")
				}
				if err != nil {
					t.Fatal(err)
				}
				genRoots[root] = gen
			}
			totalOps := golden.ops
			for crashAt := 0; crashAt < totalOps; crashAt++ {
				for subsetSeed := uint64(1); subsetSeed <= 3; subsetSeed++ {
					v := newMemVFS()
					v.crashAt = crashAt
					v.tearAt = 13
					p, err := Create("", Options{poisonRecycled: true, UnitSize: unitSize, MaxSize: 1 << 24, VFS: v})
					if err != nil {
						t.Fatal(err)
					}
					maxDurableGen := 0
					for gen := 1; gen <= 3; gen++ {
						// A refused window post-crash counts as the
						// failed commit it is; nothing was allocated.
						if _, ok, err := commitWin(p, gen); !ok || err != nil {
							break
						}
						maxDurableGen = gen
					}
					rv := v.rebootSubset(subsetSeed)
					rp, err := Open("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: rv})
					if err != nil {
						if maxDurableGen == 0 && errors.Is(err, file.ErrNoValidMeta) {
							continue // crashed before the first commit's slot: no store need exist
						}
						t.Fatalf("crashAt %d subset %d: recovery failed: %v", crashAt, subsetSeed, err)
					}
					root := rp.Root()
					if root == 0 {
						if maxDurableGen > 0 {
							t.Fatalf("crashAt %d subset %d: empty root below durable floor %d", crashAt, subsetSeed, maxDurableGen)
						}
						continue
					}
					gen, known := genRoots[root]
					if !known {
						t.Fatalf("crashAt %d subset %d: recovered root %d matches no committed generation", crashAt, subsetSeed, root)
					}
					if gen < maxDurableGen || gen > 3 {
						t.Fatalf("crashAt %d subset %d: recovered gen %d outside [%d, 3]", crashAt, subsetSeed, gen, maxDurableGen)
					}
					for r, g := range genRoots {
						if g > gen {
							continue
						}
						run := rp.Run(r, pages)
						if run == nil {
							t.Fatalf("crashAt %d subset %d: gen %d windowed run unreadable after recovery", crashAt, subsetSeed, g)
						}
						for u := 0; u < pages; u++ {
							if !bytes.Equal(run[u*unitSize:(u+1)*unitSize], payload(unitSize, g, u)) {
								t.Fatalf("crashAt %d subset %d: gen %d unit %d content mismatch after recovery", crashAt, subsetSeed, g, u)
							}
						}
					}
				}
			}
		})
	}
}

// TestSubsetModelCoversWindowWrites pins the harness model itself: the
// subset-persistence draws must be able to diverge from the all-lost
// image for BOTH write channels — pwrites and map-window writes. A
// subset model whose draws can never differ from the all-lost reboot
// is silently degenerate (it re-tests the default policy under
// another name); window bytes reach the draws only because WindowOpen
// marks its range dirty.
func TestSubsetModelCoversWindowWrites(t *testing.T) {
	if !vfsWindowsEnabled {
		t.Skipf("window path disabled in this build; the window arm is memVFS-only")
	}
	divergent := func(v *memVFS) bool {
		base := v.reboot()
		for seed := uint64(1); seed <= 8; seed++ {
			if !bytes.Equal(v.rebootSubset(seed).durable[:v.hi], base.durable[:v.hi]) {
				return true
			}
		}
		return false
	}
	// The window channel: bytes written through the mapping alias
	// only, never synced.
	v := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, UnitSize: 1024, MaxSize: 1 << 24, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	_, wbuf, ok := p.AllocWindowRun(128)
	if !ok {
		t.Fatal("window allocation refused with windows enabled")
	}
	for i := range wbuf {
		wbuf[i] = 0x5A
	}
	if !divergent(v) {
		t.Fatal("subset model never persists window bytes: map-window writes are outside the dirty ledger")
	}
	// The pwrite channel, same property.
	v2 := newMemVFS()
	if _, err := openOrCreate("", Options{poisonRecycled: true, UnitSize: 1024, MaxSize: 1 << 24, VFS: v2}); err != nil {
		t.Fatal(err)
	}
	blk := make([]byte, 4096)
	for i := range blk {
		blk[i] = 0x5A
	}
	if err := v2.Pwrite(blk, v2.hi); err != nil {
		t.Fatal(err)
	}
	if !divergent(v2) {
		t.Fatal("subset model never persists pwritten bytes")
	}
}

// TestUnitAlignedFitJudge pins the judge/placer rule through the
// REAL serving path: at a 1 KiB unit a pooled misaligned 3-unit
// fragment cannot serve a 3-unit demand (placement acquires whole
// aligned blocks — the demand falls to the frontier), while a whole
// pooled block serves it.
func TestUnitAlignedFitJudge(t *testing.T) {
	p, err := openOrCreate("", Options{poisonRecycled: true, UnitSize: 1024, MaxSize: 1 << 24, VFS: newMemVFS()})
	if err != nil {
		t.Fatal(err)
	}
	bu := node.UnitID(p.blockUnits())
	base := p.highWater
	p.highWater += 4 * bu // pretend-allocated region to pool from
	// A 3-unit fragment starting one unit into a block: unservable.
	p.poolAdd(base+1, 3)
	hwBefore := p.highWater
	id, _ := p.AllocRun(3)
	if id < hwBefore {
		t.Fatalf("misaligned pool fragment served a 3-unit demand at %d", id)
	}
	// A whole aligned block serves the same demand from the pool.
	p.flushBump()
	p.poolAdd(base+bu, int(bu))
	hwBefore = p.highWater
	id2, _ := p.AllocRun(3)
	if id2 >= hwBefore {
		t.Fatal("whole pooled block not served; demand fell to the frontier")
	}
	if id2 != base+bu {
		t.Fatalf("served at %d, want the pooled block %d", id2, base+bu)
	}
}

// TestUnitMaintJudge pins the maintenance judge's block-honest
// arithmetic: capacity that exists only as misaligned fragments must
// not admit an item whose placement would fall past the judge.
func TestUnitMaintJudge(t *testing.T) {
	p, err := openOrCreate("", Options{poisonRecycled: true, UnitSize: 1024, MaxSize: 1 << 24, VFS: newMemVFS()})
	if err != nil {
		t.Fatal(err)
	}
	bu := node.UnitID(p.blockUnits())
	base := p.highWater
	p.highWater += 12 * bu
	p.poolAdd(base+1, 3) // misaligned fragment: judge must refuse
	if p.MaintCanAllocPooled(3, 0) {
		t.Fatal("misaligned 3-unit fragment admitted a 3-unit item")
	}
	// The sharper case: an ALIGNED fragment shorter than a block —
	// the enumerator's start alignment cannot catch it; only the
	// whole-block width floor and the rounded demand do. (Asserted
	// BEFORE any whole block enters the pool, or that block's
	// capacity would satisfy the judge legitimately.)
	p.poolAdd(base+8*bu, 3)  // block-aligned, 3 of 4 units
	p.poolAdd(base+10*bu, 3) // and a second — raw total 6 > 4, yet NO whole block
	if p.MaintCanAllocPooled(3, 0) {
		t.Fatal("aligned sub-block fragments admitted a 3-unit item (placement acquires a whole block; raw width/total counting would lie here)")
	}
	p.poolAdd(base+bu, int(bu)) // a whole block: admissible
	if !p.MaintCanAllocPooled(3, 0) {
		t.Fatal("whole pooled block refused a 3-unit item")
	}
	// extra is per-independent-allocation: one whole block cannot
	// cover the item AND one extra ancestor unit (each worst-cases to
	// its own block).
	if p.MaintCanAllocPooled(3, 1) {
		t.Fatal("one block admitted item+ancestor; each needs its own block")
	}
}

// TestUnitReleaseBlockAligned pins doRelease's rounding: a release at
// a 1 KiB unit lowers the frontier to a BLOCK boundary, never into a
// block's interior.
func TestUnitReleaseBlockAligned(t *testing.T) {
	p, err := openOrCreate("", Options{poisonRecycled: true, UnitSize: 1024, MaxSize: 1 << 24, VFS: newMemVFS()})
	if err != nil {
		t.Fatal(err)
	}
	// Several committed generations, then retire everything but the
	// last root so the tail pools.
	var roots []node.UnitID
	for gen := 1; gen <= 6; gen++ {
		root, err := commitGen(t, p, gen)
		if err != nil {
			t.Fatal(err)
		}
		roots = append(roots, root)
	}
	for _, r := range roots[:len(roots)-1] {
		p.Retire(r, r+1)
	}
	if _, err := commitGen(t, p, 7); err != nil {
		t.Fatal(err)
	}
	p.MaintDrainLog()
	p.ArmRelease()
	before := p.highWater
	if _, err := commitGen(t, p, 8); err != nil {
		t.Fatal(err)
	}
	bu := node.UnitID(p.blockUnits())
	if p.highWater%bu != 0 {
		t.Fatalf("released frontier %d not block-aligned", p.highWater)
	}
	_ = before
}

// TestUnitBumpReused pins the reused flag's propagation through the
// bump: an acquisition served from the pool marks BOTH its direct run
// and later bump-served runs as reused-since allocations.
func TestUnitBumpReused(t *testing.T) {
	p, err := openOrCreate("", Options{poisonRecycled: true, UnitSize: 1024, MaxSize: 1 << 24, VFS: newMemVFS()})
	if err != nil {
		t.Fatal(err)
	}
	bu := p.blockUnits()
	id, _ := p.AllocRun(bu) // one whole fresh block
	if err := p.Commit(id); err != nil {
		t.Fatal(err)
	}
	runIDs := make([]node.UnitID, bu)
	for i := range runIDs {
		runIDs[i] = id + node.UnitID(i)
	}
	p.Retire(runIDs...)
	if _, err := commitGen(t, p, 1); err != nil {
		t.Fatal(err)
	}
	p.MaintDrainLog()
	a, _ := p.AllocRun(1) // acquisition: pool-served block
	b, _ := p.AllocRun(1) // bump-served from the same acquisition
	if _, ok := p.sinceReused[a]; !ok {
		t.Fatalf("pool-served acquisition %d not marked reused", a)
	}
	if _, ok := p.sinceReused[b]; !ok {
		t.Fatalf("bump-served run %d lost the acquisition's reused flag", b)
	}
}

// TestUnitShardBlockShare pins cross-shard packing at a 1 KiB unit:
// two shards of ONE batch may share a block (batch-owned either way),
// their ids stay disjoint, and the folded commit writes composed
// blocks that recovery reads back intact.
func TestUnitShardBlockShare(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, UnitSize: 1024, MaxSize: 1 << 24, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	s1, s2 := p.NewShard(), p.NewShard()
	a, ab := s1.AllocRun(1)
	b, bb := s2.AllocRun(1)
	if a == b {
		t.Fatal("shards allocated the same id")
	}
	for i := range ab {
		ab[i] = 0xA1
	}
	for i := range bb {
		bb[i] = 0xB2
	}
	p.Fold(s1)
	p.Fold(s2)
	if err := p.Commit(a); err != nil {
		t.Fatal(err)
	}
	if bu := node.UnitID(p.blockUnits()); p.highWater%bu != 0 {
		t.Fatalf("frontier %d misaligned after shard allocations", p.highWater)
	}
	rp, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v.reboot()})
	if err != nil {
		t.Fatal(err)
	}
	got := rp.Unit(a)
	if got == nil || got[0] != 0xA1 {
		t.Fatalf("shard 1's unit lost: %v", got != nil)
	}
	got = rp.Unit(b)
	if got == nil || got[0] != 0xB2 {
		t.Fatalf("shard 2's unit lost: %v", got != nil)
	}
}

// TestUnitChecksumsReopen exercises the checksums surface at a 1 KiB
// unit: per-unit page digests, the RPL segment's whole-run digest
// (stamped at compose, verified by the reopen's loadRPL), and
// VerifyPage over recovered pages.
func TestUnitChecksumsReopen(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, UnitSize: 1024, MaxSize: 1 << 24, VFS: v, Checksums: true})
	if err != nil {
		t.Fatal(err)
	}
	var last node.UnitID
	var prev []node.UnitID
	for gen := 1; gen <= 6; gen++ {
		id, buf := p.AllocRun(2)
		for i := range buf {
			buf[i] = byte(gen)
		}
		buf[0] = 0x05
		if len(prev) > 0 {
			p.Retire(prev...)
		}
		prev = []node.UnitID{id, id + 1}
		last = id
		if err := p.Commit(id); err != nil {
			t.Fatal(err)
		}
	}
	rp, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v.reboot()})
	if err != nil {
		t.Fatal(err)
	}
	if q := rp.Quarantined(); q != 0 {
		t.Fatalf("clean reopen quarantined %d segments (segment digest broken?)", q)
	}
	if rp.Root() != last {
		t.Fatalf("recovered root %d, want %d", rp.Root(), last)
	}
	if err := rp.Verify(last, 1); err != nil {
		t.Fatalf("recovered page digest: %v", err)
	}
}

// TestPoisonRecycledIsPerPager pins the poison knob's scope: a pager
// opened with it fills every pool hit with 0xAA, and a sibling opened
// without does not poison its — the knob is the pager's, never the
// process's.
func TestPoisonRecycledIsPerPager(t *testing.T) {
	for _, poison := range []bool{true, false} {
		p, err := openOrCreate("", Options{poisonRecycled: poison, MaxSize: 1 << 24, VFS: newMemVFS()})
		if err != nil {
			t.Fatal(err)
		}
		id, b := p.AllocRun(1)
		for i := range b {
			b[i] = 0x11
		}
		if err := p.Commit(id); err != nil {
			t.Fatal(err)
		}
		pooled := len(p.pool)
		if pooled == 0 {
			t.Fatal("premise: the committed page's buffer did not return to the pool")
		}
		_, b = p.AllocRun(1)
		if len(p.pool) != pooled-1 {
			t.Fatal("premise: the allocation did not hit the pool")
		}
		poisoned := true
		for _, c := range b {
			if c != 0xAA {
				poisoned = false
				break
			}
		}
		if poisoned != poison {
			t.Fatalf("poisonRecycled=%v: recycled buffer poisoned=%v", poison, poisoned)
		}
		p.Close()
	}
}

// TestOpenRefusesAMetaWithAnImpossibleUnitSize pins the open's
// structural verdict on a meta whose unit size no store can have:
// both slots rewritten to say 3000, with their digests restamped so
// recovery accepts them, refuse as the structure's fault.
func TestOpenRefusesAMetaWithAnImpossibleUnitSize(t *testing.T) {
	path := filepath.Join(t.TempDir(), "db")
	p, err := Create(path, Options{poisonRecycled: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Commit(0); err != nil { // the first commit: slot A
		t.Fatal(err)
	}
	if err := p.Install(); err != nil {
		t.Fatal(err)
	}
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	m, ok := file.DecodeMeta(raw[:file.SlotSize])
	if !ok {
		t.Fatal("slot A does not decode")
	}
	m.UnitSize = 3000
	file.EncodeMeta(raw, m)
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := openOrCreate(path, Options{poisonRecycled: true}); !errors.Is(err, node.ErrStructure) {
		t.Fatalf("open over an impossible unit size = %v, want the structure verdict", err)
	}
}

// TestOpenRefusesTwoRottedSlotsAsTheMediums pins the open's verdict
// on a store with no verifying meta slot: whatever its size — one
// that committed and grew past its meta region, or one holding only
// its empty first commit — and whatever rotted — a slot's body, or
// its version bytes to zero — both slots failing is the medium's: a
// store at its path always holds a durable verifying slot and a
// crash tears only the slot being replaced, so none verifying means
// a durable slot was changed.
func TestOpenRefusesTwoRottedSlotsAsTheMediums(t *testing.T) {
	t.Run("committed", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "db")
		p, err := openOrCreate(path, Options{poisonRecycled: true})
		if err != nil {
			t.Fatal(err)
		}
		// One allocation committed: the file grows past the meta region.
		id, b := p.AllocFrames(1, 1)
		b[0] = 0x7f
		if err := p.Commit(id); err != nil {
			t.Fatal(err)
		}
		if err := p.Close(); err != nil {
			t.Fatal(err)
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if len(raw) <= 2*4096 {
			t.Fatalf("fixture: the committed store is %d bytes, not past its meta region", len(raw))
		}
		for _, off := range []int{0, file.SlotBOffset} {
			raw[off+20] ^= 0xFF // inside the body, past magic and version
		}
		if err := os.WriteFile(path, raw, 0o644); err != nil {
			t.Fatal(err)
		}
		_, err = openOrCreate(path, Options{poisonRecycled: true})
		if !errors.Is(err, node.ErrCorrupt) || !errors.Is(err, node.ErrDigest) {
			t.Fatalf("open over two rotted slots of a committed store = %v, want the digest verdict", err)
		}
	})
	t.Run("one-slot-store", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "db")
		p, err := Create(path, Options{poisonRecycled: true})
		if err != nil {
			t.Fatal(err)
		}
		// The empty first commit: slot A written, the file exactly its
		// meta region (a creation writes no slot of its own).
		if err := p.Commit(0); err != nil {
			t.Fatal(err)
		}
		if err := p.Install(); err != nil {
			t.Fatal(err)
		}
		if err := p.Close(); err != nil {
			t.Fatal(err)
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if len(raw) != 2*4096 {
			t.Fatalf("fixture: a store after its empty first commit is %d bytes, want exactly its meta region", len(raw))
		}
		if _, ok := file.DecodeMeta(raw[file.SlotBOffset:]); ok {
			t.Fatal("fixture: slot B holds a valid meta after the first commit; the creation wrote one")
		}
		// Slot A changed past its magic and version; slot B was never
		// written.
		raw[20] ^= 0xFF
		if file.ClassifyMeta(raw[:file.SlotSize]) != file.FormatVersion {
			t.Fatal("fixture: the changed slot should still classify as the current version")
		}
		if err := os.WriteFile(path, raw, 0o644); err != nil {
			t.Fatal(err)
		}
		_, err = Open(path, Options{poisonRecycled: true})
		if !errors.Is(err, node.ErrCorrupt) || !errors.Is(err, node.ErrDigest) {
			t.Fatalf("open over a one-slot store whose slot changed = %v, want the digest verdict", err)
		}
	})
	t.Run("version-bytes-zeroed", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "db")
		p, err := Create(path, Options{poisonRecycled: true})
		if err != nil {
			t.Fatal(err)
		}
		if err := p.Commit(0); err != nil {
			t.Fatal(err)
		}
		if err := p.Install(); err != nil {
			t.Fatal(err)
		}
		if err := p.Close(); err != nil {
			t.Fatal(err)
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		// Slot A's version field zeroed: the magic stands, the slot
		// classifies as no version — damage, never bytes that were
		// never a slot.
		for i := 8; i < 12; i++ {
			raw[i] = 0
		}
		if !file.HasMagic(raw) || file.ClassifyMeta(raw) != 0 {
			t.Fatal("fixture: the slot should carry the magic and classify as no version")
		}
		if err := os.WriteFile(path, raw, 0o644); err != nil {
			t.Fatal(err)
		}
		_, err = Open(path, Options{poisonRecycled: true})
		if !errors.Is(err, node.ErrCorrupt) || !errors.Is(err, node.ErrDigest) {
			t.Fatalf("open over a slot whose version bytes rotted = %v, want the digest verdict", err)
		}
	})
}

// directWritesAndBarriers lists the positions in one source file
// where a write or a barrier is issued other than through the
// classing seam: every selector named Pwrite or Sync outside the
// eight functions that issue or wrap the OS calls (the seam's
// pwriteTo and syncOf, the pager's pwrite and sync over its own
// file, the OS vfs's Pwrite and Sync, the opener's hook defaults,
// the directory barrier) — a call, a method value, or a selector
// split across lines alike.
// The lint's input-to-report function, so its reach is testable on a
// snippet (a source-reading check cannot be probed by a compiled
// mutant).
func directWritesAndBarriers(src string) []int {
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, "x.go", src, 0)
	if err != nil {
		return []int{-1}
	}
	exempt := func(fd *ast.FuncDecl) bool {
		if fd.Recv == nil {
			// The seam's own functions and the directory barrier.
			switch fd.Name.Name {
			case "pwriteTo", "syncOf", "syncDir":
				return true
			}
			return false
		}
		if len(fd.Recv.List) != 1 {
			return false
		}
		recv := ""
		switch r := fd.Recv.List[0].Type.(type) {
		case *ast.Ident:
			recv = r.Name
		case *ast.StarExpr:
			if id, ok := r.X.(*ast.Ident); ok {
				recv = "*" + id.Name
			}
		}
		switch recv + "." + fd.Name.Name {
		case "*Pager.pwrite", "*Pager.sync", "*osVFS.Pwrite", "*osVFS.Sync", "osHooks.withDefaults":
			return true
		}
		return false
	}
	var lines []int
	for _, d := range f.Decls {
		if fd, ok := d.(*ast.FuncDecl); ok && exempt(fd) {
			continue
		}
		ast.Inspect(d, func(n ast.Node) bool {
			sel, ok := n.(*ast.SelectorExpr)
			if !ok {
				return true
			}
			if sel.Sel.Name == "Pwrite" || sel.Sel.Name == "Sync" {
				lines = append(lines, fset.Position(sel.Sel.Pos()).Line)
			}
			return true
		})
	}
	return lines
}

// TestEveryWriteAndBarrierUsesTheClassingSeam is a lint over the
// package's sources: no production code calls the vfs's Pwrite or
// Sync directly — every write and barrier goes through the classing
// seam, pwriteTo and syncOf (the pager's pwrite and sync over its
// own file, an image writer over the file it makes), the one place
// the disk's refusal is named (REQ-reclaim-space-edges), so a site
// cannot miss the classing.
func TestEveryWriteAndBarrierUsesTheClassingSeam(t *testing.T) {
	names, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range names {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		src, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		for _, line := range directWritesAndBarriers(string(src)) {
			t.Errorf("%s:%d: a write or barrier bypasses the classing seam", name, line)
		}
	}
}

// TestClassingSeamLintReach pins the lint's reach on its own input:
// a direct write, a direct barrier, an aliased receiver, a method
// value, a selector split across lines, a package-level
// declaration's, and another method on the OS vfs or the opener's
// hooks are each reported; the seam's two functions, the pager's two
// entry points over them, the OS vfs's own Pwrite and Sync and the
// hooks' defaults, and a call through the entry points are not.
func TestClassingSeamLintReach(t *testing.T) {
	src := `package pager
func (p *Pager) pwrite(b []byte, off int64) error { return pwriteTo(p.f, b, off) }
func (p *Pager) sync() error { return syncOf(p.f) }
func pwriteTo(v VFS, b []byte, off int64) error { return classSpace(v.Pwrite(b, off)) }
func syncOf(v VFS) error { return classSpace(v.Sync()) }
func (v *osVFS) Sync() error { return v.f.Sync() }
func (v *osVFS) Pwrite(b []byte, off int64) error { _, err := v.f.WriteAt(b, off); return err }
func (h osHooks) withDefaults() error { return d.Sync() }
func (p *Pager) a() error { return p.f.Pwrite(nil, 0) }
func (p *Pager) b() error { return p.pwrite(nil, 0) }
func (p *Pager) c() error { return p.f.Sync() }
func (p *Pager) d() error { f := p.f; return f.Pwrite(nil, 0) }
func (p *Pager) e() { w := p.f.Pwrite; _ = w }
func (p *Pager) g() error {
	return p.f.
		Sync()
}
var hook = func(v VFS) error { return v.Sync() }
func (h osHooks) x(p *Pager) error { return p.f.Pwrite(nil, 0) }
func (v *osVFS) y() error { return v.f.Sync() }
`
	got := directWritesAndBarriers(src)
	want := []int{9, 11, 12, 13, 16, 18, 19, 20}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("the lint reported lines %v, want %v", got, want)
	}
}

// TestOpenKeepsTheVfsCapabilities pins that the pager sees the vfs
// as it is: a store opened over the OS vfs keeps the window and hint
// capabilities that vfs offers — a wrapper that masked an optional
// interface would silently switch the window path and every hint
// off.
func TestOpenKeepsTheVfsCapabilities(t *testing.T) {
	p, err := openOrCreate(filepath.Join(t.TempDir(), "db"), Options{poisonRecycled: true})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	if _, ok := p.f.(windowedVFS); !ok {
		t.Fatal("the OS vfs's window capability is not seen through the pager")
	}
	if _, ok := p.f.(hintVFS); !ok {
		t.Fatal("the OS vfs's hint capability is not seen through the pager")
	}
}

// TestCreateRefusedByTheDiskIsTheSpaceEdge pins the creation edge
// before any pager exists: the disk refusing to create the store's
// file, to install it at its path, or to make the name durable at the
// install's directory barrier, answers as ErrNoSpace, never a
// corruption verdict; a refused creation leaves nothing at the path
// and, once undone, nothing beside it (REQ-core-create).
func TestCreateRefusedByTheDiskIsTheSpaceEdge(t *testing.T) {
	refused := func(what string) error { return fmt.Errorf("%s: %w", what, syscall.ENOSPC) }
	t.Run("create", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "db")
		_, err := openOSVFS(path, true, osHooks{open: func(string, bool) (*os.File, error) { return nil, refused("open") }})
		if !errors.Is(err, ErrNoSpace) || errors.Is(err, node.ErrCorrupt) {
			t.Fatalf("a create the disk refused = %v, want ErrNoSpace and no verdict", err)
		}
		if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("a refused create left %v", err)
		}
		noTemporaries(t, path)
	})
	renames := 0
	for _, arm := range []struct {
		name  string
		hooks osHooks
	}{
		// The first rename is the creation's probe; the install's is
		// the one refused.
		{"install", osHooks{rename: func(o, n string) error {
			if renames++; renames == 1 {
				return renameNoReplace(o, n)
			}
			return refused("rename")
		}}},
		{"directory-barrier", osHooks{dirSync: func(string) error { return refused("fsync") }}},
	} {
		t.Run(arm.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "db")
			v, err := openOSVFS(path, true, arm.hooks)
			if err != nil {
				t.Fatal(err)
			}
			err = v.Install()
			if !errors.Is(err, ErrNoSpace) || errors.Is(err, node.ErrCorrupt) {
				t.Fatalf("an install the disk refused = %v, want ErrNoSpace and no verdict", err)
			}
			// The caller's undo: the file removed under whatever name it
			// holds by now — its own barrier refused by the same disk
			// in the barrier arm, the unlink done all the same.
			if err := v.Remove(); err != nil && !errors.Is(err, ErrNoSpace) {
				t.Fatal(err)
			}
			v.Close()
			if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("a creation refused at the %s left %v", arm.name, err)
			}
			noTemporaries(t, path)
			p, err := Create(path, Options{poisonRecycled: true})
			if err != nil {
				t.Fatalf("the create after the refused one = %v: nothing was left to refuse it", err)
			}
			p.Remove()
			p.Close()
		})
	}
}

// TestCommittedRunsAreCapacityCapped pins the serving contract the
// decoders' bounds rest on: a committed run's slice has no capacity
// past its length through the pager, a snapshot and a shard alike, so
// a reslice past the run panics instead of reading the neighbouring
// frame.
func TestCommittedRunsAreCapacityCapped(t *testing.T) {
	p, err := openOrCreate("", Options{poisonRecycled: true, UnitSize: 1024, MaxSize: 1 << 24, VFS: newMemVFS()})
	if err != nil {
		t.Fatal(err)
	}
	id, _ := p.AllocRun(2)
	if err := p.Commit(id); err != nil {
		t.Fatal(err)
	}
	snap := p.Snapshot()
	stripe := snap.Acquire()
	defer snap.Release(stripe)
	sh := p.NewShard()
	for _, arm := range []struct {
		name string
		run  []byte
	}{
		{"pager", p.Run(id, 2)},
		{"snapshot", snap.Run(id, 2)},
		{"shard", sh.Run(id, 2)},
	} {
		if arm.run == nil {
			t.Fatalf("%s: the committed run is unreadable", arm.name)
		}
		if cap(arm.run) != len(arm.run) || len(arm.run) != 2*1024 {
			t.Fatalf("%s: run len %d cap %d, want both %d", arm.name, len(arm.run), cap(arm.run), 2*1024)
		}
	}
}

// TestDirtyRunRefusesACountThatWrapsItsBytes pins the dirty-page
// serving branch against a unit count a rotten length names: the
// count is bounded by the buffer before it is multiplied, so a
// product that wraps to zero cannot hand back an empty run as
// readable — through the pager and a shard alike.
func TestDirtyRunRefusesACountThatWrapsItsBytes(t *testing.T) {
	p, err := openOrCreate("", Options{poisonRecycled: true, UnitSize: 1024, MaxSize: 1 << 24, VFS: newMemVFS()})
	if err != nil {
		t.Fatal(err)
	}
	id, _ := p.AllocRun(1)
	for _, n := range []int{1 << 54, 1 << 62, -1, 0} {
		if p.Run(id, n) != nil {
			t.Fatalf("the pager served a dirty run of %d units", n)
		}
	}
	sh := p.NewShard()
	sid, _ := sh.AllocRun(1)
	for _, n := range []int{1 << 54, 1 << 62, -1, 0} {
		if sh.Run(sid, n) != nil {
			t.Fatalf("the shard served a dirty run of %d units", n)
		}
	}
	if p.Run(id, 1) == nil || sh.Run(sid, 1) == nil {
		t.Fatal("a one-unit dirty run is unreadable")
	}
}
