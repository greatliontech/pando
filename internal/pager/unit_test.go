package pager

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"syscall"
	"testing"

	"github.com/greatliontech/pando/internal/file"
	"github.com/greatliontech/pando/internal/node"
)

// TestRollbackDeletesAllocRecords pins the tracking map's rollback
// hygiene (REQ-reclaim-alloc-tracking): a serial rollback deletes
// the records of what it discards while pre-savepoint records survive
// untouched; an abort drops the whole batch's records.
func TestRollbackDeletesAllocRecords(t *testing.T) {
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: newMemVFS()})
	if err != nil {
		t.Fatal(err)
	}
	p.trackAllocs = true
	keep, _ := p.AllocRun(5)
	mid, _ := p.AllocRun(5)
	sp := p.Save()
	gone, _ := p.AllocRun(4)
	if len(p.allocSeqs) != 14 {
		t.Fatalf("records before rollback: %d, want 14 (5 + 5 + 4)", len(p.allocSeqs))
	}
	p.RollbackTo(sp)
	for i := 0; i < 4; i++ {
		if seq, ok := p.allocSeqs[gone+node.UnitID(i)]; ok {
			t.Fatalf("rolled-back unit %d keeps alloc record %d", gone+node.UnitID(i), seq)
		}
	}
	for _, first := range []node.UnitID{keep, mid} {
		for i := 0; i < 5; i++ {
			if seq, ok := p.allocSeqs[first+node.UnitID(i)]; !ok || seq != 1 {
				t.Fatalf("pre-savepoint unit %d: record (%d, %v), want 1", first+node.UnitID(i), seq, ok)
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
	// POSIX guarantees lowest-free FD reuse across closes, whereas Windows allocates
	// Win32 HANDLE values from a sparse handle table, so skip only the FD
	// numeric delta check there while still asserting lock release below.
	if runtime.GOOS != "windows" {
		if after := lowestFree(); after > before+2 {
			t.Fatalf("%d failed Opens moved the lowest free descriptor from %d to %d", opens, before, after)
		}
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
// (REQ-reclaim-log): maintSegReserve 4 KiB segments.
func TestUnitSegReserveDenomination(t *testing.T) {
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: newMemVFS()})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	if got := p.segReserveUnits(); got != maintSegReserve {
		t.Fatalf("segment reserve %d units, want %d", got, maintSegReserve)
	}
}

// TestUnitMaintJudgeRunVersusTotal pins the two halves of the judge's
// answer separately: capacity that is sufficient in TOTAL but split
// across disjoint runs no single run spans must be refused, a run whose
// fitting subrange sits past a bar must be admitted, and extra
// ancestor units add to the total unit requirement.
func TestUnitMaintJudgeRunVersusTotal(t *testing.T) {
	// Two separate 4-unit runs: total 8 >= 5, but no 5-unit run exists.
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: newMemVFS()})
	if err != nil {
		t.Fatal(err)
	}
	base := p.highWater
	p.highWater += 32
	p.poolAdd(base, 4)
	p.poolAdd(base+16, 4)
	if p.MaintCanAllocPooled(5, 0, 1) {
		t.Fatal("two disjoint 4-unit runs admitted a 5-unit item — total capacity without a spanning run")
	}
	// One 4-unit run covers (4, 0) but not (4, 1); adding a separate
	// 1-unit run covers (4, 1).
	pExtra, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: newMemVFS()})
	if err != nil {
		t.Fatal(err)
	}
	baseExtra := pExtra.highWater
	pExtra.highWater += 16
	pExtra.poolAdd(baseExtra, 4)
	if !pExtra.MaintCanAllocPooled(4, 0, 1) {
		t.Fatal("4-unit run refused a (4, 0) item")
	}
	if pExtra.MaintCanAllocPooled(4, 1, 1) {
		t.Fatal("single 4-unit run admitted item+ancestor needing 5 units total")
	}
	pExtra.poolAdd(baseExtra+8, 1)
	if !pExtra.MaintCanAllocPooled(4, 1, 1) {
		t.Fatal("4-unit run plus 1-unit run refused a (4, 1) item")
	}
	// One 16-unit run with an interior bar: subranges of 4 and 8; the
	// 8 past the bar answers the demand.
	p2, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: newMemVFS()})
	if err != nil {
		t.Fatal(err)
	}
	base2 := p2.highWater
	p2.highWater += 16
	p2.poolAdd(base2, 16)
	p2.SetCircuitExclusions([]node.UnitRange{{Lo: base2 + 4, Hi: base2 + 8}})
	if !p2.MaintCanAllocPooled(5, 0, 1) {
		t.Fatal("the 8-unit subrange past the bar was not admitted — the walk stopped early")
	}
}

// TestMaintJudgeCountsSingleUnitRun pins that a one-unit pooled run
// is capacity: the tombstone skip must not swallow live single units.
func TestMaintJudgeCountsSingleUnitRun(t *testing.T) {
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: newMemVFS()})
	if err != nil {
		t.Fatal(err)
	}
	base := p.highWater
	p.highWater += 4
	p.poolAdd(base, 1)
	if !p.MaintCanAllocPooled(1, 0, 1) {
		t.Fatal("a pooled single unit was not judged servable")
	}
}

// TestMaintJudgeSkipsTombstones pins the walk across a tombstoned run
// — a fully consumed INTERIOR entry the lazy pool leaves in place,
// counted (the head position never holds one: full consumption
// there advances the consumed head): it is skipped, never a stop —
// the fitting run behind it still counts.
func TestMaintJudgeSkipsTombstones(t *testing.T) {
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: newMemVFS()})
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
	if !p.MaintCanAllocPooled(4, 0, 1) {
		t.Fatal("an interior tombstone stopped the judge's walk before the fitting run behind it")
	}
}

// TestCrashSubsetSweep is the subset-persistence crash sweep: at every
// crash point, a seeded draw persists each dirty 4 KiB page whole,
// loses it, or tears it — and recovery must land on a CONSISTENT
// committed generation bounded by [the durable floor, the attempted
// gens]: subset persistence may only move recovery forward, never
// into inconsistency. The durable floor holds because synced bytes are
// never subject to the draws.
func TestCrashSubsetSweep(t *testing.T) {
	golden := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: golden})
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
			p, err := Create("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v})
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
				t.Fatalf("crashAt %d subset %d: recovery failed: %v", crashAt, subsetSeed, err)
			}
			gen := checkState(t, rp, genRoots)
			// gen -1 is the EMPTY database (root 0, seq 0):
			// legitimate when creation's own slots subset-
			// persisted before any commit anchored.
			if gen == -1 && maxDurableGen <= 0 {
				continue
			}
			if gen < maxDurableGen || gen > 3 {
				t.Fatalf("crashAt %d subset %d: recovered gen %d outside [%d, 3]",
					crashAt, subsetSeed, gen, maxDurableGen)
			}
		}
	}
}

// TestWindowCrashSubsetSweep drives the subset-persistence sweep over
// WINDOW traffic — runs written through the map-write alias, the one
// write channel that bypasses Pwrite. Pins that window bytes are
// subject to the persistence draws like any unsynced write (the
// harness marks a window's range dirty at open) and that recovery
// stays consistent: every recovered generation's windowed run reads
// back exactly.
func TestWindowCrashSubsetSweep(t *testing.T) {
	const pages = (128 << 10) / UnitSize // 128 KiB
	commitWin := func(p *Pager, gen int) (node.UnitID, bool, error) {
		id, buf, ok := p.AllocWindowRun(pages)
		if !ok {
			return 0, false, nil
		}
		for u := 0; u < pages; u++ {
			copy(buf[u*UnitSize:], payload(UnitSize, gen, u))
		}
		return id, true, p.Commit(id)
	}
	golden := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: golden})
	if err != nil {
		t.Fatal(err)
	}
	genRoots := map[node.UnitID]int{}
	for gen := 1; gen <= 3; gen++ {
		root, ok, err := commitWin(p, gen)
		if !ok {
			t.Fatalf("window path refused (pages %d)", pages)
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
			p, err := Create("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v})
			if err != nil {
				t.Fatal(err)
			}
			maxDurableGen := 0
			for gen := 1; gen <= 3; gen++ {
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
					if !bytes.Equal(run[u*UnitSize:(u+1)*UnitSize], payload(UnitSize, g, u)) {
						t.Fatalf("crashAt %d subset %d: gen %d unit %d content mismatch after recovery", crashAt, subsetSeed, g, u)
					}
				}
			}
		}
	}
}

// TestSubsetModelCoversWindowWrites pins the harness model itself: the
// subset-persistence draws must be able to diverge from the all-lost
// image for BOTH write channels — pwrites and map-window writes.
func TestSubsetModelCoversWindowWrites(t *testing.T) {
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
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	_, wbuf, ok := p.AllocWindowRun(32)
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
	if _, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v2}); err != nil {
		t.Fatal(err)
	}
	blk := make([]byte, UnitSize)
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
		for cls, units := range []int{1, 2, 4, 8, 16} {
			id, b := p.AllocFrames(1, units)
			for i := range b {
				b[i] = 0x11
			}
			if err := p.Commit(id); err != nil {
				t.Fatal(err)
			}
			pooled := len(p.pool[cls])
			if pooled == 0 {
				t.Fatalf("units=%d: committed frame buffer did not return to pool[%d]", units, cls)
			}
			_, b = p.AllocFrames(1, units)
			if len(p.pool[cls]) != pooled-1 {
				t.Fatalf("units=%d: allocation did not hit pool[%d]", units, cls)
			}
			poisoned := true
			for _, c := range b {
				if c != 0xAA {
					poisoned = false
					break
				}
			}
			if poisoned != poison {
				t.Fatalf("units=%d poisonRecycled=%v: recycled buffer poisoned=%v", units, poison, poisoned)
			}
			p.Abort()
		}
		// Verify Shard.AllocFrames and Shard.RollbackTo share the multi-unit pool too.
		s := p.NewShard()
		sp := s.Save()
		_, sb := s.AllocFrames(1, 4)
		for i := range sb {
			sb[i] = 0x22
		}
		before := len(p.pool[2])
		s.RollbackTo(sp)
		if len(p.pool[2]) != before+1 {
			t.Fatalf("Shard.RollbackTo did not recycle 4-unit buffer: got %d, want %d", len(p.pool[2]), before+1)
		}
		_, sb2 := s.AllocFrames(1, 4)
		if (sb2[0] == 0xAA) != poison {
			t.Fatalf("Shard recycled 4-unit buffer poison mismatch: got 0x%x for poison=%v", sb2[0], poison)
		}
		p.Fold(s)
		p.Abort()
		p.Close()
	}
}

// TestOpenRefusesAMetaWithAnImpossibleUnitSize pins the open's
// structural verdict on any meta whose unit size differs from the
// fixed 4 KiB unit (REQ-core-corruption-verdict): slots rewritten to
// say 3000, 2048, or 8192, with digests restamped so recovery decodes
// them, refuse as ErrStructure.
func TestOpenRefusesAMetaWithAnImpossibleUnitSize(t *testing.T) {
	for _, badUnit := range []uint32{3000, 2048, 8192} {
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
		m.UnitSize = badUnit
		file.EncodeMeta(raw, m)
		if err := os.WriteFile(path, raw, 0o644); err != nil {
			t.Fatal(err)
		}
		if _, err := openOrCreate(path, Options{poisonRecycled: true}); !errors.Is(err, node.ErrStructure) {
			t.Fatalf("unitSize=%d: open = %v, want ErrStructure", badUnit, err)
		}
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
		if len(raw) <= 2*UnitSize {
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
		if len(raw) != 2*UnitSize {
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
	if runtime.GOOS == "linux" {
		if _, ok := p.f.(windowedVFS); !ok {
			t.Fatal("the Linux OS vfs's window capability is not seen through the pager")
		}
	}
	if runtime.GOOS != "windows" {
		if _, ok := p.f.(hintVFS); !ok {
			t.Fatal("the Unix OS vfs's hint capability is not seen through the pager")
		}
	} else {
		if _, ok := p.f.(mappedGrowthVFS); !ok {
			t.Fatal("the Windows OS vfs's EnsureMapped capability is not seen through the pager")
		}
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
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: newMemVFS()})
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
		if cap(arm.run) != len(arm.run) || len(arm.run) != 2*UnitSize {
			t.Fatalf("%s: run len %d cap %d, want both %d", arm.name, len(arm.run), cap(arm.run), 2*UnitSize)
		}
	}
}

// TestDirtyRunRefusesACountThatWrapsItsBytes pins the dirty-page
// serving branch against a unit count a rotten length names: the
// count is bounded by the buffer before it is multiplied, so a
// product that wraps to zero cannot hand back an empty run as
// readable — through the pager and a shard alike.
func TestDirtyRunRefusesACountThatWrapsItsBytes(t *testing.T) {
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: newMemVFS()})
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
