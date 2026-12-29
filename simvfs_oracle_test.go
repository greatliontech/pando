package pando

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"maps"
	"math/rand/v2"
	"path/filepath"
	"slices"
	"sync"
	"syscall"
	"testing"
	"time"
)

type simVFSErr string

func (e simVFSErr) Error() string { return string(e) }

const (
	errSimCrashed    simVFSErr = "simVFS: crashed"
	errSimTransient  simVFSErr = "simVFS: transient I/O fault"
	errSimWriteGuard simVFSErr = "simVFS: write attempted while forbidWrite armed"
)

type closedWindowSnap struct {
	off  int64
	snap []byte
}

// simVFS is pando's unified deterministic in-memory fault, crash, subset-tear,
// fsyncgate, space-limit, and map-window verification VFS for root DB tests,
// eliminating ad-hoc per-test VFS wrappers while modeling real OS page-cache
// volatility and mprotect window invariants without host syscalls.
type simVFS struct {
	mu       sync.Mutex
	durable  []byte
	volatile []byte
	size     int64
	durSize  int64
	hi       int64
	maxCap   int64
	dirty4K  map[int64]struct{}

	ops        int
	pwrote     int64
	crashAt    int
	tearAt     int
	failOps    int
	crashed    bool
	diskLimit  int64
	forbidWr   bool
	cow        bool
	noWindows  bool
	osPageSize int64
	skipSyncs  int
	failSyncs  int

	openWins          int
	syncedOpenWindows bool
	wroteAfterClose   bool
	openRanges        map[[2]int64]bool
	closedSnaps       []closedWindowSnap
}

func newSimVFS(capacity int64) *simVFS {
	return &simVFS{
		durable:    make([]byte, capacity),
		volatile:   make([]byte, capacity),
		maxCap:     capacity,
		dirty4K:    map[int64]struct{}{},
		crashAt:    -1,
		tearAt:     -1,
		diskLimit:  -1,
		osPageSize: 4096,
		openRanges: map[[2]int64]bool{},
	}
}

func (v *simVFS) ResetFaults() {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.crashed = false
	v.crashAt = -1
	v.tearAt = -1
	v.failOps = 0
	v.diskLimit = -1
	v.forbidWr = false
	v.skipSyncs = 0
	v.failSyncs = 0
}

func (v *simVFS) Ops() int {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.ops
}

func (v *simVFS) ArmCrashAt(opIdx, tearBytes int) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.crashed = false
	v.crashAt = opIdx
	v.tearAt = tearBytes
}

func (v *simVFS) SetFsyncGate(skip, fail int) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.skipSyncs = skip
	v.failSyncs = fail
}

func (v *simVFS) SetDiskLimit(limit int64) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.diskLimit = limit
}

func (v *simVFS) SetForbidWrite(forbid bool) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.forbidWr = forbid
}

func (v *simVFS) CorruptDurableAt(off int64, xorMask byte) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.durable[off] ^= xorMask
	v.volatile[off] ^= xorMask
}

// Reboot restores the strict durable image (dropping all unsynced dirty 4 KiB
// blocks and reverting any unsynced shrink) and clears transient fault state.
func (v *simVFS) Reboot() {
	v.mu.Lock()
	defer v.mu.Unlock()
	copy(v.volatile[:v.hi], v.durable[:v.hi])
	v.size = v.durSize
	clear(v.dirty4K)
	v.openWins = 0
	clear(v.openRanges)
	v.closedSnaps = v.closedSnaps[:0]
	v.crashed = false
	v.crashAt = -1
	v.tearAt = -1
	v.failOps = 0
	v.skipSyncs = 0
	v.failSyncs = 0
}

// RebootSubset models subset writeback persistence on crash: each unsynced
// 4 KiB page independently persists whole, drops back to durable, or byte-tears
// at a deterministic offset drawn from rng.
func (v *simVFS) RebootSubset(rng *rand.Rand) {
	v.mu.Lock()
	defer v.mu.Unlock()
	pages := make([]int64, 0, len(v.dirty4K))
	for p := range v.dirty4K {
		pages = append(pages, p)
	}
	slices.Sort(pages)
	for _, pg := range pages {
		off := pg * 4096
		end := min(off+4096, v.maxCap)
		switch rng.IntN(3) {
		case 0:
			// Persist whole dirty 4 KiB block into durable image.
			copy(v.durable[off:end], v.volatile[off:end])
		case 1:
			// Drop dirty 4 KiB block back to prior durable bytes.
			copy(v.volatile[off:end], v.durable[off:end])
		case 2:
			// Byte-tear within the 4 KiB block.
			cut := off + int64(rng.IntN(int(end-off)))
			copy(v.durable[off:cut], v.volatile[off:cut])
			copy(v.volatile[cut:end], v.durable[cut:end])
		}
	}
	if v.size < v.durSize && rng.IntN(2) == 0 {
		// Unsynced shrink may revert on reboot.
		v.size = v.durSize
	} else {
		v.durSize = v.size
	}
	clear(v.dirty4K)
	v.openWins = 0
	clear(v.openRanges)
	v.closedSnaps = v.closedSnaps[:0]
	v.crashed = false
	v.crashAt = -1
	v.tearAt = -1
	v.failOps = 0
	v.skipSyncs = 0
	v.failSyncs = 0
}

func (v *simVFS) AssertWindowHygiene(t testing.TB) {
	t.Helper()
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.wroteAfterClose {
		t.Fatal("simVFS: detected write into map window after WindowClose")
	}
	if v.openWins != 0 {
		t.Fatalf("simVFS: %d map windows remained open", v.openWins)
	}
}

func (v *simVFS) stepLocked() (crashNow bool, err error) {
	if v.forbidWr {
		return false, errSimWriteGuard
	}
	if v.crashed {
		return false, errSimCrashed
	}
	if v.failOps > 0 {
		v.failOps--
		return false, errSimTransient
	}
	idx := v.ops
	v.ops++
	if v.crashAt >= 0 && idx >= v.crashAt {
		v.crashed = true
		return true, errSimCrashed
	}
	return false, nil
}

func (v *simVFS) markDirtyLocked(off, end int64) {
	if end > v.hi {
		v.hi = end
	}
	for pg := off / 4096; pg <= (end-1)/4096; pg++ {
		v.dirty4K[pg] = struct{}{}
	}
}

func (v *simVFS) AllocationIsCopyOnWrite() bool {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.cow
}

func (v *simVFS) OSPageSize() int64 {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.osPageSize
}

func (v *simVFS) Pread(b []byte, off int64) (int, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.crashed {
		return 0, errSimCrashed
	}
	if off < 0 {
		return 0, syscall.EINVAL
	}
	if len(b) == 0 {
		return 0, nil
	}
	if off >= v.size {
		return 0, io.EOF
	}
	end := min(off+int64(len(b)), v.size)
	n := copy(b, v.volatile[off:end])
	if n < len(b) {
		return n, io.EOF
	}
	return n, nil
}

func (v *simVFS) Pwrite(b []byte, off int64) error {
	v.mu.Lock()
	defer v.mu.Unlock()
	crashNow, err := v.stepLocked()
	if err != nil && !crashNow {
		return err
	}
	if len(b) == 0 {
		return err
	}
	end := off + int64(len(b))
	if end > v.maxCap {
		return syscall.ENOSPC
	}
	if v.diskLimit >= 0 && end > v.diskLimit {
		return syscall.ENOSPC
	}
	if crashNow {
		tear := len(b) / 2
		if v.tearAt >= 0 && v.tearAt <= len(b) {
			tear = v.tearAt
		}
		if tear > 0 {
			copy(v.volatile[off:off+int64(tear)], b[:tear])
			v.markDirtyLocked(off, off+int64(tear))
			if off+int64(tear) > v.size {
				v.size = off + int64(tear)
			}
		}
		return errSimCrashed
	}
	copy(v.volatile[off:end], b)
	v.markDirtyLocked(off, end)
	v.pwrote += int64(len(b))
	if end > v.size {
		v.size = end
		if v.size > v.durSize {
			v.durSize = v.size
		}
	}
	return nil
}

func (v *simVFS) Sync() error {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.forbidWr {
		return errSimWriteGuard
	}
	if v.crashed {
		return errSimCrashed
	}
	for _, cw := range v.closedSnaps {
		if !bytes.Equal(v.volatile[cw.off:cw.off+int64(len(cw.snap))], cw.snap) {
			v.wroteAfterClose = true
		}
	}
	v.closedSnaps = v.closedSnaps[:0]
	if v.openWins > 0 {
		v.syncedOpenWindows = true
	}
	if v.failSyncs > 0 {
		if v.skipSyncs > 0 {
			v.skipSyncs--
		} else {
			v.failSyncs--
			// Linux 4.13+ page-cache writeback failure drops dirty pages back
			// to durable state so a subsequent Sync without rewrite cannot make
			// lost writes appear durable.
			for pg := range v.dirty4K {
				off := pg * 4096
				end := min(off+4096, v.maxCap)
				copy(v.volatile[off:end], v.durable[off:end])
			}
			clear(v.dirty4K)
			return errSimTransient
		}
	}
	crashNow, err := v.stepLocked()
	if err != nil || crashNow {
		return err
	}
	copy(v.durable[:v.hi], v.volatile[:v.hi])
	v.durSize = v.size
	clear(v.dirty4K)
	return nil
}

func (v *simVFS) Truncate(size int64) error {
	v.mu.Lock()
	defer v.mu.Unlock()
	crashNow, err := v.stepLocked()
	if err != nil || crashNow {
		return err
	}
	if size < 0 {
		return syscall.EINVAL
	}
	if size > v.maxCap || (v.diskLimit >= 0 && size > v.diskLimit) {
		return syscall.ENOSPC
	}
	if size > v.size {
		clear(v.volatile[v.size:size])
		if size > v.hi {
			v.hi = size
		}
		v.size = size
		if size > v.durSize {
			v.durSize = size
		}
		return nil
	}
	v.size = size
	return nil
}

func (v *simVFS) WindowOpen(_ []byte, off, length int64) error {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.noWindows {
		return errSimTransient
	}
	crashNow, err := v.stepLocked()
	if err != nil || crashNow {
		return err
	}
	end := off + length
	if end > v.maxCap || (v.diskLimit >= 0 && end > v.diskLimit) {
		return syscall.ENOSPC
	}
	if end > v.size {
		v.size = end
		if end > v.durSize {
			v.durSize = end
		}
	}
	v.markDirtyLocked(off, end)
	v.openWins++
	v.openRanges[[2]int64{off, length}] = true
	return nil
}

func (v *simVFS) WindowClose(_ []byte, off, length int64) error {
	v.mu.Lock()
	defer v.mu.Unlock()
	key := [2]int64{off, length}
	if !v.openRanges[key] {
		panic(fmt.Sprintf("simVFS: WindowClose([%d,+%d)) without matching WindowOpen", off, length))
	}
	delete(v.openRanges, key)
	v.openWins--
	end := off + length
	v.markDirtyLocked(off, end)
	v.closedSnaps = append(v.closedSnaps, closedWindowSnap{
		off:  off,
		snap: append([]byte(nil), v.volatile[off:end]...),
	})
	return nil
}

func (v *simVFS) Map(maxSize int64) ([]byte, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if maxSize <= 0 || maxSize > v.maxCap {
		return nil, syscall.EINVAL
	}
	return v.volatile[:maxSize], nil
}

func (v *simVFS) Unmap([]byte) error    { return nil }
func (v *simVFS) Install() error        { return nil }
func (v *simVFS) Remove() error         { return nil }
func (v *simVFS) Close() error          { return nil }
func (v *simVFS) Populate([]byte) error { return nil }
func (v *simVFS) Cold([]byte) error     { return nil }
func (v *simVFS) Prefetch([]byte) error { return nil }
func (v *simVFS) Size() (int64, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.crashed {
		return 0, errSimCrashed
	}
	return v.size, nil
}

// --- Multi-backend Store Harness & Reference Model -----------------------

type backendMode struct {
	name string
	opt  Options
}

func allBackendModes() []backendMode {
	encKey := bytes.Repeat([]byte{0x4d}, 32)
	return []backendMode{
		{name: "mem-every-commit", opt: Options{Memory: true, MaxSize: 32 << 20}},
		{name: "mem-anchored", opt: Options{Memory: true, Anchored: true, MaxSize: 32 << 20}},
		{name: "mem-encrypted", opt: Options{Memory: true, EncryptionKey: encKey, MaxSize: 32 << 20}},
		{name: "mem-nochecksums", opt: Options{Memory: true, NoChecksums: true, MaxSize: 32 << 20}},
		{name: "os-every-commit", opt: Options{MaxSize: 32 << 20}},
		{name: "os-anchored", opt: Options{Anchored: true, MaxSize: 32 << 20}},
		{name: "os-encrypted", opt: Options{EncryptionKey: encKey, MaxSize: 32 << 20}},
		{name: "os-crossproc", opt: Options{
			MaxSize:      32 << 20,
			CrossProcess: &CrossProcessOptions{MaxReaders: 64, RetryInterval: 2 * time.Millisecond},
		}},
	}
}

func openBackendDB(t testing.TB, mode backendMode, init func(*Tx) error) (db *DB, path string) {
	t.Helper()
	if !mode.opt.Memory {
		path = filepath.Join(t.TempDir(), "harness.pando")
	}
	var err error
	db, err = OpenOrCreate(path, mode.opt, init)
	if err != nil {
		t.Fatalf("%s OpenOrCreate: %v", mode.name, err)
	}
	return db, path
}

type modelTree struct {
	cfg TreeConfig
	kv  map[string][]byte
}

type modelDB struct {
	trees map[string]*modelTree
}

func newModelDB() *modelDB {
	return &modelDB{trees: map[string]*modelTree{}}
}

func (m *modelDB) Clone() *modelDB {
	cp := &modelDB{trees: make(map[string]*modelTree, len(m.trees))}
	for name, tr := range m.trees {
		kv := make(map[string][]byte, len(tr.kv))
		for k, v := range tr.kv {
			kv[k] = append([]byte(nil), v...)
		}
		cp.trees[name] = &modelTree{cfg: tr.cfg, kv: kv}
	}
	return cp
}

func normalizeModelCfg(c TreeConfig) TreeConfig {
	if c.GroupTarget == 0 {
		c.GroupTarget = 16
	}
	return c
}

func (m *modelDB) CreateTree(name string, cfg TreeConfig) {
	m.trees[name] = &modelTree{cfg: normalizeModelCfg(cfg), kv: map[string][]byte{}}
}

func (m *modelDB) DropTree(name string) {
	delete(m.trees, name)
}

func (m *modelDB) Put(treeName string, k, v []byte) {
	m.trees[treeName].kv[string(k)] = append([]byte(nil), v...)
}

func (m *modelDB) Delete(treeName string, k []byte) {
	delete(m.trees[treeName].kv, string(k))
}

func (m *modelDB) DeleteRange(treeName string, lo, hi []byte) {
	kv := m.trees[treeName].kv
	for k := range kv {
		kb := []byte(k)
		if (lo == nil || bytes.Compare(kb, lo) >= 0) && (hi == nil || bytes.Compare(kb, hi) < 0) {
			delete(kv, k)
		}
	}
}

func (m *modelDB) ReplaceAll(treeName string, pairs [][2][]byte) {
	kv := make(map[string][]byte, len(pairs))
	for _, p := range pairs {
		kv[string(p[0])] = append([]byte(nil), p[1]...)
	}
	m.trees[treeName].kv = kv
}

// AssertMatches verifies db's live state, bidirectional cursors, point lookups,
// EstimateSpan bounds, Scrub health, and Stats unit-attribution conservation
// against m.
func (m *modelDB) AssertMatches(t testing.TB, db *DB, checkConfig bool) {
	t.Helper()
	wantNames := slices.Sorted(maps.Keys(m.trees))
	if err := db.View(func(tx *Tx) error {
		gotNames, err := tx.Trees(nil, nil)
		if err != nil {
			return fmt.Errorf("Trees(nil,nil): %w", err)
		}
		if !slices.Equal(gotNames, wantNames) {
			return fmt.Errorf("Trees = %v, want %v", gotNames, wantNames)
		}
		for _, name := range wantNames {
			mt := m.trees[name]
			tr, err := tx.Tree(name)
			if err != nil {
				return fmt.Errorf("Tree(%q): %w", name, err)
			}
			if checkConfig && tr.Config() != mt.cfg {
				return fmt.Errorf("Tree(%q).Config = %+v, want %+v", name, tr.Config(), mt.cfg)
			}
			wantKeys := slices.Sorted(maps.Keys(mt.kv))
			c := tr.Cursor()
			var fwd []string
			for ok := c.First(); ok; ok = c.Next() {
				k := string(c.Key())
				v, err := c.Value()
				if err != nil {
					return fmt.Errorf("Tree(%q) Cursor.Value(%q): %w", name, k, err)
				}
				if !bytes.Equal(v, mt.kv[k]) {
					return fmt.Errorf("Tree(%q) key %q = %x, want %x", name, k, v, mt.kv[k])
				}
				fwd = append(fwd, k)
			}
			if err := c.Err(); err != nil {
				return fmt.Errorf("Tree(%q) forward Cursor.Err: %w", name, err)
			}
			if !slices.Equal(fwd, wantKeys) {
				return fmt.Errorf("Tree(%q) forward keys len=%d, want %d", name, len(fwd), len(wantKeys))
			}

			var rev []string
			for ok := c.Last(); ok; ok = c.Prev() {
				rev = append(rev, string(c.Key()))
			}
			if err := c.Err(); err != nil {
				return fmt.Errorf("Tree(%q) reverse Cursor.Err: %w", name, err)
			}
			slices.Reverse(rev)
			if !slices.Equal(rev, wantKeys) {
				return fmt.Errorf("Tree(%q) reverse keys mismatch", name)
			}

			span, err := tr.EstimateSpan(nil, nil)
			if err != nil {
				return fmt.Errorf("Tree(%q) EstimateSpan: %w", name, err)
			}
			if (len(wantKeys) == 0 && span != 0) || (len(wantKeys) > 0 && span != 1) {
				return fmt.Errorf("Tree(%q) EstimateSpan(nil,nil) = %v (keys=%d)", name, span, len(wantKeys))
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("modelDB.AssertMatches View: %v", err)
	}

	if db.p.Checksums() || db.p.Encrypted() {
		rep, err := db.Scrub(context.Background())
		if err != nil || len(rep.Faults) != 0 {
			t.Fatalf("Scrub = (faults=%v, err=%v), want clean", rep.Faults, err)
		}
	}

	st := db.Stats()
	if st.FrontierUnits < 2 {
		t.Fatalf("Stats.FrontierUnits = %d, want >= 2", st.FrontierUnits)
	}
	if sum := st.RegistryUnitKinds.Leaf + st.RegistryUnitKinds.Branch + st.RegistryUnitKinds.Sidecar + st.RegistryUnitKinds.Overflow + st.RegistryUnitKinds.Bulk; sum != st.RegistryUnits {
		t.Fatalf("RegistryUnitKinds sum %d != RegistryUnits %d", sum, st.RegistryUnits)
	}
	if sum := st.DroppedTreeUnitKinds.Total(); sum != st.DroppedTreeUnits {
		t.Fatalf("DroppedTreeUnitKinds sum %d != DroppedTreeUnits %d", sum, st.DroppedTreeUnits)
	}
	ts := db.TreeStats()
	if ts.DroppedTreeUnitKinds.Total() != ts.DroppedTreeUnits || ts.RegistryUnitKinds.Total() != ts.RegistryUnits ||
		ts.DroppedTreeUnits != st.DroppedTreeUnits || ts.DroppedTreeUnitKinds != st.DroppedTreeUnitKinds ||
		ts.RegistryUnits != st.RegistryUnits || ts.RegistryUnitKinds != st.RegistryUnitKinds ||
		ts.RPLUnits != st.RPLUnits {
		t.Fatalf("TreeStats vs Stats aggregate mismatch: TreeStats=%+v Stats=%+v", ts, st)
	}
	for tn, u := range ts.TreeUnits {
		uk := ts.TreeUnitKinds[tn]
		if sum := uk.Leaf + uk.Branch + uk.Sidecar + uk.Overflow + uk.Bulk; sum != u {
			t.Fatalf("TreeUnitKinds[%q] sum %d != TreeUnits %d", tn, sum, u)
		}
	}
}
