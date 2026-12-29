package pando

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"github.com/greatliontech/pando/internal/node"
	"github.com/greatliontech/pando/internal/pager"
	"github.com/greatliontech/pando/internal/tree"
)

// UnitSize is the store's fixed 4096-byte allocation unit (Stats.*Units,
// CompactStep/DefragStep budgets, and TreeConfig.NodeSize base).
const UnitSize = 4096

var (
	_ [UnitSize - node.UnitSize]struct{}
	_ [node.UnitSize - UnitSize]struct{}
	_ [WriteWindowsAuto - WriteWindowPolicy(pager.WindowsAuto)]struct{}
	_ [WriteWindowPolicy(pager.WindowsAuto) - WriteWindowsAuto]struct{}
	_ [WriteWindowsOff - WriteWindowPolicy(pager.WindowsOff)]struct{}
	_ [WriteWindowPolicy(pager.WindowsOff) - WriteWindowsOff]struct{}
	_ [WriteWindowsOn - WriteWindowPolicy(pager.WindowsOn)]struct{}
	_ [WriteWindowPolicy(pager.WindowsOn) - WriteWindowsOn]struct{}
)

// WriteWindowPolicy selects how bulk loads and large values write into the
// store file (Options.WriteWindows).
type WriteWindowPolicy int

const (
	// WriteWindowsAuto uses direct map-write windows where supported and falls
	// back to slab pwrite on copy-on-write filesystems (such as btrfs, ZFS,
	// and bcachefs).
	WriteWindowsAuto WriteWindowPolicy = iota
	// WriteWindowsOff always uses slab pwrite buffers (recommended for
	// thin-provisioned block devices where fallocate cannot guarantee space).
	WriteWindowsOff
	// WriteWindowsOn uses direct map-write windows where supported (Linux,
	// unencrypted, single-process file stores) regardless of filesystem type.
	// Encrypted, CrossProcess, Memory, and non-Linux stores always use slab
	// writes.
	WriteWindowsOn
)

// CrossProcessOptions configures opt-in local multi-process coordination via a
// disposable <path>.lock sidecar. Every participating process opens with a
// non-nil CrossProcess option (do not mix ReadOnly with CrossProcess): any
// open process may write (serialized one active write batch at a time across
// processes) while up to MaxReaders Views and Snapshots run concurrently. A
// nil pointer on Options selects exclusive single-process mode with zero
// coordination overhead.
type CrossProcessOptions struct {
	// MaxReaders bounds concurrent cross-process View and Snapshot pins
	// across all open handles (default 4096, maximum 1<<20).
	MaxReaders int
	// RetryInterval sets the upper bound for exclusive writer-lock polling
	// when another process holds a write batch (default 50ms).
	RetryInterval time.Duration
}

// Options configures Open, Create, and OpenOrCreate. The zero value opens a
// single-process, checksummed, every-commit-durable database with default
// settings.
type Options struct {
	// MaxSize bounds the store's virtual mapping reservation and maximum file
	// size. Defaults to 1 TiB for file-backed stores and 64 GiB when Memory is
	// true. Virtual address space is the only upfront cost, and reopening with
	// a larger MaxSize allows further growth.
	MaxSize int64
	// NoChecksums disables page and overflow digests when creating a store.
	// Checksums are enabled by default, and reopening adopts the store's
	// persisted setting. Ignored when EncryptionKey is set (XAES-256-GCM
	// authenticates all frames and overflow runs).
	NoChecksums bool
	// EncryptionKey enables store-level C2SP XAES-256-GCM encryption-at-rest
	// when non-empty. Must be empty (unencrypted) or exactly 32 bytes. Any
	// other length, opening an encrypted store with a missing or wrong key, or
	// supplying a key for an unencrypted store fails with ErrInvalidKey.
	EncryptionKey []byte
	// Anchored selects anchored durability: Update returns once its batch is
	// published in memory (no per-commit sync barrier), and Checkpoint or Close
	// flushes all commits since the last anchor in one barrier pair. A crash
	// loses at most un-checkpointed commits and never corrupts the store.
	// Incompatible with CrossProcess and ReadOnly.
	Anchored bool
	// NoFullFsync relaxes macOS durability barriers from fcntl(F_FULLFSYNC) to
	// fsync(2). Faster when drive write-cache loss on power failure is
	// acceptable, and ignored on Linux, FreeBSD, and Windows.
	NoFullFsync bool
	// WriteWindows selects whether bulk loads and large values write through
	// direct mmap write windows (Linux) or slab pwrite buffers. The default
	// (WriteWindowsAuto) disables direct windows on copy-on-write filesystems
	// to avoid SIGBUS on out-of-space faults. Use WriteWindowsOff on
	// thin-provisioned storage. Per-open setting (never persisted).
	WriteWindows WriteWindowPolicy
	// Maintenance enables an engine-managed background maintenance loop for
	// leak sweeps, incremental compaction/defragmentation, and periodic scrubs.
	// Nil disables background maintenance, while explicit maintenance methods
	// remain callable either way. Incompatible with ReadOnly.
	Maintenance *MaintenanceOptions
	// Hints supplies advisory memory-mapping hints on the read mapping. Hints
	// are silently ignored where unsupported by the OS or kernel.
	Hints MapHints
	// CrossProcess enables local multi-process coordination via a disposable
	// <path>.lock sidecar when non-nil: all participating processes open with
	// CrossProcess, any process may write (serialized one active write batch at
	// a time) while up to MaxReaders readers run concurrently. Requires
	// every-commit durability (Anchored == false) and a local filesystem path.
	// Incompatible with ReadOnly and Memory.
	CrossProcess *CrossProcessOptions
	// ReadOnly opens an existing quiescent store read-only (O_RDONLY /
	// GENERIC_READ) under a shared OS lock with zero writes, truncations,
	// syncs, or sidecars. Multiple ReadOnly handles may open the same store
	// concurrently (including on 0444 files or read-only mounts) while
	// excluding single-process writers and CrossProcess handles with ErrLocked.
	// Incompatible with Create, Memory, Anchored, CrossProcess, and
	// Maintenance. Mutating methods return ErrReadOnly.
	ReadOnly bool
	// Memory creates an ephemeral, pathless single-process store backed by
	// anonymous virtual memory with zero filesystem files, locks, or sync
	// barriers. Supported by Create and OpenOrCreate with path == "", refused
	// by Open, and incompatible with ReadOnly and CrossProcess. Physical pages
	// commit lazily on write and release on shrink or Close. Use
	// Snapshot.CloneTo to export a pinned state to a file on disk.
	Memory bool

	// writeQueueCap overrides defaultWriteQueueDepth in tests so DPOR and
	// saturation matrices can exercise full-queue transitions with small
	// goroutine counts. Zero uses defaultWriteQueueDepth (256).
	writeQueueCap int
}

// MapHints configures advisory OS hints on the store's shared read mapping.
// Unsupported hints are ignored silently and never affect correctness.
type MapHints struct {
	// Populate prefaults mapped pages up to the recovered high-water mark at
	// Open, trading open latency for fewer page faults on initial reads.
	Populate bool
	// Cold advises the OS on Close that mapped pages are unlikely to be needed
	// again soon, releasing page-cache pressure early.
	Cold bool
	// Prefetch advises the OS ahead of reading large overflow runs (at least
	// four 4 KiB units).
	Prefetch bool
}

// DB is an open pando database handle safe for concurrent use by multiple
// goroutines: concurrent snapshot readers do not block writers, and concurrent
// updates group-commit through a single serialized write path.
type DB struct {
	p         *pager.Pager
	committed atomic.Pointer[pager.Snap]

	// cat caches resolved registry entries per registry root. viewPool
	// recycles read-transaction state (a View is otherwise a fistful of
	// allocations on a sub-microsecond path), and writeTx is the committer's
	// persistent batch transaction, reset per batch.
	cat         atomic.Pointer[catalog]
	viewPool    sync.Pool
	updatePool  sync.Pool
	writeTx     *Tx
	groupTxs    []*Tx // committer-confined parallel-apply transaction pool
	groupShards []*pager.Shard
	groupActive []*Tx
	maint       *maintLoop
	// defrag is the maintenance loop's in-flight defrag circuit
	// (nil = none), committer-confined like the pager state it
	// steers. defragRot rotates each circuit's tree-start position to
	// where a force-completed predecessor stopped (huge-tree coverage
	// under the slice cap), committer-confined with it.
	defrag    *defragCircuit
	defragRot int
	// sched is the maintenance tick's scheduling state
	// (REQ-maint-loop, REQ-maint-loop-failure). accelQuota — the
	// acceleration arming's remaining work quota — is touched from
	// the loop goroutine (maintTick, or a test calling the tick directly
	// to stand in for it) and from cadenced step closures on the
	// COMMITTER goroutine, with the loop's blocking Update handshake
	// totally ordering every touch, while sweepRefusedAt is the tick's
	// alone. No access may be added outside that handshake — a
	// non-blocking reader or an async step would be a real race.
	sched struct {
		accelQuota       int
		sweepRefusedAt   int
		compactRefusedAt int
		defragRefusedAt  int
	}
	// snapGate counts open public Snapshots. Close drains it before
	// unmapping (REQ-reclaim-close-drain) — a leaked snapshot
	// surfaces as a hang there, never a torn read.
	snapGate sync.WaitGroup

	writeq    chan *update
	closing   chan struct{}
	waitClose chan struct{}
	wg        sync.WaitGroup

	// treeUnits holds the per-tree write-attribution counter sets
	// (TreeStats.TreeUnits / TreeStats.TreeUnitKinds) paired with the latest
	// commit sequence at which each entry was verified or committed live.
	// Counters live while their tree remains live during this open, keyed by
	// tree name and attached to tree handles at Tx wiring; committed drops
	// fold into droppedUnits. regUnits is the registry tree's counter set.
	treeUnitsSeq atomic.Uint64
	treeUnitsMu  sync.Mutex
	treeUnits    map[string]treeUnitEntry
	droppedUnits tree.UnitCounters
	regUnits     tree.UnitCounters

	// gate orders Update senders and live Views against Close across
	// cache-line-isolated stripes: both enter it (Update for the send,
	// View for the whole closure — borrowed slices reference the mapping,
	// and Close unmaps it), Close shuts it.
	gate stripedCloseGate

	stats dbStats

	// Tail-placed cross-process coordinator, lazy single-process WaitCommit
	// broadcast channel, and immutable registry configuration/layouts: kept at
	// the tail so single-process field offsets and cache lines above stay fixed.
	coord     *pager.Coordinator
	waitCh    atomic.Pointer[chan struct{}]
	regCfg    node.Config
	regLeaf   tree.Leaf
	regBranch tree.Branch

	// Committer-confined savepoint and scoped-batch partition scratch.
	saveSP         pager.Savepoint
	batchDefragSP  defragSavepoint
	updateDefragSP defragSavepoint
	partFind       map[string]int
	partParent     []int
	partGroupOf    []int
	partSlot       []int
	partGroups     [][]*update

	// Optional test hook fired inside compactStep's Update callback after
	// maintSteps increments (nil in production).
	maintCompactHook atomic.Pointer[func()]
}

// Open opens an existing store at path. It never creates a file: a missing path
// fails with an error wrapping fs.ErrNotExist, an incompatible OS lock fails
// with ErrLocked, a mismatched encryption key fails with ErrInvalidKey, and an
// invalid or damaged store fails with ErrCorrupt. Options.Memory is rejected by
// Open — use Create or OpenOrCreate for in-memory stores.
func Open(path string, opt Options) (*DB, error) {
	return openWithVFS(path, opt, nil)
}

func openWithVFS(path string, opt Options, vfs pager.VFS) (*DB, error) {
	popt, err := pagerOptions(path, opt, vfs, false)
	if err != nil {
		return nil, translateErr(err)
	}
	p, err := pager.Open(path, popt)
	if err != nil {
		return nil, translateErr(err)
	}
	db, err := newDB(p, opt.writeQueueCap)
	if err != nil {
		p.Close()
		return nil, translateErr(err)
	}
	db.startLoop(opt)
	return db, nil
}

const openOrCreateMaxRetries = 8

// OpenOrCreate opens an existing store at path without calling init, or creates
// and initializes a new store via Create(path, opt, init) if path does not
// exist. If a concurrent opener creates the store first, OpenOrCreate opens the
// newly installed store without calling init again. init may be nil. When
// Options.Memory is set (requiring path == ""), OpenOrCreate delegates directly
// to Create.
func OpenOrCreate(path string, opt Options, init func(*Tx) error) (*DB, error) {
	if opt.Memory {
		return Create(path, opt, init)
	}
	if _, err := pagerOptions(path, opt, nil, false); err != nil {
		return nil, translateErr(err)
	}
	var lastErr error
	for attempt := 0; attempt < openOrCreateMaxRetries; attempt++ {
		db, err := Open(path, opt)
		if err == nil {
			return db, nil
		}
		if !errors.Is(err, fs.ErrNotExist) {
			return nil, err
		}
		db, cerr := Create(path, opt, init)
		if cerr == nil {
			return db, nil
		}
		if !errors.Is(cerr, fs.ErrExist) {
			return nil, cerr
		}
		db, oerr := Open(path, opt)
		if oerr == nil {
			return db, nil
		}
		if !errors.Is(oerr, fs.ErrNotExist) {
			return nil, oerr
		}
		lastErr = oerr
	}
	return nil, fmt.Errorf("pando: OpenOrCreate %s exceeded concurrent unlink retries: %w", path, lastErr)
}

// Create builds a fresh store and returns it open. init (if non-nil) runs as
// commit 1 to create initial trees and seed data before the store becomes
// visible.
//
// For file-backed stores, Create fails with an error wrapping fs.ErrExist if
// path already exists. Otherwise it builds and syncs the initial commit in a
// temporary sibling file and atomically installs it at path via non-replacing
// rename. If init or installation fails, no file is left at path.
//
// When Options.Memory is true (requiring path == ""), Create builds an
// ephemeral anonymous virtual-memory store with no filesystem artifacts.
func Create(path string, opt Options, init func(*Tx) error) (*DB, error) {
	return createWithVFS(path, opt, nil, init)
}

func createWithVFS(path string, opt Options, vfs pager.VFS, init func(*Tx) error) (*DB, error) {
	popt, err := pagerOptions(path, opt, vfs, true)
	if err != nil {
		return nil, translateErr(err)
	}
	var db *DB
	err = pager.CreateInstalled(path, popt, func(p *pager.Pager, setClose func(func() error)) error {
		var werr error
		if db, werr = newDB(p, opt.writeQueueCap); werr != nil {
			return werr
		}
		setClose(db.Close)
		fn := init
		if fn == nil {
			fn = func(*Tx) error { return nil }
		}
		if werr = db.enqueueFirst(fn); werr != nil {
			return werr
		}
		if opt.Anchored {
			if werr = db.Checkpoint(context.Background()); werr != nil {
				return werr
			}
		}
		return nil
	})
	if err != nil {
		return nil, translateErr(err)
	}
	if popt.CrossProcess != nil {
		db.coord = db.p.Coordinator()
	}
	db.startLoop(opt)
	return db, nil
}

// pagerOptions maps the public options onto the pager's, refusing
// what the policy does not admit.
func pagerOptions(path string, opt Options, vfs pager.VFS, fresh bool) (pager.Options, error) {
	var crossProc *pager.CoordinatorOptions
	if opt.CrossProcess != nil {
		crossProc = &pager.CoordinatorOptions{
			MaxReaders:    opt.CrossProcess.MaxReaders,
			RetryInterval: opt.CrossProcess.RetryInterval,
			NoFullFsync:   opt.NoFullFsync,
		}
	}
	popt := pager.Options{
		MaxSize:       opt.MaxSize,
		Checksums:     !opt.NoChecksums,
		EncryptionKey: opt.EncryptionKey,
		Anchored:      opt.Anchored,
		ReadOnly:      opt.ReadOnly,
		Memory:        opt.Memory,
		NoFullFsync:   opt.NoFullFsync,
		Hints:         pager.MapHints(opt.Hints),
		VFS:           vfs,
		Windows:       pager.WindowPolicy(opt.WriteWindows),
		CrossProcess:  crossProc,
	}
	if err := pager.ValidateOptions(path, popt, fresh); err != nil {
		return pager.Options{}, err
	}
	if opt.ReadOnly && opt.Maintenance != nil {
		return pager.Options{}, fmt.Errorf("pando: ReadOnly mode cannot be combined with Maintenance")
	}
	return popt, nil
}

const defaultWriteQueueDepth = 256

// newDB wires the handle over an open pager, verifies the registry
// B+tree's frames, and starts the write path. A refused wiring leaves
// the pager the caller's to close. The maintenance loop is the caller's
// to start (startLoop), after a creation's first commit.
func newDB(p *pager.Pager, writeQueueCap int) (*DB, error) {
	regLeaf, regBranch := tree.RegistryLayouts()
	db := &DB{
		p:         p,
		closing:   make(chan struct{}),
		waitClose: make(chan struct{}),
		coord:     p.Coordinator(),
		regCfg:    tree.RegistryConfig(p.Checksums(), p.Encrypted()),
		regLeaf:   regLeaf,
		regBranch: regBranch,
	}
	db.viewPool.New = func() any { return &Tx{} }
	if !p.ReadOnly() {
		qcap := defaultWriteQueueDepth
		if writeQueueCap > 0 {
			qcap = writeQueueCap
		}
		db.writeq = make(chan *update, qcap)
		db.updatePool.New = func() any {
			return &update{
				pooled:   true,
				scopeBuf: make([]string, 0, 4),
				done:     make(chan struct{}, 1),
			}
		}
		db.writeTx = &Tx{}
	}
	p.SnapshotPublish(&db.committed)
	db.treeUnitsSeq.Store(p.Meta().Seq)
	if !p.ReadOnly() && p.LeakPending() {
		db.recordSkip(p.Meta().Seq, 0)
	}
	if err := db.verifyRegistry(); err != nil {
		return nil, err
	}
	if !p.ReadOnly() {
		db.wg.Add(1)
		go db.committer()
	}
	return db, nil
}

// verifyRegistry walks the registry B+tree's frames once at open so a
// store whose directory pages rotted while closed is refused at Open
// rather than handing back an unusable handle, bulk-seeding db.cat with
// every valid tree record in one pass while skipping any damaged record
// so opening healthy sibling trees succeeds and opening the damaged tree
// fails lazily with ErrCorrupt.
func (db *DB) verifyRegistry() error {
	err := db.View(db.verifyAndSeedRegistry)
	if db.coord != nil && errors.Is(err, ErrReadersFull) {
		if werr := db.coord.AcquireWriterDirect(context.Background(), nil); werr != nil {
			return werr
		}
		defer db.coord.ReleaseWriter()
		adopted, serr := db.p.SyncFromDiskForWrite(&db.committed)
		if serr != nil {
			return serr
		}
		if adopted {
			if db.p.LeakPending() {
				db.recordSkip(db.p.Meta().Seq, 0)
			}
			db.coord.PublishCommit(db.p.Meta().Seq)
		}
		if pager.WindowsShrinkGate {
			db.p.ShrinkRLock()
			defer db.p.ShrinkRUnlock()
		}
		s, stripe := pinSnap(&db.committed)
		defer s.Release(stripe)
		return db.runView(s, db.verifyAndSeedRegistry)
	}
	return err
}

// startLoop starts the engine-owned maintenance loop when the options
// ask for one.
func (db *DB) startLoop(opt Options) {
	if opt.Maintenance != nil {
		db.startMaintenance(*opt.Maintenance)
	}
}

// Close shuts down the database, flushing any un-anchored commits in Anchored
// mode, stopping background maintenance, and releasing locks and memory
// mappings.
//
// In-flight updates and views finish normally, while queued updates that do not
// start fail with ErrClosed. Close blocks until every open Snapshot on this DB
// has been closed — a leaked Snapshot will cause Close to block indefinitely. Do
// not call Close from inside a View, Update, or Snapshot.View closure. Calling
// Close more than once returns ErrClosed.
func (db *DB) Close() error {
	if !db.gate.shut(func() {
		if db.maint != nil {
			db.maint.cancel()
		}
		close(db.waitClose)
		db.notifyFaultWaiters()
	}) {
		return ErrClosed
	}
	close(db.closing)
	if db.coord != nil {
		db.coord.WakeWaiters()
	}
	db.wg.Wait()
	db.stopMaintenance()
	if db.defrag != nil || db.p.CircuitExclusionCount() > 0 {
		db.p.SetCircuitExclusions(nil)
		db.defrag = nil
	}
	db.snapGate.Wait()
	return translateErr(db.p.Close())
}

// View runs fn over a consistent read-only snapshot of the latest committed
// state. Borrowed value slices returned by Tree.Get and Cursor.Value are
// read-only and valid only until fn returns. Do not modify them, and copy if
// needed longer. fn must not call DB.Close.
func (db *DB) View(fn func(*Tx) error) error {
	mu, gidx, ok := db.gate.enter()
	if !ok {
		return ErrClosed
	}
	defer db.gate.exit(mu)
	if err := db.p.Faulted(); err != nil {
		return translateErr(err)
	}
	if db.coord != nil {
		return translateErr(db.viewCrossProcess(gidx, fn))
	}
	if pager.WindowsShrinkGate {
		db.p.ShrinkRLock()
		defer db.p.ShrinkRUnlock()
	}
	s, stripe := pinSnapHint(&db.committed, gidx)
	defer s.Release(stripe)
	return translateErr(db.runView(s, fn))
}

func (db *DB) viewCrossProcess(gidx int, fn func(*Tx) error) error {
	slotIdx, err := db.coord.AcquireReaderSlot()
	if err != nil {
		if errors.Is(err, pager.ErrCoordinatorClosed) {
			return ErrClosed
		}
		return err
	}
	defer db.coord.ReleaseReaderSlot(slotIdx)
	s, stripe, err := db.p.AcquireSharedSnap(slotIdx, gidx, &db.committed)
	if err != nil {
		return err
	}
	defer s.Release(stripe)
	if pager.WindowsShrinkGate {
		db.p.ShrinkRLock()
		defer db.p.ShrinkRUnlock()
	}
	db.reconcileAdoptedTreeUnits(s, s.Root(), s.Seq())
	return db.runView(s, fn)
}

func (db *DB) notifyWaiters() {
	if chp := db.waitCh.Load(); chp != nil {
		if ch := db.waitCh.Swap(nil); ch != nil {
			close(*ch)
		}
	}
}

func (db *DB) notifyFaultWaiters() {
	db.notifyWaiters()
	if db.coord != nil {
		db.coord.WakeWaiters()
	}
}

// waitCommitAbortErr enforces ErrClosed > ErrFaulted > fallback precedence on
// WaitCommit error exits.
func (db *DB) waitCommitAbortErr(fallback error) error {
	if db.gate.closing.Load() {
		return ErrClosed
	}
	if ferr := db.p.Faulted(); ferr != nil {
		return translateErr(ferr)
	}
	if errors.Is(fallback, pager.ErrCoordinatorClosed) {
		return ErrClosed
	}
	return translateErr(fallback)
}

// WaitCommit returns (currentSeq, nil) immediately if the latest committed
// sequence already exceeds afterSeq, or blocks until a commit advances
// Seq > afterSeq, ctx is canceled (returning ctx.Err()), the handle latches on
// a barrier fault (ErrFaulted), or DB.Close begins (ErrClosed). Works in both
// single-process and CrossProcess modes.
func (db *DB) WaitCommit(ctx context.Context, afterSeq uint64) (uint64, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if db.gate.closing.Load() {
		return 0, ErrClosed
	}
	if err := db.p.Faulted(); err != nil {
		return 0, translateErr(err)
	}
	if db.coord != nil {
		seq, err := db.coord.WaitCommit(ctx, db.waitClose, afterSeq, db.p.Faulted, db.p.ReadDurableSeq)
		if err != nil {
			return 0, db.waitCommitAbortErr(err)
		}
		return seq, nil
	}

	for {
		if db.gate.closing.Load() {
			return 0, ErrClosed
		}
		if err := db.p.Faulted(); err != nil {
			return 0, translateErr(err)
		}
		if cur := db.committed.Load().Seq(); cur > afterSeq {
			return cur, nil
		}
		select {
		case <-ctx.Done():
			return 0, db.waitCommitAbortErr(ctx.Err())
		case <-db.waitClose:
			return 0, ErrClosed
		default:
		}

		chp := db.waitCh.Load()
		if chp == nil {
			ch := make(chan struct{})
			if db.waitCh.CompareAndSwap(nil, &ch) {
				chp = &ch
			} else {
				chp = db.waitCh.Load()
				if chp == nil {
					continue
				}
			}
		}
		if db.gate.closing.Load() {
			return 0, ErrClosed
		}
		if err := db.p.Faulted(); err != nil {
			return 0, translateErr(err)
		}
		if cur := db.committed.Load().Seq(); cur > afterSeq {
			return cur, nil
		}
		select {
		case <-*chp:
		case <-ctx.Done():
			return 0, db.waitCommitAbortErr(ctx.Err())
		case <-db.waitClose:
			return 0, ErrClosed
		}
	}
}

// runView is the shared read-closure lifecycle: pooled transaction
// over a pinned state. The CALLER owns the pin and whatever gate
// keeps it held across fn.
func (db *DB) runView(s *pager.Snap, fn func(*Tx) error) error {
	var tx *Tx
	if freshHandles {
		tx = &Tx{}
	} else {
		tx = db.viewPool.Get().(*Tx)
	}
	tx.reset(db, s, nil, s.Root(), s.Meta().Seq)
	defer func() {
		tx.release()
		if !freshHandles {
			db.viewPool.Put(tx)
		}
	}()
	return fn(tx)
}

// pinSnap acquires the newest published snapshot, pin-then-revalidate:
// after the pin lands, re-load the published state, and if it moved, retry
// on the newer one (REQ-reclaim-pin).
func pinSnap(committed *atomic.Pointer[pager.Snap]) (*pager.Snap, int) {
	return pinSnapHint(committed, int(rand.Uint64()))
}

func pinSnapHint(committed *atomic.Pointer[pager.Snap], hint int) (*pager.Snap, int) {
	s := committed.Load()
	for {
		stripe := s.AcquireHint(hint)
		s2 := committed.Load()
		if s2 == s {
			return s, stripe
		}
		s.Release(stripe)
		s = s2
	}
}

const closeGateStripes = 32

type closeGateStripe struct {
	mu sync.RWMutex
	_  [64]byte // pad to a cache line: stripes must not share one
}

// stripedCloseGate shards the database's read-held closure gate across
// cache-line-padded RWMutex stripes so concurrent View/Update admission
// avoids shared readerCount cache-line contention while Close still drains
// all active readers without deadlocking nested Views (REQ-reclaim-close-drain).
type stripedCloseGate struct {
	closing atomic.Bool
	closed  atomic.Bool
	shutMu  sync.Mutex
	_       [64]byte
	stripes [closeGateStripes]closeGateStripe
}

func (g *stripedCloseGate) enter() (*sync.RWMutex, int, bool) {
	idx := int(rand.Uint64() & (closeGateStripes - 1))
	mu := &g.stripes[idx].mu
	if !mu.TryRLock() {
		return nil, 0, false
	}
	if g.closing.Load() {
		mu.RUnlock()
		return nil, 0, false
	}
	return mu, idx, true
}

func (*stripedCloseGate) exit(mu *sync.RWMutex) {
	mu.RUnlock()
}

func (g *stripedCloseGate) shut(onClosing func()) bool {
	g.shutMu.Lock()
	defer g.shutMu.Unlock()
	if g.closed.Load() {
		return false
	}
	// Arm closing before acquiring stripe write locks so a nested View
	// inside an active View on another stripe refuses immediately instead
	// of deadlocking, and wake any parked WaitCommit callers immediately.
	g.closing.Store(true)
	if onClosing != nil {
		onClosing()
	}
	for i := range g.stripes {
		g.stripes[i].mu.Lock()
	}
	g.closed.Store(true)
	for i := range g.stripes {
		g.stripes[i].mu.Unlock()
	}
	return true
}

// closeGate is the compact single-mutex read-held closure gate used by
// individual Snapshot handles: readers enter non-blocking so nested
// acquisitions under a pending shut refuse immediately rather than
// deadlocking (REQ-reclaim-close-drain).
type closeGate struct {
	mu     sync.RWMutex
	closed bool
}

func (g *closeGate) enter() bool {
	if !g.mu.TryRLock() {
		return false
	}
	if g.closed {
		g.mu.RUnlock()
		return false
	}
	return true
}

func (g *closeGate) exit() { g.mu.RUnlock() }

func (g *closeGate) shut(onShut func()) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed {
		return false
	}
	g.closed = true
	if onShut != nil {
		onShut()
	}
	return true
}
