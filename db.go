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
// CompactStep/DefragStep budgets, and TreeConfig.NodeSizeExp base).
const UnitSize = 4096

var (
	_ [UnitSize - node.UnitSize]struct{}
	_ [node.UnitSize - UnitSize]struct{}
	_ [WindowsAuto - WindowPolicy(pager.WindowsAuto)]struct{}
	_ [WindowPolicy(pager.WindowsAuto) - WindowsAuto]struct{}
	_ [WindowsOff - WindowPolicy(pager.WindowsOff)]struct{}
	_ [WindowPolicy(pager.WindowsOff) - WindowsOff]struct{}
	_ [WindowsOn - WindowPolicy(pager.WindowsOn)]struct{}
	_ [WindowPolicy(pager.WindowsOn) - WindowsOn]struct{}
)

// errSentinel is an immutable public sentinel error for pando-tier refusals.
type errSentinel string

func (e errSentinel) Error() string { return string(e) }

// ErrClosed reports an operation on a closed database.
const ErrClosed errSentinel = "pando: database closed"

// ErrFaulted wraps every refusal after a barrier failed — a
// checkpoint's in anchored sync, a slot barrier in either mode: the
// engine's state beyond its newest durable anchor has no durable copy
// and, once the kernel dropped the failed writeback's pages, no
// reliable cached one either, so reads and writes refuse until a
// reopen recovers that anchor (REQ-format-failed-barrier). The wrapped
// error carries the barrier's own failure.
const ErrFaulted = pager.ErrFaulted

// ErrCorrupt is the one verdict a consumer sees when the store cannot
// be trusted: every read of a rotten or malformed page, an Open that
// refuses a rotten or malformed file, every fault a scrub reports and
// a sweep refused on a mismatch wrap it, reachable by errors.Is.
// Beneath it, ErrDigest says a stored digest or AEAD authentication tag
// did not match the bytes (the medium changed them) and ErrStructure
// says the bytes are not a well-formed page, record or file — the format
// violated, or an invariant the engine's own structure should have
// upheld failed; a file in which no slot carries the store's magic is
// malformed, and one whose slots carry it (whatever their version bytes)
// but none verifies is the medium's: a store at its path always holds a
// durable verifying slot, and a crash tears only the slot being
// replaced, so none verifying means a durable slot was changed.
// Every verdict wraps one of the two. A configuration the file cannot
// serve (a mapping bound below its frontier, a format version other
// than this engine's, or a missing/wrong/malformed EncryptionKey
// reported via ErrInvalidKey) is refused without a verdict.
const (
	ErrCorrupt   = node.ErrCorrupt
	ErrDigest    = node.ErrDigest
	ErrStructure = node.ErrStructure
)

// ErrLocked is Open's refusal when an incompatible OS file lock is held
// on the store file — in this process or another (REQ-core-single-open).
// Single-process writable opens (Options.CrossProcess == nil && !Options.ReadOnly)
// take an exclusive OS lock on the store file; read-only opens (Options.ReadOnly)
// take a shared OS lock on the store file with zero sidecars and exclude both
// single-process writers and cross-process coordinators; cross-process opens
// (Options.CrossProcess != nil) take a shared OS lock on the store file and
// coordinate through <path>.lock, excluding both single-process writers and
// read-only handles. A lock that cannot be taken for any other reason (e.g. a
// filesystem without lock support, ENOLCK) refuses the open as a wrapped error
// rather than ErrLocked.
const ErrLocked = pager.ErrLocked

// The space edges (REQ-reclaim-space-edges). ErrNoSpace: the disk
// refused to allocate — at a batch's commit, every update of the
// batch fails with it, whether the slab write or the data barrier
// answered (a window whose allocation is refused has fallen back to
// slab buffers); at creation or recovery the open fails with it, a
// refused creation leaving no file a later open judges. ErrMaxSize:
// the mapping bound refused the batch's allocation frontier, every
// update of the batch failing with it; an open whose recovered
// frontier exceeds its MaxSize refuses with it as a configuration
// refusal. Neither is a corruption verdict, and neither latches —
// except a refusal met by the slot write or its barrier, which is
// the fault latch's: ErrFaulted wrapping the edge's error.
const (
	ErrNoSpace = pager.ErrNoSpace
	ErrMaxSize = pager.ErrMaxSize
)

// ErrInvalidKey reports a malformed encryption key length, opening an
// encrypted store without Options.EncryptionKey (or an unencrypted store
// with one), or a wrong key whose KeyCheck commitment fails on all
// outer-digest-valid candidate meta slots (REQ-format-encryption). It is
// never wrapped as ErrCorrupt.
const ErrInvalidKey = pager.ErrInvalidKey

// ErrReadersFull reports that all CrossProcessOptions.MaxReaders reader
// slots in <path>.lock are concurrently held by live snapshots or views
// when Options.CrossProcess != nil (REQ-core-cross-process).
const ErrReadersFull = pager.ErrReadersFull

// WindowPolicy selects the map-write window path (Options.Windows).
type WindowPolicy int

const (
	// WindowsAuto takes the window path except on a filesystem
	// detected to allocate copy-on-write.
	WindowsAuto WindowPolicy = iota
	// WindowsOff takes the slab path throughout.
	WindowsOff
	// WindowsOn takes the window path whatever the filesystem's
	// type, the caller guaranteeing the space or accepting a full
	// disk's fault.
	WindowsOn
)

// CrossProcessOptions configures opt-in local cross-process coordination
// (1 writer + N readers) via a disposable <path>.lock sidecar
// (REQ-core-cross-process). Nil on Options keeps exclusive single-process
// mode at zero memory, atomic, or sidecar cost.
type CrossProcessOptions struct {
	// MaxReaders bounds concurrent cross-process View and Snapshot pins
	// across all open handles (default 4096).
	MaxReaders int
	// RetryInterval sets the exclusive writer-lock poll cadence when
	// another process holds a write batch (default 50ms).
	RetryInterval time.Duration
}

// Options configures Open and Create. The zero value is ready to use.
type Options struct {
	// MaxSize bounds the mapping reservation (default 1 TiB; virtual
	// address space is the only cost).
	MaxSize int64
	// NoChecksums disables page digests at creation. Checksums are on by
	// default; reopening adopts the file's setting. Ignored when
	// EncryptionKey is set (XAES-256-GCM authenticates all frames and runs).
	NoChecksums bool
	// EncryptionKey enables store-level C2SP XAES-256-GCM encryption-at-rest
	// when non-empty. Must be empty (unencrypted) or exactly 32 bytes; any
	// other length, or opening an encrypted store without its matching key
	// (or an unencrypted store with a key), fails with ErrInvalidKey.
	EncryptionKey []byte
	// Anchored selects the anchored sync mode: Update returns once its
	// batch publishes in memory — no barrier per commit — and
	// Checkpoint (or Close) makes everything since the last anchor
	// durable in one barrier pair. A crash loses at most the commits
	// since the last anchor, never consistency. Default: every commit
	// syncs.
	Anchored bool
	// NoFullFsync opts macOS durability barriers down from
	// fcntl(F_FULLFSYNC) to host-buffer fsync(2) (faster when drive
	// write-cache power-loss loss is acceptable; ignored on Linux,
	// FreeBSD, and Windows).
	NoFullFsync bool
	// Windows is the map-write window policy — whether a bulk load or
	// a large value writes through a window into the mapping or takes
	// the slab path (copy into buffers, pwrite at commit). A window
	// reserves its blocks with fallocate before the first write, so a
	// full disk answers there as ErrNoSpace; on a filesystem whose
	// allocation is copy-on-write (btrfs, zfs, bcachefs) the write
	// fault or its writeback reserves data space and a full disk
	// answers with SIGBUS at the fault, which no process catches, or
	// a failed barrier later. WindowsAuto (the default) detects those
	// filesystems by type and takes the slab path there; WindowsOff
	// takes it everywhere — the declaration for what the engine
	// cannot see, a thin-provisioned block device; WindowsOn takes
	// the window path whatever the type, for a caller that guarantees
	// the space (a reserved pool, quota headroom) or accepts the
	// fault. Any other value is refused at Open. Per open, never
	// persisted: a store written either way reads back the same
	// (REQ-reclaim-space-edges).
	Windows WindowPolicy
	// Maintenance enables the engine-owned background maintenance
	// loop (sweep on surfaced leaks, compaction steps, periodic
	// scrubs). Nil = no loop; the per-operation calls remain
	// available either way.
	Maintenance *MaintenanceOptions
	// Hints are opt-in platform hints on the read mapping — advisory,
	// silently ignored where the platform, kernel, or build lacks
	// support; correctness never depends on one landing.
	Hints MapHints
	// CrossProcess enables local cross-process coordination (1 writer +
	// N readers) via <path>.lock when non-nil; requires every-commit
	// sync (Anchored == false). Nil (default) locks <path> exclusively
	// with zero cross-process overhead (REQ-core-cross-process).
	CrossProcess *CrossProcessOptions
	// ReadOnly opens an existing quiescent store in read-only mode
	// (O_RDONLY / GENERIC_READ) under a shared non-blocking OS lock with
	// zero sidecars and zero writes, syncs, or truncations, allowing N
	// concurrent read-only handles (including on 0444 files inside 0555
	// directories or read-only mounts) while excluding single-process
	// writers and CrossProcess handles with ErrLocked. Incompatible with
	// Create, Memory, Anchored, CrossProcess, and Maintenance; mutating
	// methods on the returned DB return ErrReadOnly (REQ-core-single-open,
	// REQ-batch-read-only).
	ReadOnly bool
	// Memory creates an ephemeral, pathless single-process store backed by
	// anonymous virtual memory with zero filesystem files, locks, or
	// barriers (REQ-core-memory). Supported by Create and OpenOrCreate
	// with path == ""; refused by Open (which never creates) and
	// incompatible with ReadOnly and CrossProcess. When MaxSize == 0,
	// MaxSize defaults to 64 GiB, committing physical pages lazily on
	// write, releasing shrunk tail pages back to the OS, and unmapping the
	// reservation on Close. Snapshot.CloneTo(dstPath) exports any pinned
	// state to a durable file on disk.
	Memory bool

	// writeQueueCap overrides defaultWriteQueueDepth in tests so DPOR and
	// saturation matrices can exercise full-queue transitions with small
	// goroutine counts. Zero uses defaultWriteQueueDepth (256).
	writeQueueCap int
}

// MapHints are opt-in, advisory memory-mapping hints on the shared read
// mapping. All are advisory: a platform, kernel, or build without the
// capability ignores them silently — correctness never depends on a hint
// landing.
type MapHints struct {
	// Populate pages the mapping in up to the recovered high-water mark at
	// open ahead of first access, trading open latency for fault-free first
	// reads (the cold-start scan shape).
	Populate bool
	// Cold advises the mapped pages unlikely-to-be-needed at close, releasing
	// page-cache pressure early on shutdown.
	Cold bool
	// Prefetch advises large extent runs (runs of at least four units) before
	// they are read.
	Prefetch bool
}

// DB is one open database: many concurrent snapshot readers, one
// serialized write path with group commit.
type DB struct {
	p         *pager.Pager
	committed atomic.Pointer[pager.Snap]

	// cat caches resolved registry entries per registry root; viewPool
	// recycles read-transaction state (a View is otherwise a fistful of
	// allocations on a sub-microsecond path); writeTx is the committer's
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
	// (nil = none); committer-confined like the pager state it
	// steers. defragRot rotates each circuit's tree-start position to
	// where a force-completed predecessor stopped (huge-tree coverage
	// under the slice cap); committer-confined with it.
	defrag    *defragCircuit
	defragRot int
	// sched is the maintenance tick's scheduling state
	// (REQ-maint-loop, REQ-maint-loop-failure). accelQuota — the
	// acceleration arming's remaining work quota — is touched from
	// the loop goroutine (maintTick; a test calling the tick directly
	// stands in for it) and from cadenced step closures on the
	// COMMITTER goroutine, the loop's blocking Update handshake
	// totally ordering every touch; sweepRefusedAt is the tick's
	// alone. No access may be added outside that handshake — a
	// non-blocking reader or an async step would be a real race.
	sched struct {
		accelQuota       int
		sweepRefusedAt   int
		compactRefusedAt int
		defragRefusedAt  int
	}
	// snapGate counts open public Snapshots; Close drains it before
	// unmapping (REQ-reclaim-close-drain) — a leaked snapshot
	// surfaces as a hang there, never a torn read.
	snapGate sync.WaitGroup

	writeq    chan *update
	closing   chan struct{}
	waitClose chan struct{}
	wg        sync.WaitGroup

	// treeUnits holds the per-tree write-attribution counter sets
	// (Stats.TreeUnits / Stats.TreeUnitKinds); counters live for the
	// open, keyed by tree name, attached to tree handles at Tx
	// wiring. regUnits is the registry tree's counter set.
	treeUnitsMu sync.Mutex
	treeUnits   map[string]*tree.UnitCounters
	regUnits    tree.UnitCounters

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
}

// Open opens the existing store at path. A missing path is refused
// with an error wrapping fs.ErrNotExist — Open never creates a store;
// Create and OpenOrCreate do, and a store being created is absent from
// its path until installed — and a file that is not a store with
// ErrCorrupt. Default single-process opens (!Options.ReadOnly &&
// Options.CrossProcess == nil) take an exclusive OS lock on the store
// file; Options.ReadOnly opens take a shared OS lock with zero sidecars
// or writes (excluding writers and CrossProcess coordinators); and
// Options.CrossProcess != nil opens take a shared OS lock coordinated
// via <path>.lock (excluding single-process writers and ReadOnly
// handles). Any incompatible lock refuses with ErrLocked, and a store
// file that cannot be locked at all refuses with a wrapped error before
// anything reads or writes the file.
func Open(path string, opt Options) (*DB, error) {
	return openWithVFS(path, opt, nil)
}

func openWithVFS(path string, opt Options, vfs pager.VFS) (*DB, error) {
	popt, err := pagerOptions(path, opt, vfs, false)
	if err != nil {
		return nil, err
	}
	p, err := pager.Open(path, popt)
	if err != nil {
		return nil, err
	}
	db, err := newDB(p, opt.writeQueueCap)
	if err != nil {
		p.Close()
		return nil, err
	}
	db.startLoop(opt)
	return db, nil
}

const openOrCreateMaxRetries = 8

// OpenOrCreate creates and initializes an in-memory store via
// Create(path, opt, init) when Options.Memory is set (requiring path == ""),
// and otherwise opens an existing store at path without calling init when Open
// succeeds, creates and initializes a new store via Create(path, opt, init)
// when path is absent (fs.ErrNotExist; refusing with ErrReadOnly if
// Options.ReadOnly is set), and falls back to Open(path, opt) without calling
// init again if a concurrent creator wins Install (fs.ErrExist), bounding
// retries if path is concurrently unlinked (REQ-core-open-or-create).
func OpenOrCreate(path string, opt Options, init func(*Tx) error) (*DB, error) {
	if opt.Memory {
		return Create(path, opt, init)
	}
	if _, err := pagerOptions(path, opt, nil, false); err != nil {
		return nil, err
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

// Create makes a fresh store and returns it open: when Options.Memory is set
// (requiring path == ""), it builds an ephemeral anonymous-VM store
// (REQ-core-memory); otherwise a path that exists, whatever it holds, is
// refused with an error wrapping fs.ErrExist before anything is written, the
// file is built under a temporary name beside path — created exclusively,
// locked before any byte — init is run as the store's first committed Update
// and made durable (anchored sync checkpoints it), and only then installed at
// path via exclusive rename and directory barrier (REQ-core-create).
func Create(path string, opt Options, init func(*Tx) error) (*DB, error) {
	return createWithVFS(path, opt, nil, init)
}

func createWithVFS(path string, opt Options, vfs pager.VFS, init func(*Tx) error) (*DB, error) {
	popt, err := pagerOptions(path, opt, vfs, true)
	if err != nil {
		return nil, err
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
			if werr = db.Checkpoint(); werr != nil {
				return werr
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if popt.CrossProcess != nil {
		if db.p.Coordinator() == nil {
			if err := db.p.AttachCoordinator(path, *popt.CrossProcess); err != nil {
				_ = db.Close()
				return nil, err
			}
		}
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
		Windows:       pager.WindowPolicy(opt.Windows),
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
// B+tree's frames, and starts the write path; a refused wiring leaves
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
// rather than handing back an unusable handle; individual tree records
// are decoded lazily per tree so one damaged record does not bar
// opening the rest of the database.
func (db *DB) verifyRegistry() error {
	check := func(tx *Tx) error {
		return walkRegistry(tx.reg(), nil, nil, func(string) error { return nil })
	}
	err := db.View(check)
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
		return db.runView(s, check)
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

// Close shuts the write path down and closes the file. In-flight
// updates finish; queued ones that lost the race fail with ErrClosed.
func (db *DB) Close() error {
	if !db.gate.shut(func() {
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
	return db.p.Close()
}

// View runs fn over a read-only snapshot of the latest committed state.
// Borrowed slices returned by reads are valid until fn returns; Close
// waits for live Views before unmapping. fn must not call Close.
func (db *DB) View(fn func(*Tx) error) error {
	mu, gidx, ok := db.gate.enter()
	if !ok {
		return ErrClosed
	}
	defer db.gate.exit(mu)
	if err := db.p.Faulted(); err != nil {
		return err
	}
	if db.coord != nil {
		return db.viewCrossProcess(gidx, fn)
	}
	if pager.WindowsShrinkGate {
		db.p.ShrinkRLock()
		defer db.p.ShrinkRUnlock()
	}
	s, stripe := pinSnapHint(&db.committed, gidx)
	defer s.Release(stripe)
	return db.runView(s, fn)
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
		return ferr
	}
	if errors.Is(fallback, pager.ErrCoordinatorClosed) {
		return ErrClosed
	}
	return fallback
}

// WaitCommit returns (currentSeq, nil) immediately when the latest committed
// sequence already exceeds afterSeq, or blocks until a commit advances Seq >
// afterSeq, ctx is canceled (ctx.Err()), the barrier fault latch trips
// (ErrFaulted), or DB.Close begins (ErrClosed) (REQ-core-commit-seq-and-wait).
// In single-process mode, unwaited commits pay zero allocations and zero atomic
// RMW operations.
func (db *DB) WaitCommit(ctx context.Context, afterSeq uint64) (uint64, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if db.gate.closing.Load() {
		return 0, ErrClosed
	}
	if err := db.p.Faulted(); err != nil {
		return 0, err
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
			return 0, err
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
			return 0, err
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
// after the pin lands, re-load the published state; if it moved, retry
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
	mu  sync.RWMutex
	pad [64]byte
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
