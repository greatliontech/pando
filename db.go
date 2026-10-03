package pando

import (
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/greatliontech/pando/internal/node"
	"github.com/greatliontech/pando/internal/pager"
	"github.com/greatliontech/pando/internal/tree"
)

// ErrClosed reports an operation on a closed database.
var ErrClosed = errors.New("pando: database closed")

// ErrFaulted wraps every refusal after a barrier failed — a
// checkpoint's in anchored sync, a slot barrier in either mode: the
// engine's state beyond its newest durable anchor has no durable copy
// and, once the kernel dropped the failed writeback's pages, no
// reliable cached one either, so reads and writes refuse until a
// reopen recovers that anchor (REQ-format-failed-barrier). The wrapped
// error carries the barrier's own failure.
var ErrFaulted = pager.ErrFaulted

// ErrCorrupt is the one verdict a consumer sees when the store cannot
// be trusted: every read of a rotten or malformed page, an Open that
// refuses a rotten or malformed file, every fault a scrub reports and
// a sweep refused on a mismatch wrap it, reachable by errors.Is.
// Beneath it, ErrDigest says a stored digest did not match the bytes
// (the medium changed them) and ErrStructure says the bytes are not
// a well-formed page, record or file — the format violated, or an
// invariant the engine's own structure should have upheld failed; a
// file in which no slot carries the store's magic is malformed, and
// one whose slots carry it (whatever their version bytes) but none
// verifies is the medium's: a store at its path always holds a
// durable verifying slot, and a crash tears only the slot being
// replaced, so none verifying means a durable slot was changed.
// Every verdict wraps one of the two. A configuration the file cannot
// serve (another unit size, a mapping bound below its frontier, a
// format version other than this engine's) is refused without a
// verdict.
var (
	ErrCorrupt   = node.ErrCorrupt
	ErrDigest    = node.ErrDigest
	ErrStructure = node.ErrStructure
)

// ErrLocked is Open's refusal while another open of the same store
// file is live — in this process or another (REQ-core-single-open).
// The exclusion is an exclusive advisory flock on the store file
// itself, held for the open's lifetime and released by Close and by
// the process's death, so other tools observe it with flock(1). A lock
// that cannot be taken for any other reason (a filesystem without
// flock support, ENOLCK) refuses the open too, as a wrapped error
// rather than ErrLocked.
var ErrLocked = pager.ErrLocked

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
var (
	ErrNoSpace = pager.ErrNoSpace
	ErrMaxSize = pager.ErrMaxSize
)

// Options configures Open. The zero value is ready to use.
type Options struct {
	// UnitSize is the allocation unit in bytes — a power of two in
	// [1024, 4096], fixed at creation (default 4096). Leave it zero
	// to adopt an existing file's unit; a nonzero value that differs
	// from the file's refuses the open.
	UnitSize int
	// MaxSize bounds the mapping reservation (default 1 TiB; virtual
	// address space is the only cost).
	MaxSize int64
	// NoChecksums disables page digests at creation. Checksums are on by
	// default; reopening adopts the file's setting.
	NoChecksums bool
	// Anchored selects the anchored sync mode: Update returns once its
	// batch publishes in memory — no barrier per commit — and
	// Checkpoint (or Close) makes everything since the last anchor
	// durable in one barrier pair. A crash loses at most the commits
	// since the last anchor, never consistency. Default: every commit
	// syncs.
	Anchored bool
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
	// vfs overrides the pager's OS seam (root-tier tests inject
	// faults); nil selects the real filesystem.
	vfs pager.VFS
	// Maintenance enables the engine-owned background maintenance
	// loop (sweep on surfaced leaks, compaction steps, periodic
	// scrubs). Nil = no loop; the per-operation calls remain
	// available either way.
	Maintenance *MaintenanceOptions
	// Hints are opt-in platform hints on the read mapping — advisory,
	// silently ignored where the platform, kernel, or build lacks
	// support; correctness never depends on one landing.
	Hints MapHints
}

// MapHints are opt-in, advisory memory-mapping hints: Populate trades
// open latency for fault-free first reads (the cold-start scan shape);
// Cold releases page-cache pressure early at close. Silently ignored
// where the platform, kernel, or build lacks support.
type MapHints = pager.MapHints

// DB is one open database: many concurrent snapshot readers, one
// serialized write path with group commit.
type DB struct {
	p         *pager.Pager
	committed atomic.Pointer[pager.Snap]

	// cat caches resolved registry entries per registry root; viewPool
	// recycles read-transaction state (a View is otherwise a fistful of
	// allocations on a sub-microsecond path); writeTx is the committer's
	// persistent batch transaction, reset per batch.
	cat      atomic.Pointer[catalog]
	viewPool sync.Pool
	writeTx  *Tx
	maint    *maintLoop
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
		accelQuota int
		// sweepRefusedAt is the tick at which a sweep last met a
		// corruption verdict, 0 for none: the tick re-runs the sweep
		// at the bootstrap cadence from there, not every tick — the
		// verdict changes only when the acquirable states do
		// (REQ-maint-loop-failure).
		sweepRefusedAt int
		// compactRefusedAt and defragRefusedAt are sweepRefusedAt for
		// the tick's compaction and defragmentation steps, each its
		// own: a step refused on a corruption verdict (a frame its
		// relocation judged rotten) is retried at the bootstrap
		// cadence, never every tick — the rot stands until the frame
		// is rewritten or its tree dropped — while the other step
		// keeps its schedule.
		compactRefusedAt int
		defragRefusedAt  int
	}
	// snapGate counts open public Snapshots; Close drains it before
	// unmapping (REQ-reclaim-close-drain) — a leaked snapshot
	// surfaces as a hang there, never a torn read.
	snapGate sync.WaitGroup

	writeq  chan *update
	closing chan struct{}
	wg      sync.WaitGroup

	// treeUnits holds the per-tree write-attribution counter sets
	// (Stats.TreeUnits / Stats.TreeUnitKinds); counters live for the
	// open, keyed by tree name, attached to tree handles at Tx
	// wiring. regUnits is the registry tree's counter set.
	treeUnitsMu sync.Mutex
	treeUnits   map[string]*tree.UnitCounters
	regUnits    tree.UnitCounters

	// gate orders Update senders and live Views against Close: both
	// enter it (Update for the send, View for the whole closure —
	// borrowed slices reference the mapping, and Close unmaps it),
	// Close shuts it. So once Close proceeds, no send can slip in after
	// the committer's final drain (a bare select on the closing channel
	// could: with buffer space both cases are ready and the send may
	// win the race), and no View still holds mapping memory when the
	// unmap happens.
	gate closeGate

	stats dbStats
}

type dbStats struct {
	commits, batches, parallelBatches, updates, updateErrors atomic.Uint64
	applyNanos, syncNanos                                    atomic.Uint64
	retiredUnits                                             atomic.Uint64
	sweptUnits, scrubbedUnits, scrubFaults, relocatedUnits   atomic.Uint64
	// skips is the leak signal lenient drops arm: one record per
	// published batch with a fault, against the batch's commit seq,
	// cleared by a sweep that completed over states none of which
	// precedes that seq (REQ-reclaim-drop-lenient). Under skipsMu.
	skipsMu                   sync.Mutex
	skips                     []leakSkip
	maintSteps                atomic.Uint64
	maintTicks                atomic.Uint64 // loop-private: cadenced ticks only, carries the loop's bootstrap window
	maintCalls                atomic.Uint64 // explicit CompactStep calls only, carries their drain amortization window
	defragTicks               atomic.Uint64 // loop-private: cadenced defrag ticks, carries its bootstrap window
	defragPacked              atomic.Uint64 // units re-entered contiguous by completed circuits (vacated units count in relocatedUnits per slice)
	maintIdle                 atomic.Bool   // last step produced no frontier release
	maintSkips, maintTailFree atomic.Uint64
	// reusedUnits mirrors the pager's counter: written by the committer
	// after each batch (the pager itself is single-goroutine state).
	reusedUnits atomic.Uint64
	// applying is the size of the batch the committer currently holds
	// (collected off the queue, not yet published) — the in-flight
	// half of the write backlog.
	applying atomic.Uint64
	// waiters counts callers blocked at admission on a full queue —
	// the saturation edge (REQ-batch-write-pressure).
	waiters atomic.Uint64
	// maintErrors counts the background loop's failed operations
	// (REQ-maint-loop-failure).
	maintErrors atomic.Uint64
}

// Stats is a snapshot of the engine's counters. ApplyNanos and
// SyncNanos split the write path at the apply/publication boundary:
// apply time crowding the sync window is the evidence that triggers
// parallel apply.
type Stats struct {
	Commits         uint64 // durable root swaps
	Batches         uint64 // write batches (>= Commits: all-failed batches publish nothing)
	ParallelBatches uint64 // batches whose scoped updates partitioned into parallel groups
	Updates         uint64 // Update closures run
	UpdateErrors    uint64 // closures that returned an error (rolled back)
	ApplyNanos      uint64 // time applying closures
	SyncNanos       uint64 // time in commit I/O (write + fsync + meta)
	RetiredUnits    uint64 // units handed to reclamation by committed batches
	ReusedUnits     uint64 // units served from the retired-page log this open
	Quarantined     uint64 // retired-page-log truncations found at open, each leaking the unreadable segments past the cut
	SkippedUnits    uint64 // units lenient drops left to the sweep, until a sweep completed over states none of which precedes their drop — a signal, not a measure: 0 while a signal stands whose units are unknown (a reopen's mark) or all zero (REQ-reclaim-drop-lenient)

	// Open-snapshot accounting (instantaneous).
	OpenPins        uint64 // live pins: public Snapshots plus in-flight Views
	PinnedStates    uint64 // distinct committed states those pins hold
	OldestPinnedSeq uint64 // oldest pinned commit seq; 0 = nothing pinned

	// Write pressure (REQ-batch-write-pressure) and the reclaim
	// backlog (REQ-reclaim-backlog): instantaneous counts, never
	// monotonic, each beside the denominator a level divides it by.
	// WriteBacklog is the updates admitted and not yet published —
	// queued plus the batch being applied — and WriteSlots the queue's
	// capacity, the bound each of those halves obeys; WriteWaiters the
	// callers blocked at admission on a full queue, the saturation
	// edge; ReclaimBacklogUnits the retired-page log's listed units
	// awaiting reuse or release at the last published state,
	// pin-blocked included; FrontierUnits the allocation frontier at
	// that same state and MaxSizeUnits the mapping bound in units it
	// cannot pass. WritePressure reads the three admission numbers
	// alone, without the mutex and the maps.
	WriteBacklog        uint64 // updates queued or in the applying batch
	WriteWaiters        uint64 // callers blocked at admission: the saturation edge
	WriteSlots          uint64 // the write queue's slots: the bound each half of WriteBacklog obeys — queued at most the slots, the applying batch at most the slots — so a level is backlog over slots
	ReclaimBacklogUnits uint64 // log-listed units awaiting reuse or release
	FrontierUnits       uint64 // the allocation frontier in units at the last published state: the units below it, the meta region, the free pool and the log's listed units included — not the file's size, which lags a release and holds unpublished grows
	MaxSizeUnits        uint64 // the mapping bound in units (MaxSize over the unit size, rounded down): the frontier's ceiling, ErrMaxSize past it — so a level is frontier over bound
	WrittenBytes        uint64 // physical bytes written this open (composed blocks + meta slots)

	// Per-tree write attribution (this open). TreeUnits maps tree
	// name to units the tree produced — shadow copies, fresh
	// allocations, extent runs — counted at allocation, so each
	// count is an upper bound on durably written units (a savepoint
	// rollback or abort discards allocations already counted; exact
	// when no batch aborts or rolls back). RegistryUnits is the same
	// counter for the registry tree; RPLUnits the retired-page-log
	// segment storage (no tree's units — segments scale with
	// retirement churn and dominate the non-tree writes). The residual
	// WrittenBytes - unitSize*(sum(TreeUnits)+RegistryUnits+RPLUnits)
	// is meta slots, sub-block composition rounding, plus checkpoint
	// republication. The upper-bound
	// caveat above applies to all three counter kinds — TreeUnits/
	// RegistryUnits on the SERIAL write path (savepoint rollback
	// discards counted allocations; parallel-apply shards retire
	// rolled-back units instead, so shard-applied batches count
	// exactly), and RPLUnits when a batch composes its segments and
	// the commit then aborts.
	TreeUnits     map[string]uint64
	RegistryUnits uint64
	RPLUnits      uint64

	// TreeUnitKinds decomposes each tree's TreeUnits count by the
	// node kind produced (kinds sum to the tree's TreeUnits entry by
	// construction — both come from one snapshot; the same
	// upper-bound caveat applies). The decomposition names where a
	// tree's physical unit production lives: leaf rewrites, interior
	// churn (message-buffer pages included — a buffered tree's branch
	// column IS its buffer traffic), sidecars, overflow extents,
	// bulk-load runs. Production, not write-path writes: maintenance
	// relocation copies (compaction, defrag) land in the same columns
	// as mutation COW — bracket a maintenance-on run against a
	// maintenance-off run to separate them. RegistryUnitKinds is the
	// registry tree's decomposition, whose Total() is RegistryUnits.
	TreeUnitKinds     map[string]UnitKinds
	RegistryUnitKinds UnitKinds

	// Maintenance counters (this open).
	SweptUnits     uint64 // leaked units a sweep re-entered into reclamation
	ScrubbedUnits  uint64 // node units a scrub re-verified
	ScrubFaults    uint64 // digest mismatches scrubs surfaced
	RelocatedUnits uint64 // units maintenance relocation vacated (compaction off the tail, defrag out of its window)
	ReleasedUnits  uint64 // units released by frontier lowering
	MaintErrors    uint64 // background-loop operations that failed (REQ-maint-loop-failure)
	MaintSteps     uint64 // compaction/defrag steps run — loop ticks and explicit calls
	MaintSkips     uint64 // loop ticks the idle cadences declined (no walk, no drain, no commit)
	MaintTailFree  uint64 // steps whose tail-free probe reported releasable
	DefragPacked   uint64 // units re-entered contiguous by completed defrag circuits
}

// update is one queued Update closure and its reply channel; a
// checkpoint request rides the same queue with a nil fn.
type update struct {
	fn         func(*Tx) error
	scope      []string // declared write scope; nil = whole database
	checkpoint bool
	// first marks a creation's initializing update: its batch
	// publishes even when the closure wrote nothing, since the first
	// commit is what makes the created file a store (REQ-core-create).
	first    bool
	done     chan struct{}
	err      error
	panicVal any
}

// Open opens the existing store at path. A missing path is refused
// with an error wrapping fs.ErrNotExist — Open never creates a store;
// Create does, and a store being created is absent from its path
// until installed — and a file that is not a store with ErrCorrupt. It
// refuses with ErrLocked while another open of the file is live, in
// this process or another, and with a wrapped error when the store
// file cannot be locked at all; the refusal is taken before anything
// reads or writes the file. The lock is released by Close — though a
// fork elsewhere in the process, between its fork and its exec,
// briefly holds copies of every descriptor, so a reopen racing one
// right after Close can see ErrLocked for that instant.
func Open(path string, opt Options) (*DB, error) {
	popt, err := pagerOptions(opt)
	if err != nil {
		return nil, err
	}
	p, err := pager.Open(path, popt)
	if err != nil {
		return nil, err
	}
	db, err := newDB(p)
	if err != nil {
		p.Close()
		return nil, err
	}
	db.startLoop(opt)
	return db, nil
}

// Create makes a fresh store at path and returns it open: a path that
// exists, whatever it holds, is refused with an error wrapping
// fs.ErrExist before anything is written, and the caller opens it
// instead; otherwise the file is built under a temporary name beside
// the path — created exclusively, the store lock taken before any
// byte — init run as the store's first committed Update and made
// durable (anchored sync checkpoints it), and only then the file
// installed at the path by an exclusive rename and the name made
// durable. The path names nothing until that install: an Open racing
// the creation finds it absent (fs.ErrNotExist), and ErrLocked only
// once the store is there and held. Of concurrent creations of one
// path exactly one installs; the others are refused with fs.ErrExist
// and open it. Nothing precedes the initializing commit: the
// maintenance loop starts after it. A nil init creates an empty
// store; its first commit publishes all the same.
//
// A crash before the install leaves nothing at the path — at most
// the temporary beside it (`.<name>.create-<random>`), which no Open
// or Create is refused by — and an init that fails or panics, or a
// creation refused at any step, removes the temporary and returns
// the failure (the panic re-raised): a retry is refused by nothing
// (REQ-core-create).
func Create(path string, opt Options, init func(*Tx) error) (_ *DB, err error) {
	popt, err := pagerOptions(opt)
	if err != nil {
		return nil, err
	}
	p, err := pager.Create(path, popt)
	if err != nil {
		return nil, err
	}
	// Every failure past this point — the handle's wiring, init's
	// error or panic, a publication failure, the checkpoint, the
	// install — undoes the creation: the file unlinked under its
	// current name while still locked, then the handle closed, the
	// undo's own failures joined onto the cause (a panic propagates
	// past the undo).
	done := false
	var db *DB
	defer func() {
		if done {
			return
		}
		if rerr := p.Remove(); rerr != nil {
			err = errors.Join(err, fmt.Errorf("pando: removing the refused creation: %w", rerr))
		}
		var cerr error
		if db != nil {
			cerr = db.Close()
		} else {
			cerr = p.Close()
		}
		if cerr != nil {
			err = errors.Join(err, cerr)
		}
	}()
	if db, err = newDB(p); err != nil {
		return nil, err
	}
	if init == nil {
		init = func(*Tx) error { return nil }
	}
	if err = db.enqueue(&update{fn: init, first: true, done: make(chan struct{})}); err != nil {
		return nil, err
	}
	if opt.Anchored {
		if err = db.Checkpoint(); err != nil {
			return nil, err
		}
	}
	// The store is durable under its temporary name; the path names
	// it from here on.
	if err = p.Install(); err != nil {
		return nil, err
	}
	done = true
	db.startLoop(opt)
	return db, nil
}

// pagerOptions maps the public options onto the pager's, refusing
// what the format or the policy does not admit.
func pagerOptions(opt Options) (pager.Options, error) {
	switch opt.UnitSize {
	case 0, 1024, 2048, 4096:
	default:
		// Outside the format's unit range — forbidden outright
		// (REQ-format-units), not deferred.
		return pager.Options{}, fmt.Errorf("pando: unit size %d outside the supported units (power of two in [1024, 4096])", opt.UnitSize)
	}
	var windows pager.WindowPolicy
	switch opt.Windows {
	case WindowsAuto:
		windows = pager.WindowsAuto
	case WindowsOff:
		windows = pager.WindowsOff
	case WindowsOn:
		windows = pager.WindowsOn
	default:
		// Refused, never defaulted: an unknown value falling to the
		// window path would be the unsafe direction on a filesystem
		// the policy exists to refuse.
		return pager.Options{}, fmt.Errorf("pando: unknown window policy %d", opt.Windows)
	}
	return pager.Options{
		UnitSize:  opt.UnitSize,
		MaxSize:   opt.MaxSize,
		Checksums: !opt.NoChecksums,
		Anchored:  opt.Anchored,
		Hints:     opt.Hints,
		VFS:       opt.vfs,
		Windows:   windows,
	}, nil
}

// newDB wires the handle over an open pager and starts the write
// path; a refused wiring leaves the pager the caller's to close. The
// maintenance loop is the caller's to start (startLoop), after a
// creation's first commit.
func newDB(p *pager.Pager) (*DB, error) {
	db := &DB{
		p:       p,
		writeq:  make(chan *update, 256),
		closing: make(chan struct{}),
	}
	db.viewPool.New = func() any { return &Tx{} }
	db.writeTx = &Tx{}
	p.SnapshotPublish(db.committed.Store)
	if p.LeakPending() {
		// A lenient drop's signal outlived its open: armed again, its
		// units unknown (the file carries the mark alone), settled by
		// the first sweep — nothing older than the recovered state is
		// acquirable.
		db.recordSkip(0, 0)
	}
	// The registry's reserved-form records must pair before anything is
	// served (REQ-core-reserved-names): a reserved name without its
	// logical tree is a foreign or half-written registry, and the open
	// fails whole rather than serving a namespace the consumer cannot
	// reason about.
	if err := db.validateReservedNames(); err != nil {
		return nil, err
	}
	db.wg.Add(1)
	go db.committer()
	return db, nil
}

// startLoop starts the engine-owned maintenance loop when the options
// ask for one.
func (db *DB) startLoop(opt Options) {
	if opt.Maintenance != nil {
		db.startMaintenance(*opt.Maintenance)
	}
}

// historySuffix is the one reserved form the registry admits: a history
// tree's name is its logical tree's name followed by this suffix
// (REQ-hist-composition).
const historySuffix = "\x00history"

// validateReservedNames walks the registry once at open: every name in
// the reserved form must be a logical name — one carrying no 0x00 —
// followed by the history suffix, with that logical tree present.
func (db *DB) validateReservedNames() error {
	return db.View(func(tx *Tx) error {
		names, err := tx.trees(nil, nil, true)
		if err != nil {
			return err
		}
		present := make(map[string]bool, len(names))
		for _, n := range names {
			present[n] = true
		}
		for _, n := range names {
			if !reservedName(n) {
				continue
			}
			logical, ok := strings.CutSuffix(n, historySuffix)
			if !ok || reservedName(logical) || !present[logical] {
				return fmt.Errorf("%w: registry record %q is in the reserved form without its logical tree", tree.ErrCorrupt, n)
			}
		}
		return nil
	})
}

// publishCatEntry adds a resolved registry entry to the catalog for
// regRoot, replacing the map wholesale. Concurrent publishers may drop
// each other's entries — only repeated resolution work, never wrong
// results: entries are pure functions of the immutable registry root.
func (db *DB) publishCatEntry(seq uint64, name string, ent catEntry) {
	old := db.cat.Load()
	m := make(map[string]catEntry, 8)
	if old != nil && old.seq == seq {
		for k, v := range old.m {
			m[k] = v
		}
	}
	m[name] = ent
	db.cat.Store(&catalog{seq: seq, m: m})
}

// Close shuts the write path down and closes the file. In-flight
// updates finish; queued ones that lost the race fail with ErrClosed.
func (db *DB) Close() error {
	if !db.gate.shut(nil) {
		return ErrClosed
	}
	close(db.closing)
	db.wg.Wait()
	// After the committer drained, a loop operation in flight has
	// resolved (ErrClosed at worst); only the winning Close reaches
	// here, so the stop is single-shot.
	db.stopMaintenance()
	// Drain-gate: every open public Snapshot must release before the
	// mapping goes away — borrowed slices stay valid to the last
	// Close (REQ-reclaim-close-drain).
	db.snapGate.Wait()
	return db.p.Close()
}

// View runs fn over a read-only snapshot of the latest committed state.
// Borrowed slices returned by reads are valid until fn returns; Close
// waits for live Views before unmapping. fn must not call Close. Reads
// nested inside fn belong on fn's own Tx, which serves any tree at the
// same pinned state; a View or Update issued from inside fn is not
// refused, but once a Close is pending it returns ErrClosed at once
// (never blocking on the Close that fn's own gate is holding up), and
// a nested View would observe a newer state than fn does.
func (db *DB) View(fn func(*Tx) error) error {
	if !db.gate.enter() {
		return ErrClosed
	}
	defer db.gate.exit()
	if err := db.p.Faulted(); err != nil {
		return err
	}
	s, stripe := pinSnap(db.committed.Load)
	// Deferred, not sequenced after runView: a panic or runtime.Goexit
	// escaping fn unwinds through here, and a pin released only on
	// the return path would stay held forever — silently, since the
	// gate exit above IS deferred, so Close would not even hang on it
	// while reclamation never passed the dead pin. The order matters:
	// registered after the gate exit, this release runs before it, so
	// Close can never unmap under a raised pin.
	defer s.Release(stripe)
	return db.runView(s, fn)
}

// runView is the shared read-closure lifecycle: pooled transaction
// over a pinned state. The CALLER owns the pin and whatever gate
// keeps it held across fn (the engine's close gate for transient
// Views, the snapshot's own gate for long-lived ones).
func (db *DB) runView(s *pager.Snap, fn func(*Tx) error) error {
	var tx *Tx
	if freshHandles {
		tx = &Tx{}
	} else {
		tx = db.viewPool.Get().(*Tx)
	}
	tx.reset(db, s, nil, s.Root(), s.Meta().Seq)
	// Deferred for the same reason the caller's pin release is: the
	// release poisons every handle the closure opened, so a handle
	// retained across a panic panics on use exactly as one retained
	// across a return does (until the pooled object is reissued, per
	// release) — with the pin gone, an unpoisoned one would read
	// reused pages instead.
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
// on the newer one. The total order over these sequentially consistent
// atomics is what guarantees any reclaim-floor scan running after a
// later publication observes the pin — a pin that failed revalidation
// is released before any page access, so pages it might have
// referenced are never read.
func pinSnap(load func() *pager.Snap) (*pager.Snap, int) {
	s := load()
	for {
		stripe := s.Acquire()
		s2 := load()
		if s2 == s {
			return s, stripe
		}
		s.Release(stripe)
		s = s2
	}
}

// Update queues fn for the write path and waits for its outcome: fn ran
// against the serialized write state and its changes are durable — in
// anchored sync, published, becoming durable at the next Checkpoint or
// Close — or fn failed (error or panic) and its changes were rolled
// back; other closures in the same batch are isolated from the
// failure. Batching is the engine's: closures queued together commit
// under one fsync. fn must not call Update on the same DB (the write
// path is single).
func (db *DB) Update(fn func(*Tx) error) error {
	return db.enqueue(&update{fn: fn, done: make(chan struct{})})
}

// enqueue submits one update to the write path and waits for its
// batch's outcome, re-raising a closure panic in the caller.
func (db *DB) enqueue(u *update) error {
	if !db.gate.enter() {
		return ErrClosed
	}
	if err := db.p.Faulted(); err != nil {
		db.gate.exit()
		return err
	}
	// The send may block on a full queue; the committer is still
	// draining it (Close cannot shut the gate until this send lands).
	// A caller the queue has no slot for is a waiter — the saturation
	// edge the consumer reads — until its slot frees; nothing is shed.
	select {
	case db.writeq <- u:
	default:
		db.stats.waiters.Add(1)
		db.writeq <- u
		db.stats.waiters.Add(^uint64(0))
	}
	db.gate.exit()
	<-u.done
	if u.panicVal != nil {
		panic(u.panicVal)
	}
	return u.err
}

// UpdateScoped is Update with a declared write scope: fn may read any
// tree but write only the named ones — an out-of-scope write returns
// ErrOutOfScope to the closure, and creating or dropping a tree
// requires its name in the scope. Closures whose scopes share no tree
// may apply concurrently within one batch; the published state is
// always equivalent to applying the batch serially in arrival order,
// and closures with intersecting scopes (or any unscoped Update in
// the batch) keep their relative order. Reads of trees a concurrent
// closure writes see the start-of-batch state. A nil or empty scope
// declares the empty set — the closure may read anything and write
// nothing (use Update for the undeclared whole-database scope). Like
// Update, refused with ErrClosed at once under a pending Close.
func (db *DB) UpdateScoped(scope []string, fn func(*Tx) error) error {
	// The copy must stay non-nil even for an empty scope: a declared
	// empty scope is a valid write-nothing declaration, not the
	// undeclared whole-database scope.
	sc := append(make([]string, 0, len(scope)), scope...)
	return db.enqueue(&update{fn: fn, scope: sc, done: make(chan struct{})})
}

// Checkpoint durably anchors every Update that returned success before
// Checkpoint returned: one barrier pair covering everything since the
// last anchor. Meaningful in anchored sync (where commits publish in
// memory); in every-commit sync it is a no-op. Close checkpoints
// implicitly — ErrClosed from a closing database is non-confirmation,
// not non-durability. Refused with ErrClosed at once under a pending
// Close, like Update.
func (db *DB) Checkpoint() error {
	return db.enqueue(&update{checkpoint: true, done: make(chan struct{})})
}

// treeUnitCounter returns the per-tree write-attribution counter for
// name, creating it on first use. Counters live for the open: a
// dropped and re-created tree keeps accumulating under its name, and
// the map holds one entry per distinct name ever written this open —
// it never shrinks, and Stats copies it whole per call. Acceptable
// for the stable-keyspace consumers this engine targets; a workload
// cycling generated tree names grows it without bound.
func (db *DB) treeUnitCounter(name string) *tree.UnitCounters {
	db.treeUnitsMu.Lock()
	defer db.treeUnitsMu.Unlock()
	if db.treeUnits == nil {
		db.treeUnits = make(map[string]*tree.UnitCounters)
	}
	c := db.treeUnits[name]
	if c == nil {
		c = new(tree.UnitCounters)
		db.treeUnits[name] = c
	}
	return c
}

// UnitKinds is one tree's write-attribution decomposition
// (Stats.TreeUnitKinds): units by the node kind produced, with Total()
// deriving the whole count from the same reading.
type UnitKinds = tree.UnitKinds

// WritePressure is the write path's admission state alone — what a
// saturated consumer polls every few milliseconds: the two
// instantaneous counts of REQ-batch-write-pressure and the queue's
// slots that bound them. Read by (*DB).WritePressure without the
// mutex and the per-tree maps Stats builds; equal to Stats'
// WriteBacklog, WriteWaiters and WriteSlots at every instant.
type WritePressure struct {
	Backlog uint64 // updates queued or in the applying batch
	Waiters uint64 // callers blocked at admission: the saturation edge
	Slots   uint64 // the queue's slots: the bound each half of Backlog obeys
}

// WritePressure reads the write path's admission state: three loads,
// no mutex, no allocation.
func (db *DB) WritePressure() WritePressure {
	return WritePressure{
		Backlog: uint64(len(db.writeq)) + db.stats.applying.Load(),
		Waiters: db.stats.waiters.Load(),
		Slots:   uint64(cap(db.writeq)),
	}
}

// Stats returns a snapshot of the engine's counters.
func (db *DB) Stats() Stats {
	// The admission numbers are the pressure read's, so the two agree
	// by construction; the frontier is the published snapshot's — the
	// atomically published state, never the pager's live field, which
	// the committer writes.
	pressure := db.WritePressure()
	pins, states, oldest := db.p.PinStats()
	db.treeUnitsMu.Lock()
	perTree := make(map[string]uint64, len(db.treeUnits))
	perKind := make(map[string]UnitKinds, len(db.treeUnits))
	for name, c := range db.treeUnits {
		// ONE snapshot per tree feeds both maps, so the total always
		// equals its decomposition's sum even while a batch is
		// advancing the counters mid-call.
		k := c.Snapshot()
		perTree[name] = k.Total()
		perKind[name] = k
	}
	regKinds := db.regUnits.Snapshot()
	db.treeUnitsMu.Unlock()
	return Stats{
		TreeUnits:           perTree,
		TreeUnitKinds:       perKind,
		RegistryUnitKinds:   regKinds,
		RegistryUnits:       regKinds.Total(),
		RPLUnits:            db.p.RPLUnits(),
		OpenPins:            pins,
		WriteBacklog:        pressure.Backlog,
		WriteWaiters:        pressure.Waiters,
		WriteSlots:          pressure.Slots,
		MaintErrors:         db.stats.maintErrors.Load(),
		ReclaimBacklogUnits: db.p.ListedUnits(),
		FrontierUnits:       db.committed.Load().Meta().HighWater,
		MaxSizeUnits:        db.p.MaxUnits(),
		WrittenBytes:        db.p.WrittenBytes(),
		PinnedStates:        states,
		OldestPinnedSeq:     oldest,
		Commits:             db.stats.commits.Load(),
		Batches:             db.stats.batches.Load(),
		ParallelBatches:     db.stats.parallelBatches.Load(),
		Updates:             db.stats.updates.Load(),
		UpdateErrors:        db.stats.updateErrors.Load(),
		ApplyNanos:          db.stats.applyNanos.Load(),
		SyncNanos:           db.stats.syncNanos.Load(),
		RetiredUnits:        db.stats.retiredUnits.Load(),
		ReusedUnits:         db.stats.reusedUnits.Load(),
		Quarantined:         db.p.Quarantined(),
		SkippedUnits:        db.skippedUnits(),

		SweptUnits:     db.stats.sweptUnits.Load(),
		ScrubbedUnits:  db.stats.scrubbedUnits.Load(),
		ScrubFaults:    db.stats.scrubFaults.Load(),
		RelocatedUnits: db.stats.relocatedUnits.Load(),
		ReleasedUnits:  db.p.ReleasedUnits(),
		MaintSteps:     db.stats.maintSteps.Load(),
		MaintSkips:     db.stats.maintSkips.Load(),
		MaintTailFree:  db.stats.maintTailFree.Load(),
		DefragPacked:   db.stats.defragPacked.Load(),
	}
}

// committer is the write path: it owns the pager exclusively, collects
// queued updates into batches, applies them — serially with
// per-closure savepoint isolation, or fanned over worker groups when
// the batch's declared scopes partition — and publishes each batch
// through one root swap. Apply and publication are separate stages
// with an explicit boundary.
//
// Write concurrency lives strictly below that publication point:
// batching amortizes the fsync, parallel apply parallelizes closure
// execution, and one serialized root swap is what keeps commit
// atomicity and total order trivially true. Public concurrent write
// transactions (the next rung on that ladder) are deliberately
// absent: neither consumer shape wants interactive concurrent
// writers, and the rung would buy their lock-ordering surface for
// nothing. The concurrency unit is at most a tree, never the
// database — cross-tree batches under one fsync amortize strictly
// better than per-collection databases could.
func (db *DB) committer() {
	defer db.wg.Done()
	for {
		var u *update
		select {
		case <-db.closing:
			db.drainClosed()
			return
		case u = <-db.writeq:
		}
		// applying counts each update the moment it leaves the
		// channel, so the queued-plus-applying sum never dips while
		// the engine holds work — cleared by the batch itself once it
		// has published or abandoned, before any caller wakes.
		db.stats.applying.Add(1)
		batch := []*update{u}
		for len(batch) < cap(db.writeq) {
			select {
			case u2 := <-db.writeq:
				db.stats.applying.Add(1)
				batch = append(batch, u2)
			default:
				goto collected
			}
		}
	collected:
		db.runBatch(batch)
	}
}

// drainClosed fails every update that raced Close into the queue.
func (db *DB) drainClosed() {
	for {
		select {
		case u := <-db.writeq:
			u.err = ErrClosed
			close(u.done)
		default:
			return
		}
	}
}

// applyOne runs one closure under a savepoint, converting a panic into
// a rollback plus re-panic at the caller. The rollback thunk carries
// the write surface's savepoint (whole pager on the serial path, one
// shard under parallel apply); tx.restore rewinds the transaction
// state, poison included.
func (db *DB) applyOne(tx *Tx, u *update, rollback func()) {
	ts := tx.snap()
	defer func() {
		if r := recover(); r != nil {
			u.panicVal = r
			u.err = fmt.Errorf("pando: update panicked")
		}
		if u.err == nil && tx.poisoned != nil {
			// The closure swallowed a mutating-operation failure; the
			// half-applied state must not commit.
			u.err = fmt.Errorf("pando: update rolled back, a mutation failed mid-flight: %w", tx.poisoned)
		}
		if u.err != nil {
			rollback()
			tx.restore(ts)
			db.stats.updateErrors.Add(1)
		}
	}()
	u.err = u.fn(tx)
}

// scopeSet materializes a declared scope list as the transaction's
// membership map.
func scopeSet(names []string) map[string]bool {
	m := make(map[string]bool, len(names))
	for _, n := range names {
		m[n] = true
	}
	return m
}

// partitionScoped groups a batch's scoped updates by scope
// intersection (union-find over tree names): closures naming a common
// tree share a group and keep arrival order; disjoint groups commute.
// Returns nil when the batch must run serially — any unscoped update,
// any checkpoint-only batch, or fewer than two groups.
func partitionScoped(batch []*update) [][]*update {
	find := map[string]int{} // tree name -> group id
	parent := []int{}
	var root func(int) int
	root = func(x int) int {
		for parent[x] != x {
			parent[x] = parent[parent[x]]
			x = parent[x]
		}
		return x
	}
	groupOf := make([]int, len(batch))
	for i, u := range batch {
		if u.checkpoint {
			groupOf[i] = -1
			continue
		}
		if u.scope == nil {
			return nil
		}
		g := -1
		for _, name := range u.scope {
			if prev, ok := find[name]; ok {
				pr := root(prev)
				if g == -1 {
					g = pr
				} else if pr != root(g) {
					parent[pr] = root(g)
				}
			}
		}
		if g == -1 {
			g = len(parent)
			parent = append(parent, g)
		}
		for _, name := range u.scope {
			find[name] = g
		}
		groupOf[i] = g
	}
	byRoot := map[int][]*update{}
	order := []int{}
	for i, u := range batch {
		if groupOf[i] < 0 {
			continue
		}
		r := root(groupOf[i])
		if _, ok := byRoot[r]; !ok {
			order = append(order, r)
		}
		byRoot[r] = append(byRoot[r], u)
	}
	if len(order) < 2 {
		return nil
	}
	groups := make([][]*update, 0, len(order))
	for _, r := range order {
		groups = append(groups, byRoot[r])
	}
	return groups
}

// applyParallel fans a partitioned batch's groups over worker
// goroutines: each group applies its closures serially against its
// own pager shard and scoped transaction, then the leader folds every
// shard into the open batch and replays the groups' registry intents.
// An error is a failed fold — the whole batch must abort.
func (db *DB) applyParallel(leader *Tx, groups [][]*update) error {
	shards := make([]*pager.Shard, len(groups))
	txs := make([]*Tx, len(groups))
	// The leader already captured the batch's start-of-batch registry
	// root and sequence; the group transactions descend from the same
	// snapshot — one source, not a second read of the pager.
	regRoot, seq := leader.regRoot, leader.seq
	var wg sync.WaitGroup
	for i, g := range groups {
		sh := db.p.NewShard()
		// The group transaction starts write-nothing; each closure gets
		// EXACTLY its own declared scope — never the group's union,
		// which would let a closure ride a group-mate's declaration
		// (and diverge from what the serial fallback refuses).
		gtx := newGroupTx(db, sh, regRoot, seq)
		shards[i], txs[i] = sh, gtx
		wg.Add(1)
		go func(g []*update, sh *pager.Shard, gtx *Tx) {
			defer wg.Done()
			for _, u := range g {
				db.stats.updates.Add(1)
				gtx.scope = scopeSet(u.scope)
				sp := sh.Save()
				db.applyOne(gtx, u, func() { sh.RollbackTo(sp) })
			}
		}(g, sh, gtx)
	}
	wg.Wait()
	var foldErr error
	for i := range groups {
		db.p.Fold(shards[i])
		if foldErr == nil {
			foldErr = txs[i].foldInto(leader)
		}
		txs[i].release()
	}
	return foldErr
}

// runBatch applies a batch and publishes it.
func (db *DB) runBatch(batch []*update) {
	db.stats.batches.Add(1)
	t0 := time.Now()
	tx := db.writeTx
	if freshHandles {
		tx = &Tx{}
	}
	if err := db.p.Faulted(); err != nil {
		// Queued before the latch, admitted at the queue, refused here:
		// a closure must not run over pages the failed barrier dropped.
		db.stats.applying.Store(0)
		for _, u := range batch {
			u.err = err
			close(u.done)
		}
		return
	}
	tx.reset(db, db.p, db.p, db.p.Root(), db.p.Meta().Seq)
	// The transaction is released BEFORE any caller is woken: a
	// closure's caller returning is the handle's end
	// (REQ-batch-handle-lifetime), so a handle it kept is poisoned by
	// the time it can use it — a release deferred past the wake-ups
	// left a window in which the stale handle was live.
	ckpt := false
	for _, u := range batch {
		if u.checkpoint {
			ckpt = true
		}
	}
	// A publication failure — the fold of a partitioned batch's
	// groups, the registry flush, the commit — takes ONE tail
	// (REQ-batch-publication-failure): the pager aborted, every
	// closure told of the failure, a riding checkpoint judged on its
	// own; two tails once diverged on the rider.
	var commitErr error
	if groups := partitionScoped(batch); groups != nil {
		db.stats.parallelBatches.Add(1)
		commitErr = db.applyParallel(tx, groups)
	} else {
		for _, u := range batch {
			if u.checkpoint {
				continue
			}
			db.stats.updates.Add(1)
			// Scope checks are scheduling-independent: a scoped update
			// that happens to run serially still refuses out-of-scope
			// writes.
			if u.scope != nil {
				tx.scope = scopeSet(u.scope)
			}
			sp := db.p.Save()
			db.applyOne(tx, u, func() { db.p.RollbackTo(sp) })
			tx.scope = nil
		}
	}
	db.stats.applyNanos.Add(uint64(time.Since(t0)))
	// A creation's initializing update publishes its batch even when
	// it wrote nothing: the first commit is what makes the file a
	// store. Only when it succeeded — a failed initializer's batch
	// has nothing to publish, and the creation is undone.
	first := false
	for _, u := range batch {
		if u.first && u.err == nil {
			first = true
		}
	}
	if commitErr != nil {
		// The fold failed: nothing of this batch may publish.
		db.p.Abort()
	} else if tx.anyDirty() || first {
		// (parallel groups folded their dirt into the leader tx)
		commitErr = tx.flushRegistry()
		retired := uint64(len(db.p.Retired()))
		t1 := time.Now()
		if commitErr == nil {
			if tx.skipFaults > 0 {
				// The batch's lenient drops: the leak signal stands in
				// the meta until a sweep settles it.
				db.p.MarkLeak()
			}
			commitErr = db.p.Commit(tx.reg.Root())
		}
		db.stats.syncNanos.Add(uint64(time.Since(t1)))
		if commitErr != nil {
			db.p.Abort()
		} else {
			db.stats.commits.Add(1)
			db.stats.retiredUnits.Add(retired)
			db.stats.reusedUnits.Store(db.p.ReusedUnits())
			// Atomic with epoch-list entry: a two-step publication
			// opens a window where a concurrent drain drops the
			// predecessor while readers can still revalidate onto it
			// (see SnapshotPublish).
			db.p.SnapshotPublish(db.committed.Store)
			// Published: the batch's lenient drops arm the sweep,
			// against this commit — a fault with no countable units
			// arms it too.
			if tx.skipFaults > 0 {
				db.recordSkip(db.p.Meta().Seq, tx.skipped)
			}
		}
	} else {
		db.p.Abort()
	}
	var ckptErr error
	if ckpt {
		// After the batch's publication, or its abandonment: the
		// checkpoint covers every commit accepted before it, this
		// batch's included when it published — a failed batch left
		// nothing for it to cover, and the rider is judged on its own
		// (REQ-batch-checkpoint-rider).
		ckptErr = db.p.Checkpoint()
	}
	tx.release()
	// The batch is published (or abandoned): cleared before any caller
	// wakes, so a returned update never reads itself in the backlog.
	db.stats.applying.Store(0)
	for _, u := range batch {
		if u.checkpoint {
			u.err = ckptErr
		} else if u.err == nil && commitErr != nil {
			u.err = commitErr
		}
		close(u.done)
	}
}

// closeGate is the read-held closure gate the engine and every public
// Snapshot close through: a closure enters on the read side for its
// whole extent (borrowed slices reference state the close tears
// down), the closer shuts the gate once after every closure that
// entered has left, and an arrival under a pending or completed shut
// is refused. Readers enter NON-BLOCKING: the RWMutex prefers a
// pending writer, so a blocking take from inside a live closure would
// wait on the shut that is waiting on that very closure — a deadlock;
// refusing at once is the answer the blocked take would have received
// after the shut anyway (REQ-reclaim-close-drain: new acquisitions
// refuse, without waiting on the close, once closing begins).
type closeGate struct {
	mu     sync.RWMutex
	closed bool
}

// enter takes the read side, refusing under a pending or completed
// shut. A true return must be paired with exit.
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

// shut waits for every closure that entered, then closes the gate and
// runs onShut (nil allowed) before any later caller can return from
// its own shut — so a losing concurrent closer returns only after the
// winner's teardown, exactly as if it had run it. Reports whether this
// call was the one that closed the gate.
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

// leakSkip is one published lenient drop's leak signal: the commit it
// published with and the units it left to the sweep.
type leakSkip struct {
	seq   uint64
	units int
}

// recordSkip arms the leak signal with a published batch's lenient
// drops.
func (db *DB) recordSkip(seq uint64, units int) {
	db.stats.skipsMu.Lock()
	db.stats.skips = append(db.stats.skips, leakSkip{seq: seq, units: units})
	db.stats.skipsMu.Unlock()
}

// leakArmed reports whether a lenient drop's signal stands.
func (db *DB) leakArmed() bool {
	db.stats.skipsMu.Lock()
	defer db.stats.skipsMu.Unlock()
	return len(db.stats.skips) > 0
}

// newestSkip reports the newest standing signal's commit seq.
func (db *DB) newestSkip() (seq uint64, ok bool) {
	db.stats.skipsMu.Lock()
	defer db.stats.skipsMu.Unlock()
	for _, s := range db.stats.skips {
		if s.seq >= seq {
			seq, ok = s.seq, true
		}
	}
	return seq, ok
}

// skippedUnits sums the standing signals' units.
func (db *DB) skippedUnits() uint64 {
	db.stats.skipsMu.Lock()
	defer db.stats.skipsMu.Unlock()
	var n uint64
	for _, s := range db.stats.skips {
		n += uint64(s.units)
	}
	return n
}

// clearSkipsThrough drops the signals a completed sweep settled: those
// whose drop committed at or before every state the sweep marked —
// no marked state reaches their tree, so its complement re-entered
// their units. A signal whose drop a marked state precedes stands.
func (db *DB) clearSkipsThrough(oldestMarked uint64) {
	db.stats.skipsMu.Lock()
	defer db.stats.skipsMu.Unlock()
	kept := db.stats.skips[:0]
	for _, s := range db.stats.skips {
		if s.seq > oldestMarked {
			kept = append(kept, s)
		}
	}
	for i := len(kept); i < len(db.stats.skips); i++ {
		db.stats.skips[i] = leakSkip{}
	}
	db.stats.skips = kept
}
