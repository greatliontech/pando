// Package pager owns everything durability: the file mapping and write
// slab, page allocation, and commit I/O with its write ordering. It will
// satisfy the page-access interfaces the tree tier defines; nothing above
// this package sees mapping, allocation, or sync mechanics.
//
// The mapping is established once at MaxSize and never remapped: a moved
// base would invalidate every borrowed slice, and long-lived pinned
// snapshots mean there is no safe remap moment. Mapping beyond EOF is
// legal; growth and shrink are pure ftruncate, and readers are gated by
// the high-water mark. One VMA per database; a page's address is base
// plus id times page size, no indirection. MaxSize is immutable and
// generous by default — virtual address space is the only cost (shared
// file-backed read mappings do not count toward overcommit); a
// virtual-address rlimit below MaxSize prevents opening — an
// environment to fix, not engineer around. If immutability ever binds,
// the escape hatch is a PROT_NONE anonymous reservation larger than
// MaxSize with MAP_FIXED file mappings placed inside it as MaxSize
// grows — adjacent same-file same-protection mappings merge, so even
// that path stays O(1) VMAs. Segmented mappings (the predecessor
// engine's approach) are retired across all 64-bit platforms: Unix uses
// a single MAP_SHARED reservation at MaxSize, and Windows uses a single
// VirtualAlloc2 placeholder reservation at MaxSize populated with 64 KiB
// MapViewOfFile3 views so the base address never moves and virtual
// contiguity holds everywhere.
//
// Allocation hands out contiguous page ranges (bulk builders and
// parallel apply both need runs, so single-page allocation is just a
// run of one), reusing retired pages first: the free pool pulls
// eligible runs from the retired-page log, gated by the reclaim floor
// — min(anchor, oldest pinned snapshot) — so no page still reachable
// from a pinned or recoverable state is ever rewritten. High-water
// allocation covers the rest.
//
// Commit ordering is the whole durability story: grow the file to cover
// the allocation frontier first (space failures surface before any byte
// is written — commit never fails mid-flight for space), write the dirty
// pages, barrier, then compose the meta slot only after the data barrier
// (the anchor never names state that might not be durable), write it to
// the alternating slot, barrier again. Recovery is meta-slot selection;
// there is no log to replay.
package pager

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"syscall"

	"github.com/zeebo/xxh3"

	"github.com/greatliontech/pando/internal/file"
	"github.com/greatliontech/pando/internal/node"
)

// Error is an immutable pager sentinel error.
type Error string

func (e Error) Error() string { return string(e) }

// ErrInvalidKey reports an invalid, missing, or mismatched encryption key at Open or Create.
const ErrInvalidKey = file.ErrInvalidKey

// ErrReadOnly reports a mutation or creation attempted in read-only mode.
const ErrReadOnly Error = "pando: read-only"

var le = binary.LittleEndian

// WindowPolicy selects the map-write window path per pager
// (Options.Windows).
type WindowPolicy int

const (
	// WindowsAuto: the window path, except over a filesystem the vfs
	// reports as allocating copy-on-write.
	WindowsAuto WindowPolicy = iota
	// WindowsOff: the slab path throughout.
	WindowsOff
	// WindowsOn: the window path whatever the report, the caller
	// guaranteeing the space (a reserved pool, quota headroom) or
	// accepting a full disk's fault.
	WindowsOn
)

// cowAllocation reports whether v's filesystem allocates copy-on-write
// — a window's write fault there meets a full disk that no fallback
// catches — or false for a vfs that cannot say.
func cowAllocation(v VFS) bool {
	c, ok := v.(cowVFS)
	return ok && c.AllocationIsCopyOnWrite()
}

// Options configures Open.
type Options struct {
	// MaxSize bounds the mapping (virtual address space is the only
	// cost). Immutable and generous by default: 1 TiB.
	MaxSize int64
	// Checksums enables page digests at creation: every committed node
	// page carries a trailing XXH3-64 over the bytes before it, written
	// at commit and verified via Frame or ReadJudged. A creation property,
	// recorded in the meta flags; reopening adopts the file's setting.
	// Superseded by XAES-256-GCM authentication when EncryptionKey is set.
	Checksums bool
	// EncryptionKey enables store-level C2SP XAES-256-GCM encryption-at-rest
	// when non-empty (must be 0 or 32 bytes; any other length fails Open and
	// Create with ErrInvalidKey).
	EncryptionKey []byte
	// Anchored selects the anchored sync mode: commits write their
	// pages and publish in memory without barriers or a meta slot
	// write; Checkpoint (and Close) makes everything since the last
	// anchor durable in one barrier pair. A crash recovers to the last
	// anchor — bounded loss, never an inconsistent state. Default is
	// every-commit sync.
	Anchored bool
	// ReadOnly opens an existing store file in read-only mode (O_RDONLY /
	// GENERIC_READ) under a shared non-blocking OS lock, performing zero
	// writes, truncations, syncs, or sidecar creations. Incompatible with
	// Create, Memory, Anchored, and CrossProcess.
	ReadOnly bool
	// Memory creates an ephemeral pathless store over anonymous virtual
	// memory (requires path == "" and fresh == true; incompatible with
	// Open, ReadOnly, and CrossProcess).
	Memory bool
	// NoFullFsync opts macOS durability barriers down from
	// fcntl(F_FULLFSYNC) to host-buffer fsync(2); ignored on other
	// operating systems.
	NoFullFsync bool
	// Hints are opt-in platform hints on the read mapping (advisory;
	// ignored where the platform or build lacks support).
	Hints MapHints
	// VFS overrides the OS seam (tests inject faults); nil selects
	// the real filesystem via OpenOSVFS.
	VFS VFS

	// Windows is the map-write window policy. WindowsAuto takes the
	// slab path where the vfs reports a filesystem whose allocation
	// is copy-on-write — there the write fault, not fallocate, meets
	// a full disk, and answers it with SIGBUS — and the window path
	// elsewhere; WindowsOff refuses every window (a thin-provisioned
	// device the engine cannot see, a measurement of the slab path
	// against the window path on one builder, the refusal path's
	// tests); WindowsOn takes the window path whatever the report,
	// the caller guaranteeing the space or accepting a full disk's
	// fault. Per pager, never persisted.
	Windows WindowPolicy
	// windowExtentMin overrides the extent size from which AllocExtent
	// takes the window path (0 keeps the measured default): the
	// size-sweep benchmark lowers it so every size can take either
	// path.
	windowExtentMin uint64
	// poisonRecycled fills every pool-hit buffer with 0xAA, so a
	// caller assuming zeros fails deterministically instead of meeting
	// them by scheduling luck — a test knob, per pager: the package's
	// tests opt in, its benchmarks measure the production shape.
	poisonRecycled bool
	// CrossProcess enables <path>.lock cross-process coordination when
	// non-nil (requires !Anchored, non-empty path, and VFS == nil).
	CrossProcess *CoordinatorOptions
	// sharedLock acquires the OS store lock in shared mode when
	// coordinated cross-process mode is active.
	sharedLock bool
}

const (
	// UnitSize is the fixed 4 KiB allocation unit — the denomination of
	// every unit id, interval, and page reference (REQ-format-file-head).
	UnitSize          = node.UnitSize
	defaultMaxSize    = 1 << 40
	maxAllowedMaxSize = 1 << 60

	// metaBytes is the file's fixed head: two meta slots in distinct
	// 4 KiB units (byte 0 and file.SlotBOffset); unit ids below
	// metaUnits are never allocated.
	metaBytes = 2 * UnitSize
	metaUnits = node.UnitID(metaBytes / UnitSize)
)

// Pager is one open database file. The zero value is not usable; Open
// constructs it. Not safe for concurrent mutation: the engine's write
// path is single-writer by design, and read snapshots arrive with the
// epoch machinery.
type Pager struct {
	f        VFS
	m        []byte // the read-only mapping, [0, MaxSize)
	maxSize  int64
	fileSize int64 // current file length (covers committed pages)
	// liveFileSize mirrors fileSize atomically for snapshot readers:
	// a pinned Snap's own bound predates any later shrink, and a
	// CORRUPT page reference inside the shrunk-away gap must fail the
	// nil-guard, never dereference the mapping past EOF (SIGBUS).
	liveFileSize atomic.Int64

	meta file.Meta // the last durable commit's meta

	checksums bool
	// forceSlab is the window policy resolved for this pager (Options,
	// the vfs's allocation report; window.go); windowExtentMin the
	// window path's size knob. Always true when encrypted so zero
	// plaintext enters MAP_SHARED.
	forceSlab       bool
	windowExtentMin uint64
	poisonRecycled  bool // Options: pool hits filled with 0xAA

	highWater          node.UnitID // first unallocated page id
	frozen             node.UnitID // savepoint frontier for fresh pages: below it shadows, not mutates
	savedAllocLen      int         // batchAllocs prefix frozen by the active savepoint (0 = none)
	syncDroppedWindows bool        // true when a failed pre-slot Sync dropped closed window pages
	dirty              map[node.UnitID][]byte
	dirtyBloom         dirtyBloom
	dirtyMin           node.UnitID
	dirtyMax           node.UnitID
	dirtyPeak          int
	exempt             map[node.UnitID]struct{} // overflow followers: no trailing page digest
	exemptPeak         int
	retired            []node.UnitID         // pages the batch unreferenced (feeds the retired-page log)
	pool               [slabClasses][][]byte // recycled power-of-two slab buffers (1..16 units; contents undefined)
	extraSlabs         [][]byte              // bounded cache of recycled non-power-of-two / >16-unit slab buffers
	extraSlabBytes     int
	shardPool          []*Shard // recycled parallel-apply shards (committer-confined)

	// batchAllocs records every allocation of the open batch in order —
	// the only allocation record valid under reuse, where allocated ids
	// are no longer one contiguous range above a watermark. Savepoint
	// rollback walks its suffix, and commit writeback/recycling reads each
	// run's slab, window, and extHead state directly here. sinceReused
	// holds reused page ids allocated since the last non-empty savepoint:
	// the frozen watermark cannot answer Writable for them (their ids sit
	// below it).
	batchAllocs []batchAlloc
	sinceReused map[node.UnitID]struct{}

	// The retired-page log: the durable chain head-first in memory, the
	// durable consumed prefix of its head segment, the batch-local
	// consumption overlay cursor, the batch-local free pool of pulled
	// runs, the memoized commit composition (Commit retry must not
	// re-allocate segments), and the quarantine count of this open.
	rpl       []rplSeg
	headSkip  int
	cursorSeg int
	cursorEnt int
	freePool  []freeRun
	// The pool's canonical invariant (poolNorm): sorted by first,
	// adjacent runs merged, tombstones dropped. Serving needs only
	// SORTEDNESS, which in-place shrinks preserve — full
	// canonicalization runs when order is lost (poolSorted), when
	// tombstones accumulate to the bound (poolDeadN), or when a
	// canonical-form consumer (savepoint capture, frontier release,
	// region drain) demands it. poolLo is the consumed head
	// (front-biased serving advances it); poolDirtyN drives the
	// amortized chase-side normalization; poolMaxRun is the
	// conservative-high longest run — the O(1) certain-miss guard
	// BOTH the judge (poolHas) and the take (poolTake) run.
	poolLo     int
	poolSorted bool
	poolDirtyN int
	poolDeadN  int
	poolMaxRun int
	// blocked holds pin-blocked entries the batch's pulls relocated
	// off the cursor; composeRPL re-lists them under the committing
	// seq with their alloc seq preserved (REQ-reclaim-consume).
	// blockedUsed is the batch's spent relocation budget.
	blocked     []rplEntry
	blockedUsed int
	// consumedMk is the marker suppression set (REQ-reclaim-targeted):
	// every durable CONSUMED marker's target plus the batch's pending
	// takes — the ONE set every listed-page walk and the targeted
	// scan consult, so a take suppresses its target immediately for
	// the consuming batch. pendingMk orders the batch's takes for
	// compose (marker emission), savepoint capture, and retraction;
	// it is append-only within a batch, so a savepoint captures a
	// length and rollback retracts the suffix's keys together with
	// the cursor/pool restore that un-pulls the pages. scanCands is
	// the batch's memoized targeted pass — every candidate one region
	// walk found from the cursor position it records (scanSeg,
	// scanEnt), consumed take by take — valid only at that position,
	// so a candidate behind the cursor is not representable, and
	// invalidated (scanValid) whenever the candidate domain can grow
	// (publish, abort, rollback, the chain's adoption and the
	// suppression rebuild at open). Bars never touch it: a candidate is
	// listed by the gate alone and every take judges the bars binding
	// that allocation live.
	consumedMk map[markerKey]struct{}
	pendingMk  []markerKey
	scanCands  []scanCand
	scanValid  bool
	scanSeg    int
	scanEnt    int
	// allocSeqs records the allocation seq of pages allocated while
	// any LAGGING pin is live (REQ-reclaim-alloc-tracking);
	// trackAllocs gates recording, re-evaluated per batch at compose
	// (evalAllocTracking) from a reclaimGate pass under snapsMu. The
	// map is in-memory only: unknown pages retire with alloc 0, the
	// conservative interval. One writer per unit, at the point its
	// fate is decided: the committer (serial register, shard Fold)
	// for a run's units, after every worker has joined; read at
	// composeRPL.
	allocSeqs map[node.UnitID]uint64

	// Reclaim-economy work counters (Metrics; monotone over the
	// open). Written from the committer or a shard worker's
	// acquisition under allocMu — the same ownership as allocSeqs
	// above, not committer-only.
	mPulls, mBlockedMoves        uint64
	mFrontierAllocs, mPoolServes uint64
	trackAllocs                  bool
	// laggingReleased latches the tracking flag's false-going
	// transition — the last lagging pin's release, the maintenance
	// loop's acceleration edge (REQ-maint-loop). Committer-only,
	// consumed by TakeLaggingReleased inside the loop's step closures.
	laggingReleased bool
	// fault latches a failed barrier (REQ-format-failed-barrier): a
	// checkpoint's barrier in anchored sync, a slot barrier in either
	// mode. Under the kernel's writeback-error contract (Linux since
	// 4.13) a failed fsync DROPS the file's dirty pages from the
	// writeback set and marks them clean: a later barrier that returns
	// proves nothing for them, and a clean page may be evicted at any
	// moment, after which the mapping serves the platter's old bytes.
	// Published-but-unanchored pages then have neither a durable copy
	// nor a reliable cached one — a rewrite from the mapping could seal
	// stale bytes under a returned barrier — so the engine refuses
	// every read and write until reopened, and recovery lands on the
	// newest durable anchor. A failed SLOT barrier faults in
	// every-commit sync too: the slot's state is durable, but the
	// cached slot page is valid and evictable, and an aborted batch's
	// successor reuses the same units — a same-boot reopen adopting the
	// cached slot over overwritten pages would be the corruption. Only
	// a failed data barrier in every-commit sync is a clean discard: no
	// slot was written, the batch's bytes live in its own buffers, and
	// nothing references its units. Written once by the committer,
	// read at every admission: an atomic, never a plain field.
	fault atomic.Pointer[faultRecord]
	// gateAnchor/gatePins memoize reclaimGate per batch (gateValid;
	// invalidated at compose): one epoch-list scan per batch instead
	// of one per considered entry per allocation.
	gateValid      bool
	hasPendingRPL  bool
	gateAnchor     uint64
	gatePins       []uint64
	pendingRPL     rplUpdate
	rplNext        []rplSeg
	rplTailBuf     [2][]rplEntry
	rplTailIdx     int
	rplTailUsesBuf bool
	rplRetire      []node.UnitID
	rplFree        []node.UnitID
	rplBatch       []rplEntry
	rplEntries     []rplEntry
	defragCounts   []int
	defragTargets  []node.UnitRange
	slotBuf        [file.EncryptedSlotSize]byte
	quarantined    atomic.Uint64 // lock-free mirror of qCount for Stats/maintTick
	quarantineMu   sync.Mutex
	qCount         uint64
	qNewestSeq     uint64
	reusedUnits    uint64

	// Maintenance state. step is the current maintenance step's
	// placement, set and cleared as a unit (stepPlacement).
	// circuitExcl is the defrag CIRCUIT's window set
	// (REQ-maint-defrag: allocation into a chosen window is barred
	// for the circuit's whole duration, across every batch between
	// its slices) — set and cleared only by the circuit driver.
	// releaseArmed asks the next slot-writing moment to lower the
	// frontier over a pool-held tail (REQ-maint-release);
	// pendingShrink is a file truncation owed after the slot naming
	// the lowered frontier is durable.
	step        stepPlacement
	circuitExcl []node.UnitRange
	// packed is the completed-pack ledger (REQ-maint-defrag's
	// non-undo clause): windows the chooser skips and defrag
	// placement never draws from, struck when normal demand starts
	// consuming them. Sorted and disjoint — the insertion bisects,
	// the trim splits in place and the membership query bisects.
	packed []node.UnitRange
	// packedStable is the ledger AS OF the last successful publish,
	// by value: Abort restores it wholesale (a failed batch's marks
	// and strikes both roll back; a length-based truncation would
	// resurrect duplicates once a strike had shrunk the live slice).
	packedStable []node.UnitRange
	releaseArmed bool
	// A release computed by an open batch stages here; a successful
	// publish promotes it to the pending (owed) fields, which only a
	// slot-writing moment consumes — an unrelated batch's Abort (a
	// checkpoint-only batch aborts by design) must not discard a
	// committed release, and a failed batch must not leave its own.
	stagedShrink      int64
	stagedReleased    uint64
	pendingShrink     int64         // 0 = none; owed once a publish promoted it
	pendingShrinkSeq  uint64        // commit seq that promoted pendingShrink
	pendingReleased   uint64        // units the owed release freed
	releaseOwedAtomic atomic.Bool   // atomic mirror of pendingShrink != 0 || stagedShrink != 0
	releasedUnits     atomic.Uint64 // read off the write path
	// writtenBytes counts physical bytes the engine wrote — page
	// writes (map-window pages included: their bytes hit the file
	// through the mapping) and meta-slot writes — the
	// write-amplification numerator. Fsync-only barriers write
	// nothing and add nothing.
	writtenBytes atomic.Uint64
	rplUnits     atomic.Uint64
	// listedUnits mirrors the durable chain's unconsumed unit count
	// for off-write-path readers (the health surface): recomputed
	// from the single source (the chain) at every publish and at
	// open — a published snapshot, never incrementally maintained,
	// so it cannot drift.
	listedUnits atomic.Uint64
	// anchorMeta is the anchor state's full meta — the recovery
	// target's roots, retained for the sweep's acquirable-state walk
	// (the anchor seq alone cannot name the state's registry root).
	anchorMeta file.Meta

	pageVerified frameVerified  // trailing frame digests checked this open, by frame width
	runVerified  extentVerified // extent run digests checked this open, by head id and span
	writeSeq     atomic.Uint64  // odd while p.m is writable via window or active Commit writeback; even when quiescent
	verifyMu     sync.RWMutex   // serializes slow-path verified-bit fills against post-writeback/window invalidation
	mapWriteOpen bool           // committer-owned parity mirror for writeSeq
	mapDirtied   bool           // committer-owned latch: open batch touched p.m via window or Commit writeback

	// snapsMu guards the epoch list's STRUCTURE (append, drain) so
	// off-write-path observers (Stats) can walk it; pin counters stay
	// lock-free atomics. Innermost lock: taken after allocMu on the
	// worker pull path, never around I/O.
	snapsMu sync.Mutex

	// snaps is the epoch list: every published snapshot, seq-ascending,
	// drained from the head as pins release. The tail is the newest
	// published state and is never drained — a pin can land on it at any
	// moment without failing revalidation, so only its successor's
	// publication makes it drainable. Mutated by the write path's
	// goroutine and, under allocMu, by parallel-apply workers draining
	// through allocSpan -> pullFree -> ReclaimFloor while the committer
	// is parked at the fan-out barrier; snapshot readers touch only the
	// Snaps' atomics.
	snaps []*Snap

	// anchor is the seq of the newest meta slot whose data and slot
	// barriers both returned — the reclaim floor's durable term. Equal
	// to meta.Seq in every-commit sync; in anchored sync it lags until
	// Checkpoint. anchored selects the mode; meta is always the newest
	// COMMITTED state (what Snapshot and the next commit build on),
	// durable or not.
	anchor        uint64
	anchored      bool
	readOnly      bool
	adoptedSynced bool
	hints         MapHints

	// lastSlot is the meta slot (0 or 1) holding the newest durable
	// state; the next slot write targets the other one.
	lastSlot int

	// allocMu guards the allocation state shards share (shard.go); the
	// serial write path never takes it.
	allocMu sync.Mutex

	leakMark int // the next commit's leak-pending disposition (MarkLeak, SettleLeak)

	cipher       *file.Cipher
	plainCache   *plainCache
	scrubPool    sync.Pool
	commitAllocs []batchAlloc           // reusable sorted encrypted writeback run scratch
	encBuf       []byte                 // reusable encrypted frame/run staging buffer
	shrinkMu     shrinkLock             // 0-byte no-op off Windows; placed before headPlain to avoid tail zero-size padding
	headPlain    [UnitSize]byte         // reusable overflow-head sealing buffer (committer-confined)
	coord        *Coordinator           // nil in default single-process mode; placed at tail for zero layout shift
	storeID      [file.StoreIDSize]byte // immutable once opened/initialized; read lock-free by cross-process readers
}

// ShrinkRLock acquires a shared read hold over the Windows placeholder
// mapping during an active read closure; no-op on non-Windows platforms.
func (p *Pager) ShrinkRLock() { p.shrinkMu.rlock() }

// ShrinkRUnlock releases ShrinkRLock; no-op on non-Windows platforms.
func (p *Pager) ShrinkRUnlock() { p.shrinkMu.runlock() }

// ErrPageDigest reports a page whose stored digest does not match its
// bytes: corruption between commit and read.
const ErrPageDigest node.DigestError = "page"

// Open maps the EXISTING store at path and recovers the most recent
// durable commit; a missing path is refused (fs.ErrNotExist), never
// created, and a file holding no valid meta slot — never a store —
// is refused with the structure verdict. Create is the creating verb.
func Open(path string, opt Options) (*Pager, error) {
	return open(path, opt, false)
}

// Create makes a fresh store for path: a path that exists is refused
// with fs.ErrExist before anything is written; the file is created
// exclusively under a temporary name beside the path and locked as
// Open locks, and NO meta slot is written — the pager's first Commit
// writes slot A and is what makes the file a store. The path names
// nothing until the caller's Install publishes the file there, after
// that commit is durable, so an open racing the creation finds the
// path absent and a crash before the install leaves nothing at it
// (REQ-core-create). A creation refused at any step removes the
// file; Remove is the caller's undo once the pager is open. Over an
// injected VFS the file must be empty.
func Create(path string, opt Options) (*Pager, error) {
	return open(path, opt, true)
}

// ValidateOptions checks that opt is a valid pager configuration for
// Open (fresh == false) or Create (fresh == true).
func ValidateOptions(path string, opt Options, fresh bool) error {
	if err := file.ValidateKeyLength(opt.EncryptionKey); err != nil {
		return err
	}
	switch opt.Windows {
	case WindowsAuto, WindowsOff, WindowsOn:
	default:
		return fmt.Errorf("pando: unknown window policy %d", opt.Windows)
	}
	if opt.Memory {
		if path != "" {
			return fmt.Errorf("pando: Options.Memory requires an empty path (got %q)", path)
		}
		if opt.ReadOnly {
			return fmt.Errorf("%w: Options.Memory cannot be combined with Options.ReadOnly", ErrReadOnly)
		}
		if opt.CrossProcess != nil {
			return fmt.Errorf("pando: Options.Memory cannot be combined with CrossProcess")
		}
		if !fresh {
			return fmt.Errorf("pando: Open cannot create an Options.Memory store; use Create or OpenOrCreate")
		}
	}
	if opt.ReadOnly {
		if fresh {
			return fmt.Errorf("%w: cannot create store with Options.ReadOnly", ErrReadOnly)
		}
		if opt.Anchored {
			return fmt.Errorf("pando: ReadOnly mode cannot be combined with Anchored")
		}
		if opt.CrossProcess != nil {
			return fmt.Errorf("pando: ReadOnly mode cannot be combined with CrossProcess")
		}
	}
	if opt.MaxSize < 0 || opt.MaxSize > maxAllowedMaxSize {
		return fmt.Errorf("pando: invalid MaxSize %d", opt.MaxSize)
	}
	if opt.CrossProcess != nil {
		if err := validateCrossProcessOptions(path, opt); err != nil {
			return err
		}
	}
	return nil
}

// open is Open (fresh false) and Create (fresh true).
func open(path string, opt Options, fresh bool) (_ *Pager, err error) {
	if err := ValidateOptions(path, opt, fresh); err != nil {
		return nil, err
	}
	if opt.ReadOnly {
		opt.sharedLock = true
	}
	if opt.windowExtentMin == 0 {
		opt.windowExtentMin = windowExtentMin
	}
	if opt.MaxSize == 0 {
		if opt.Memory {
			opt.MaxSize = DefaultMemoryMaxSize
		} else {
			opt.MaxSize = defaultMaxSize
		}
	}
	if opt.CrossProcess != nil {
		if !fresh && opt.VFS == nil {
			return openCrossProcessOS(path, opt)
		}
		opt.sharedLock = true
	}
	v := opt.VFS
	owned := false // a failed open closes only the handle it opened itself
	if v == nil {
		if opt.Memory {
			mv, merr := NewMemoryVFS(opt.MaxSize)
			if merr != nil {
				return nil, merr
			}
			v, owned = mv, true
		} else {
			osv, oerr := openOSVFSOpts(path, osOpenOptions{
				create:      fresh,
				shared:      opt.sharedLock,
				readOnly:    opt.ReadOnly,
				noFullFsync: opt.NoFullFsync,
			}, osHooks{})
			if oerr != nil {
				return nil, oerr
			}
			v, owned = osv, true
		}
	}
	// A failed open returns no object, so it must release the handle
	// it opened itself — the caller has nothing to close — and a
	// failed creation removes the file it made (nothing is left at
	// the path for a later create to refuse). Unlinked before the
	// close, while the lock still holds the name.
	var p *Pager
	opened := false
	defer func() {
		if !opened {
			if p != nil && p.m != nil {
				_ = v.Unmap(p.m)
				p.m = nil
			}
			if owned {
				if fresh {
					undoCreate(v, v.Close, &err)
				} else if cerr := v.Close(); cerr != nil {
					err = errors.Join(err, cerr)
				}
			}
			if p != nil && p.coord != nil {
				_ = p.coord.Close()
				p.coord = nil
			}
		}
	}()
	size, err := v.Size()
	if err != nil {
		return nil, err
	}
	if fresh && size != 0 {
		return nil, fmt.Errorf("pager: create over a %d-byte file", size)
	}
	p = newBasePager(v, size, opt)
	if fresh {
		if err := p.initCreated(opt.EncryptionKey); err != nil {
			return nil, err
		}
		p.adoptedSynced = true
	} else if opt.CrossProcess != nil {
		if err := p.openCrossProcess(path, *opt.CrossProcess, opt.EncryptionKey, false, nil); err != nil {
			return nil, err
		}
		opened = true
		return p, nil
	} else if err := p.recover(opt.EncryptionKey); err != nil {
		return nil, err
	} else {
		p.adoptedSynced = !p.readOnly
	}
	// The mapping must cover the frontier — the recovered one, or a
	// fresh file's meta region: a MaxSize below it could neither
	// serve reads (a page dereference would run past the mapping)
	// nor hints — REQ-core-recovery's yield-or-fail fails the open
	// cleanly, and a creation so refused leaves no file
	// (REQ-core-create, REQ-reclaim-space-edges).
	if uint64(p.highWater) > uint64(p.maxSize/UnitSize) {
		what := "recovered frontier"
		if fresh {
			what = "fresh file's meta region"
		}
		return nil, fmt.Errorf("%w: the %s of %d pages exceeds MaxSize %d", ErrMaxSize, what, p.highWater, p.maxSize)
	}
	if p.m, err = v.Map(p.maxSize); err != nil {
		return nil, err
	}
	p.applyOpenHints()
	p.presizeVerified(p.highWater)
	p.frozen = p.highWater
	// The recovered meta is durable by construction: it is the anchor
	// until a commit advances it. A created store's seq-0 state names
	// nothing and is durable vacuously — no slot holds it, and nothing
	// below the first commit's frontier is ever referenced.
	p.anchor = p.meta.Seq
	p.anchorMeta = p.meta
	// The retired-page log loads through the mapping, so only now.
	p.loadRPL()
	p.listedUnits.Store(p.sumListed())
	opened = true
	return p, nil
}

func newBasePager(v VFS, size int64, opt Options) *Pager {
	p := &Pager{
		f:               v,
		maxSize:         opt.MaxSize,
		fileSize:        size,
		checksums:       opt.Checksums && len(opt.EncryptionKey) == 0,
		anchored:        opt.Anchored,
		readOnly:        opt.ReadOnly,
		forceSlab:       opt.ReadOnly || opt.CrossProcess != nil || len(opt.EncryptionKey) > 0 || opt.Windows == WindowsOff || (opt.Windows == WindowsAuto && cowAllocation(v)),
		windowExtentMin: opt.windowExtentMin,
		poisonRecycled:  opt.poisonRecycled,
		hints:           opt.Hints,
	}
	if !opt.ReadOnly {
		p.dirty = map[node.UnitID][]byte{}
		p.exempt = map[node.UnitID]struct{}{}
		p.sinceReused = map[node.UnitID]struct{}{}
		p.allocSeqs = map[node.UnitID]uint64{}
	}
	p.liveFileSize.Store(size)
	return p
}

// initCreated adopts the empty state of a just-created file without
// writing a slot: the first Commit writes slot A (the alternation
// starts as if slot B were the last written), and only that commit
// makes the file a store — before it the file holds no valid slot,
// exactly what recover refuses, and the path names it only once the
// caller installs it. No truncation either: the
// first commit's grow sizes the file, and a 0-byte file reads as two
// zero slots.
func (p *Pager) initCreated(key []byte) error {
	m := file.Meta{
		Version:   file.FormatVersion,
		UnitSize:  UnitSize,
		Seq:       0,
		HighWater: uint64(metaUnits),
		Root:      0,
	}
	if len(key) > 0 {
		c, err := file.NewRandomCipher(key)
		if err != nil {
			return err
		}
		p.cipher = c
		p.plainCache = newPlainCache()
		m.Flags |= file.FlagEncrypted
		m.StoreID = c.Salt()
	} else {
		id, err := file.NewStoreID()
		if err != nil {
			return err
		}
		m.StoreID = id
		if p.checksums {
			m.Flags |= file.FlagChecksums
		}
	}
	p.meta = m
	p.storeID = m.StoreID
	p.lastSlot = 1
	p.highWater = node.UnitID(m.HighWater)
	return nil
}

// recover selects the newest valid meta slot and adopts its state.
// Both slot offsets are FIXED — slot A at byte 0, slot B at
// file.SlotBOffset — independent of the unit size, so recovery is two
// reads with no probe: nothing about the file must be known to find
// its slots, no data byte can ever be read as one (the meta region's
// first 8 KiB is never allocated), and the two slots are
// block-disjoint so a torn writeback of one block cannot reach the
// other.
func (p *Pager) recover(key []byte) error {
	var aBuf, bBuf [file.EncryptedSlotSize]byte
	a := aBuf[:]
	if err := p.readAt(a, 0); err != nil {
		return err
	}
	b := bBuf[:]
	if err := p.readAt(b, file.SlotBOffset); err != nil {
		return err
	}
	m, slot, c, err := file.RecoverStore(a, b, key)
	if err != nil {
		return classifyMetaErr(a, b, err)
	}
	if err := validateRecoveredMeta(m); err != nil {
		return err
	}
	p.meta = m
	p.storeID = m.StoreID
	p.lastSlot = slot
	p.highWater = node.UnitID(m.HighWater)
	p.cipher = c
	if c != nil {
		p.plainCache = newPlainCache()
		p.checksums = false
		p.forceSlab = true
	} else {
		p.checksums = m.Flags&file.FlagChecksums != 0
	}
	if p.readOnly {
		return nil
	}
	// The adopted slot is written back and barriered before any commit
	// is accepted over it (REQ-format-adopted-meta).
	return p.writeBackAdoptedSlot(a, b, slot, m)
}

// readAt reads into dst at off through the file (the mapping may not exist
// yet during recovery), zero-filling any tail past EOF so a file shorter
// than EncryptedSlotSize still surfaces its existing header or
// unencrypted 96-byte slot cleanly.
func (p *Pager) readAt(dst []byte, off int64) error {
	if off < 0 {
		clear(dst)
		return nil
	}
	if osv, ok := p.f.(*osVFS); ok {
		n, err := osv.Pread(dst, off)
		n = max(0, min(n, len(dst)))
		clear(dst[n:])
		if err != nil && !errors.Is(err, io.EOF) {
			return err
		}
		return nil
	}
	if pr, ok := p.f.(preadVFS); ok {
		var scratch [file.EncryptedSlotSize]byte
		buf := scratch[:]
		if len(dst) <= len(buf) {
			buf = buf[:len(dst)]
		} else {
			buf = make([]byte, len(dst))
		}
		n, err := pr.Pread(buf, off)
		n = max(0, min(n, len(dst)))
		copy(dst[:n], buf[:n])
		clear(dst[n:])
		if err != nil && !errors.Is(err, io.EOF) {
			return err
		}
		return nil
	}
	if p.m != nil {
		p.ShrinkRLock()
		sz := p.liveFileSize.Load()
		mapLen := int64(len(p.m))
		if off >= sz || off >= mapLen {
			p.ShrinkRUnlock()
			clear(dst)
			return nil
		}
		want := min(int64(len(dst)), sz-off, mapLen-off)
		n := copy(dst, p.m[off:off+want])
		p.ShrinkRUnlock()
		clear(dst[n:])
		return nil
	}
	sz := p.liveFileSize.Load()
	if off >= sz {
		clear(dst)
		return nil
	}
	want := min(int64(len(dst)), sz-off)
	m, err := p.f.Map(off + want)
	if err != nil {
		return err
	}
	n := copy(dst, m[off:off+want])
	clear(dst[n:])
	return p.f.Unmap(m)
}

// UnitSize reports the database's fixed 4 KiB allocation unit in bytes.
func (p *Pager) UnitSize() int { return UnitSize }

// Meta returns the last durable commit's meta.
func (p *Pager) Meta() file.Meta { return p.meta }

// Root returns the last committed root page (0 = empty database).
func (p *Pager) Root() node.UnitID { return node.UnitID(p.meta.Root) }

// Checksums reports whether page digests are enabled for this file.
func (p *Pager) Checksums() bool { return p.checksums }

// ReadOnly reports whether the pager was opened in read-only mode.
func (p *Pager) ReadOnly() bool { return p.readOnly }

// Encrypted reports whether store-level XAES-256-GCM encryption is enabled.
func (p *Pager) Encrypted() bool { return p.cipher != nil }

// VFS returns the pager's underlying storage backend.
func (p *Pager) VFS() VFS { return p.f }

func (p *Pager) committedReadableHW() node.UnitID {
	hw := min(node.UnitID(p.meta.HighWater), p.highWater)
	if p.stagedShrink > 0 {
		if shw := node.UnitID(p.stagedShrink / UnitSize); shw < hw {
			hw = shw
		}
	}
	return hw
}

// FrameTrackVerified returns the verified (and, when encrypted, decrypted)
// n-unit frame starting at first, plus freshlyVerified=true iff this call
// itself computed and passed the unencrypted committed trailing XXH3-64 digest.
func (p *Pager) FrameTrackVerified(first node.UnitID, n int) ([]byte, bool, error) {
	return p.frameForTrack(p.dirty, &p.dirtyBloom, p.dirtyMin, p.dirtyMax, p.exempt, p.committedReadableHW(), p.fileSize, first, n)
}

// RunVerified reports whether head's extent run digest was already
// checked this open.
func (p *Pager) RunVerified(head node.UnitID) bool { return p.runVerified.has(head) }

// MarkRunVerified is a no-op on Pager: ExtentBody records committed run
// verifications under the writeback seqlock fence.
func (p *Pager) MarkRunVerified(head node.UnitID) {}

func (p *Pager) rawRunFor(dirty map[node.UnitID][]byte, bloom *dirtyBloom, dirtyMin, dirtyMax, hw node.UnitID, fsize int64, first node.UnitID, n int) []byte {
	b := sliceCommitted(p.m, first, hw, n, fsize, fsize)
	if b != nil && dirtyOverlapsBounded(dirty, bloom, dirtyMin, dirtyMax, first, n) {
		return nil
	}
	return b
}

// rawRunAfterCleanHead slices n committed units starting at first once the
// caller has already established that unit first itself is absent from dirty.
func (p *Pager) rawRunAfterCleanHead(dirty map[node.UnitID][]byte, bloom *dirtyBloom, dirtyMin, dirtyMax, hw node.UnitID, fsize int64, first node.UnitID, n int) []byte {
	b := sliceCommitted(p.m, first, hw, n, fsize, fsize)
	if b != nil && n > 1 && dirtyOverlapsBounded(dirty, bloom, dirtyMin, dirtyMax, first+1, n-1) {
		return nil
	}
	return b
}

func (p *Pager) readableFor(dirty map[node.UnitID][]byte, bloom *dirtyBloom, dirtyMin, dirtyMax node.UnitID, exempt map[node.UnitID]struct{}, hw node.UnitID, fsize int64, first node.UnitID, n int) bool {
	if n <= 0 {
		return false
	}
	if len(dirty) > 0 && first >= dirtyMin && first <= dirtyMax && bloom.mayHave(first) {
		if b, ok := dirty[first]; ok {
			if _, isFollower := exempt[first]; isFollower {
				return false
			}
			if len(b)/UnitSize == n {
				return !exemptOverlaps(exempt, first, n)
			}
			if len(b) == UnitSize && n > 1 && n <= cap(b)/UnitSize {
				_, isExt := exempt[first+node.UnitID(n-1)]
				return isExt
			}
			return false
		}
	}
	return p.rawRunAfterCleanHead(dirty, bloom, dirtyMin, dirtyMax, hw, fsize, first, n) != nil
}

func (p *Pager) errExemptFrame(what string, first node.UnitID, n int) error {
	if p.checksums || p.cipher != nil {
		return fmt.Errorf("%w: frame %d", ErrPageDigest, first)
	}
	return errUnreadable(what, first, n)
}

func (p *Pager) runFor(dirty map[node.UnitID][]byte, bloom *dirtyBloom, dirtyMin, dirtyMax node.UnitID, exempt map[node.UnitID]struct{}, hw node.UnitID, fsize int64, first node.UnitID, n int) []byte {
	if len(dirty) > 0 && first >= dirtyMin && first <= dirtyMax && bloom.mayHave(first) {
		if b, ok := dirty[first]; ok {
			if exemptOverlaps(exempt, first, n) {
				return nil
			}
			return sliceDirty(b, n)
		}
	}
	raw := p.rawRunAfterCleanHead(dirty, bloom, dirtyMin, dirtyMax, hw, fsize, first, n)
	if p.cipher != nil {
		b, _ := readFrameCommitted(p, raw, first, n)
		return b
	}
	return raw
}

func (p *Pager) frameFor(dirty map[node.UnitID][]byte, bloom *dirtyBloom, dirtyMin, dirtyMax node.UnitID, exempt map[node.UnitID]struct{}, hw node.UnitID, fsize int64, first node.UnitID, n int) ([]byte, error) {
	b, _, err := p.frameForTrack(dirty, bloom, dirtyMin, dirtyMax, exempt, hw, fsize, first, n)
	return b, err
}

func (p *Pager) frameForTrack(dirty map[node.UnitID][]byte, bloom *dirtyBloom, dirtyMin, dirtyMax node.UnitID, exempt map[node.UnitID]struct{}, hw node.UnitID, fsize int64, first node.UnitID, n int) ([]byte, bool, error) {
	if len(dirty) > 0 && first >= dirtyMin && first <= dirtyMax && bloom.mayHave(first) {
		if b, ok := dirty[first]; ok {
			if exemptOverlaps(exempt, first, n) {
				return nil, false, p.errExemptFrame("read", first, n)
			}
			if d := sliceDirty(b, n); d != nil {
				return d, false, nil
			}
			return nil, false, errUnreadable("read", first, n)
		}
	}
	return readFrameCommittedTrack(p, p.rawRunAfterCleanHead(dirty, bloom, dirtyMin, dirtyMax, hw, fsize, first, n), first, n)
}

func (p *Pager) readJudgedFor(dirty map[node.UnitID][]byte, bloom *dirtyBloom, dirtyMin, dirtyMax node.UnitID, exempt map[node.UnitID]struct{}, hw node.UnitID, fsize int64, dst []byte, first node.UnitID, n int) ([]byte, error) {
	if len(dirty) > 0 && first >= dirtyMin && first <= dirtyMax && bloom.mayHave(first) {
		if b, ok := dirty[first]; ok {
			if exemptOverlaps(exempt, first, n) {
				return nil, p.errExemptFrame("read", first, n)
			}
			d := sliceDirty(b, n)
			if d == nil {
				return nil, errUnreadable("read", first, n)
			}
			if cap(dst) < len(d) {
				dst = make([]byte, len(d))
			} else {
				dst = dst[:len(d)]
			}
			copy(dst, d)
			return dst, nil
		}
	}
	return readJudgedCommitted(p, dst, p.rawRunAfterCleanHead(dirty, bloom, dirtyMin, dirtyMax, hw, fsize, first, n), first, n)
}

func (p *Pager) extentBodyFor(dirty map[node.UnitID][]byte, bloom *dirtyBloom, dirtyMin, dirtyMax node.UnitID, exempt map[node.UnitID]struct{}, hw node.UnitID, fsize int64, head node.UnitID, hb []byte, length uint64) ([]byte, error) {
	followers, err := extentFollowers(head, length)
	if err != nil {
		return nil, err
	}
	if len(dirty) > 0 && head >= dirtyMin && head <= dirtyMax && bloom.mayHave(head) {
		if b, ok := dirty[head]; ok {
			if _, bad := exempt[head]; bad || len(b) != UnitSize || 1+followers > cap(b)/UnitSize {
				return nil, fmt.Errorf("%w: extent %d run unreadable", node.ErrStructure, head)
			}
			if followers > 0 {
				if _, isExt := exempt[head+node.UnitID(followers)]; !isExt {
					return nil, fmt.Errorf("%w: extent %d run unreadable", node.ErrStructure, head)
				}
			}
			if length == 0 {
				var empty [0]byte
				return empty[:0:0], nil
			}
			d := b[: (1+followers)*UnitSize : (1+followers)*UnitSize]
			if uint64(len(d)-UnitSize) < length {
				return nil, fmt.Errorf("%w: extent %d run unreadable", node.ErrStructure, head)
			}
			end := UnitSize + int(length)
			return d[UnitSize:end:end], nil
		}
	}
	return readExtentBodyCommitted(p, p.rawRunAfterCleanHead(dirty, bloom, dirtyMin, dirtyMax, hw, fsize, head, 1+followers), hb, head, followers, length)
}

func (p *Pager) extentBodyJudgedFor(dirty map[node.UnitID][]byte, bloom *dirtyBloom, dirtyMin, dirtyMax node.UnitID, exempt map[node.UnitID]struct{}, hw node.UnitID, fsize int64, dst []byte, head node.UnitID, hb []byte, length uint64) ([]byte, error) {
	followers, err := extentFollowers(head, length)
	if err != nil {
		return nil, err
	}
	if len(dirty) > 0 && head >= dirtyMin && head <= dirtyMax && bloom.mayHave(head) {
		if b, ok := dirty[head]; ok {
			if _, bad := exempt[head]; bad || len(b) != UnitSize || 1+followers > cap(b)/UnitSize {
				return nil, fmt.Errorf("%w: extent %d run unreadable", node.ErrStructure, head)
			}
			if followers > 0 {
				if _, isExt := exempt[head+node.UnitID(followers)]; !isExt {
					return nil, fmt.Errorf("%w: extent %d run unreadable", node.ErrStructure, head)
				}
			}
			if length == 0 {
				return dst[:0], nil
			}
			d := b[: (1+followers)*UnitSize : (1+followers)*UnitSize]
			if uint64(len(d)-UnitSize) < length {
				return nil, fmt.Errorf("%w: extent %d run unreadable", node.ErrStructure, head)
			}
			if cap(dst) < int(length) {
				dst = make([]byte, length)
			} else {
				dst = dst[:length]
			}
			copy(dst, d[UnitSize:UnitSize+int(length)])
			return dst, nil
		}
	}
	return readExtentBodyJudgedCommitted(p, dst, p.rawRunAfterCleanHead(dirty, bloom, dirtyMin, dirtyMax, hw, fsize, head, 1+followers), hb, head, followers, length)
}

func (p *Pager) rawRun(first node.UnitID, n int) []byte {
	return p.rawRunFor(p.dirty, &p.dirtyBloom, p.dirtyMin, p.dirtyMax, p.committedReadableHW(), p.fileSize, first, n)
}

// Readable reports whether n consecutive units starting at first lie
// inside the open batch's or committed readable bounds.
func (p *Pager) Readable(first node.UnitID, n int) bool {
	return p.readableFor(p.dirty, &p.dirtyBloom, p.dirtyMin, p.dirtyMax, p.exempt, p.committedReadableHW(), p.fileSize, first, n)
}

// Run returns n consecutive units starting at first as one contiguous
// borrowed slice.
func (p *Pager) Run(first node.UnitID, n int) []byte {
	return p.runFor(p.dirty, &p.dirtyBloom, p.dirtyMin, p.dirtyMax, p.exempt, p.committedReadableHW(), p.fileSize, first, n)
}

// Frame returns the verified (and, when encrypted, decrypted) n-unit frame
// starting at first.
func (p *Pager) Frame(first node.UnitID, n int) ([]byte, error) {
	return p.frameFor(p.dirty, &p.dirtyBloom, p.dirtyMin, p.dirtyMax, p.exempt, p.committedReadableHW(), p.fileSize, first, n)
}

// ReadJudged copies and re-verifies (or directly decrypts and authenticates)
// frame first+n into dst, bypassing read and plaintext caches.
func (p *Pager) ReadJudged(dst []byte, first node.UnitID, n int) ([]byte, error) {
	return p.readJudgedFor(p.dirty, &p.dirtyBloom, p.dirtyMin, p.dirtyMax, p.exempt, p.committedReadableHW(), p.fileSize, dst, first, n)
}

// ExtentBody returns the verified (and, when encrypted, decrypted) follower
// payload of overflow run head for length bytes.
func (p *Pager) ExtentBody(head node.UnitID, hb []byte, length uint64) ([]byte, error) {
	return p.extentBodyFor(p.dirty, &p.dirtyBloom, p.dirtyMin, p.dirtyMax, p.exempt, p.committedReadableHW(), p.fileSize, head, hb, length)
}

// ExtentBodyJudged copies and re-verifies (or directly decrypts and
// authenticates) the follower payload of overflow run head into dst,
// bypassing read and plaintext caches.
func (p *Pager) ExtentBodyJudged(dst []byte, head node.UnitID, hb []byte, length uint64) ([]byte, error) {
	return p.extentBodyJudgedFor(p.dirty, &p.dirtyBloom, p.dirtyMin, p.dirtyMax, p.exempt, p.committedReadableHW(), p.fileSize, dst, head, hb, length)
}

// digestOf checks a digest-bearing frame's trailing digest over the
// bytes given — the one hash check every verifier and judge shares.
func digestOf(first node.UnitID, b []byte) error {
	if xxh3.Hash(b[:len(b)-8]) != le.Uint64(b[len(b)-8:]) {
		return fmt.Errorf("%w: frame %d", ErrPageDigest, first)
	}
	return nil
}

// WrittenBytes reports physical bytes written this open — page and
// meta-slot writes, map-window pages included. The write-amplification
// numerator against a workload's logical bytes.
func (p *Pager) WrittenBytes() uint64 { return p.writtenBytes.Load() }

// Anchored reports whether the pager was opened in anchored sync mode.
func (p *Pager) Anchored() bool { return p.anchored }

// HighWater is the allocation frontier (first unallocated page id).
func (p *Pager) HighWater() node.UnitID { return p.highWater }

// MaxUnits is the mapping bound in units: MaxSize over UnitSize,
// rounded down — the bound the allocation frontier obeys
// (REQ-reclaim-backlog).
func (p *Pager) MaxUnits() uint64 { return uint64(p.maxSize / UnitSize) }

// MetaUnitCount is the reserved meta region's extent in unit ids.
func (p *Pager) MetaUnitCount() node.UnitID { return metaUnits }

// ErrFaulted is the engine's answer to every read and write after a
// barrier failed (REQ-format-failed-barrier): the state it holds
// beyond the newest durable anchor cannot be trusted, so nothing is
// served until a reopen recovers that anchor.
const ErrFaulted Error = "pando: barrier failed; reopen to recover the newest durable anchor"

// The space edges (REQ-reclaim-space-edges): ErrNoSpace wraps the
// disk's refusal to allocate — surfaced where the filesystem
// allocates, a slab write or the data barrier at the batch's commit
// (the window path falls back to slab buffers when its allocation is
// refused), the slots and their barrier at creation and recovery;
// ErrMaxSize is the mapping bound's refusal, the batch's at commit
// and the open's as a configuration refusal. Neither is a corruption
// verdict, and neither latches, except a refusal met by the slot
// write or its barrier, which the fault latch wraps.
const (
	ErrNoSpace Error = "pando: no space"
	ErrMaxSize Error = "pando: allocation frontier beyond MaxSize"
)

// classSpace names the disk's refusal to allocate under ErrNoSpace;
// any other write failure passes as it is, and one already named
// passes unchanged.
func classSpace(err error) error {
	if err == nil || errors.Is(err, ErrNoSpace) {
		return err
	}
	if errors.Is(err, syscall.ENOSPC) || isPlatformNoSpace(err) {
		return fmt.Errorf("%w: %w", ErrNoSpace, err)
	}
	return err
}

// pwrite and sync are the pager's write and barrier over its own
// file, and pwriteTo and syncOf the classing seam beneath them,
// naming the disk's refusal under ErrNoSpace at one place
// (REQ-reclaim-space-edges). The vfs itself stays unwrapped, so the
// optional capabilities a vfs offers — windows, hints — are seen as
// they are.
func (p *Pager) pwrite(b []byte, off int64) error { return pwriteTo(p.f, b, off) }
func (p *Pager) sync() error                      { return syncOf(p.f) }

// pwriteTo and syncOf are the seam itself, over any file the pager
// writes — its own, or an image it writes beside it (WriteImage).
func pwriteTo(v VFS, b []byte, off int64) error { return classSpace(v.Pwrite(b, off)) }
func syncOf(v VFS) error                        { return classSpace(v.Sync()) }

// ErrLocked refuses an open while another open of the same store file
// is live, in this process or any other (REQ-core-single-open).
const ErrLocked Error = "pando: store file is open elsewhere"

// faultRecord is the latched failure; a pointer so the latch is one
// atomic store the admission paths read without a lock.
type faultRecord struct{ err error }

// setFault latches the failed barrier's error under ErrFaulted (the
// first failure wins) and returns the latched error.
func (p *Pager) setFault(err error) error {
	rec := &faultRecord{err: fmt.Errorf("%w: %w", ErrFaulted, err)}
	if !p.fault.CompareAndSwap(nil, rec) {
		rec = p.fault.Load()
	}
	return rec.err
}

// Faulted reports the latched barrier failure, nil while the engine is
// healthy. Every admission consults it: after the failure a page read
// through the mapping may be the platter's old bytes.
func (p *Pager) Faulted() error {
	if rec := p.fault.Load(); rec != nil {
		return rec.err
	}
	return nil
}

// Install publishes a created store at its path (VFS.Install): the
// first commit must be durable, since the path names a store from
// the install on. fs.ErrExist when a concurrent creation won; a disk
// refusal classed as the write and barrier paths class theirs.
func (p *Pager) Install() error { return classSpace(p.f.Install()) }

// Remove unlinks the store file under its current name while the
// pager still holds it open and locked — a creation's undo, before
// Close: nothing the pager published is kept.
func (p *Pager) Remove() error { return p.f.Remove() }

// Close unmaps and closes the file. Open batches are discarded; in
// anchored sync, committed-but-unanchored state is checkpointed first —
// a graceful close loses nothing. A failed close-time checkpoint is
// reported but never leaks the mapping or the file: recovery falls to
// the previous anchor, exactly the crash contract.
func (p *Pager) Close() error {
	var firstErr error
	if p.coord != nil {
		if err := p.coord.Drain(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if err := p.Faulted(); err != nil {
		firstErr = err
	} else if p.anchored && p.m != nil && p.anchor != p.meta.Seq {
		firstErr = p.Checkpoint()
	}
	if p.m != nil {
		p.applyCloseHints()
		if err := p.f.Unmap(p.m); err != nil && firstErr == nil {
			firstErr = err
		}
		p.m = nil
	}
	if err := p.f.Close(); err != nil && firstErr == nil {
		firstErr = err
	}
	if p.coord != nil {
		if err := p.coord.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}
