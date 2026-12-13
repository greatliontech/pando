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
	"cmp"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math/bits"
	"slices"
	"sort"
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

	highWater      node.UnitID // first unallocated page id
	frozen         node.UnitID // savepoint frontier for fresh pages: below it shadows, not mutates
	dirty          map[node.UnitID][]byte
	dirtyPeak      int
	slab           [][]byte                 // dirty buffers of the open batch
	exempt         map[node.UnitID]struct{} // overflow followers: no trailing page digest
	exemptPeak     int
	extHeads       []node.UnitID         // overflow heads of the open batch
	retired        []node.UnitID         // pages the batch unreferenced (feeds the retired-page log)
	pool           [slabClasses][][]byte // recycled power-of-two slab buffers (1..16 units; contents undefined)
	extraSlabs     [][]byte              // bounded cache of recycled non-power-of-two / >16-unit slab buffers
	extraSlabBytes int
	shardPool      []*Shard      // recycled parallel-apply shards (committer-confined)
	dirtyIDs       []node.UnitID // reusable sorted writeback unit-id scratch

	// batchAllocs records every allocation of the open batch in order —
	// the only allocation record valid under reuse, where allocated ids
	// are no longer one contiguous range above a watermark. Savepoint
	// rollback walks its suffix. sinceReused holds the reused page ids
	// allocated since the last savepoint: the frozen watermark cannot
	// answer Writable for them (their ids sit below it).
	batchAllocs []batchAlloc
	sinceReused map[node.UnitID]struct{}

	// winPages (window.go) indexes the batch's window pages — in dirty
	// like any batch page, but backed by the mapping, so the pwrite loop
	// skips them and no buffer recycling ever touches them. Which
	// windows are still open rides batchAllocs.
	winPages map[node.UnitID]struct{}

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
		p.winPages = map[node.UnitID]struct{}{}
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

// FrameTrackVerified returns the verified (and, when encrypted, decrypted)
// n-unit frame starting at first, plus freshlyVerified=true iff this call
// itself computed and passed the unencrypted committed trailing XXH3-64 digest.
func (p *Pager) FrameTrackVerified(first node.UnitID, n int) ([]byte, bool, error) {
	return p.frameForTrack(p.dirty, p.exempt, node.UnitID(p.meta.HighWater), p.fileSize, first, n)
}

// RunVerified reports whether head's extent run digest was already
// checked this open.
func (p *Pager) RunVerified(head node.UnitID) bool { return p.runVerified.has(head) }

// MarkRunVerified is a no-op on Pager: ExtentBody records committed run
// verifications under the writeback seqlock fence.
func (p *Pager) MarkRunVerified(head node.UnitID) {}

// batchAlloc is one allocation of the open batch: a run of n pages at
// first — fresh (high-water) or reused (pulled from the retired-page
// log through the free pool), slab-backed or under a write window.
type batchAlloc struct {
	first   node.UnitID
	n       int
	frame   int  // units per digest frame: node runs carry one trailing digest per frame; 1 = per-unit (extents, raw runs)
	window  bool // buffer is mapping memory under a write window
	open    bool // window still writable (closeWindows clears)
	extHead bool // true when first is a 0x06 overflow head followed by n-1 follower units
}

func (p *Pager) presizeVerified(units node.UnitID) {
	if p.checksums {
		p.pageVerified.presize(units)
		p.runVerified.presize(units)
	}
}

// place picks n consecutive unit ids: reuse first (pulling eligible
// runs from the log on demand), high water otherwise. The one
// placement policy serves the serial path, the window path, and the
// shard path.
func (p *Pager) place(n int) (node.UnitID, bool) {
	if id, ok := p.reclaimServe(n); ok {
		p.mPoolServes++
		return id, true
	}
	p.mFrontierAllocs++
	id := p.highWater
	p.highWater += node.UnitID(n)
	p.presizeVerified(p.highWater)
	return id, false
}

// allocUnits reserves an n-unit run and is the ONE point the serial and
// shard paths mint (and count) a reuse verdict: reusedUnits advances
// here, once per served run at its verdict — never at the consuming
// sites — so a future path crossing the serial/shard seam cannot
// double- or under-count. The window path mints its own verdict
// (AllocWindowFrames bypasses this on purpose: mapping buffers) and
// counts there.
func (p *Pager) allocUnits(n int) (node.UnitID, bool) {
	id, reused := p.place(n)
	if reused {
		p.reusedUnits += uint64(n)
	}
	return id, reused
}

// recordAlloc records n units' allocation at the batch's publish seq
// for the interval rule (REQ-reclaim-alloc-tracking); reuse is
// rebirth, so a reused unit's interval starts here too. One writer
// per unit, at the single point its fate is decided: a run's units
// where the run registers (serial register, shard Fold). Units a
// rollback discards before publication carry no record — a rollback
// or abort deletes any the batch wrote — and list with AllocSeq 0,
// the spec's conservative unknown for allocations no state ever
// referenced.
func (p *Pager) recordAlloc(first node.UnitID, n int) {
	if !p.trackAllocs {
		return
	}
	seq := p.meta.Seq + 1
	for i := 0; i < n; i++ {
		p.allocSeqs[first+node.UnitID(i)] = seq
	}
}

// reclaimServe drives reuse for an n-page demand: the unbounded FIFO
// chase fills the pool, the pool serves, and a contiguity miss whose
// chase stopped at the blocked-entry budget — the one stop that
// leaves reachable listed entries unexamined — turns to a targeted
// take (REQ-reclaim-targeted): one listed entry big enough, consumed
// whole, its demanded prefix served through the same poolTake as any
// run. False means the demand goes to the frontier.
func (p *Pager) reclaimServe(n int) (node.UnitID, bool) {
	budgetStop := p.pullFree(n)
	if id, ok := p.poolTake(n); ok {
		return id, true
	}
	if budgetStop && p.targetedTake(n) {
		return p.poolTake(n)
	}
	return 0, false
}

// AllocRun allocates n physically consecutive units and returns the
// first id with one contiguous writable buffer for the whole run. The
// buffer is slab memory until commit; the mapping serves it
// afterwards. Reuse comes first: the free pool (pulling eligible
// retired runs from the log on demand) satisfies the run when it can,
// high-water allocation otherwise. Digests are per unit (frame 1);
// node frames allocate through AllocFrames.
func (p *Pager) AllocRun(n int) (node.UnitID, []byte) {
	id, reused := p.allocUnits(n)
	return id, p.register(id, n, 1, reused, nil)
}

// AllocFrames allocates frames consecutive node frames of frameUnits
// units each — one contiguous run of frames*frameUnits units — and
// returns the first id with one writable buffer for the whole run.
// Each frame carries its own trailing digest over the frame's bytes
// (stamped at commit); AllocRun's runs digest per unit instead.
func (p *Pager) AllocFrames(frames, frameUnits int) (node.UnitID, []byte) {
	id, reused := p.allocUnits(frames * frameUnits)
	return id, p.register(id, frames*frameUnits, frameUnits, reused, nil)
}

// ReusedUnits counts units the batch allocators served from the
// retired-page log across this open — an over-approximation of durable
// reuse (rolled-back batches count too); the log's own segment-run
// peeling is not counted (segment storage never mints a reuse
// verdict). Counting sites are exactly the verdict-minting ones:
// allocUnits and the window path.
func (p *Pager) ReusedUnits() uint64 { return p.reusedUnits }

// allocFresh allocates n consecutive pages at the high-water mark,
// never touching the free pool. The retired-page log's own segments
// allocate here: no fixed point between the log and its storage.
func (p *Pager) allocFresh(n int) (node.UnitID, []byte) {
	id := p.highWater
	p.highWater += node.UnitID(n)
	p.presizeVerified(p.highWater)
	return id, p.register(id, n, 1, false, nil)
}

const slabClasses = 5 // unit runs 1, 2, 4, 8, 16 (4..64 KiB)

func slabClass(units int) int {
	if units < 1 || units > (1<<(slabClasses-1)) || units&(units-1) != 0 {
		return -1
	}
	return bits.TrailingZeros(uint(units))
}

func slabPoolCap(cls int) int {
	// Bound each size class at 8 MiB of retained buffers.
	return 2048 >> cls
}

const (
	maxExtraSlabSlots = 16
	maxExtraSlabItem  = 4 << 20  // 4 MiB max single non-power-of-two slab
	maxExtraSlabTotal = 16 << 20 // 16 MiB max retained non-power-of-two slabs per Pager
)

// takeSlabLocked pops a pooled buffer of n units when available.
// Caller holds allocMu when shards are live.
func (p *Pager) takeSlabLocked(n int) []byte {
	cls := slabClass(n)
	if cls >= 0 {
		if len(p.pool[cls]) == 0 {
			return nil
		}
		last := len(p.pool[cls]) - 1
		b := p.pool[cls][last]
		p.pool[cls][last] = nil
		p.pool[cls] = p.pool[cls][:last]
		return b
	}
	wantBytes := n * UnitSize
	if wantBytes <= 0 || wantBytes > maxExtraSlabItem {
		return nil
	}
	for i := len(p.extraSlabs) - 1; i >= 0; i-- {
		if len(p.extraSlabs[i]) == wantBytes {
			b := p.extraSlabs[i]
			last := len(p.extraSlabs) - 1
			p.extraSlabs[i] = p.extraSlabs[last]
			p.extraSlabs[last] = nil
			p.extraSlabs = p.extraSlabs[:last]
			p.extraSlabBytes -= wantBytes
			return b
		}
	}
	return nil
}

// finishSlab prepares a buffer returned by takeSlabLocked (or allocates
// a fresh one when nil), applying poisonRecycled outside any lock.
func (p *Pager) finishSlab(n int, b []byte) []byte {
	if b == nil {
		return make([]byte, n*UnitSize)
	}
	if p.poisonRecycled {
		// Tests observe the contents-undefined contract instead of
		// meeting zeros by scheduling luck.
		for i := range b {
			b[i] = 0xAA
		}
	}
	return b
}

func (p *Pager) putSlab(b []byte) {
	if len(b) == 0 || len(b) != cap(b) || len(b)%UnitSize != 0 {
		return
	}
	cls := slabClass(len(b) / UnitSize)
	if cls >= 0 {
		if len(p.pool[cls]) < slabPoolCap(cls) {
			p.pool[cls] = append(p.pool[cls], b)
		}
		return
	}
	if len(b) <= maxExtraSlabItem && len(p.extraSlabs) < maxExtraSlabSlots && p.extraSlabBytes+len(b) <= maxExtraSlabTotal {
		p.extraSlabs = append(p.extraSlabs, b)
		p.extraSlabBytes += len(b)
	}
}

// register enters an allocated run into the batch state and hands back
// its buffer. A nil buf means slab memory (recycled or fresh); a
// non-nil buf is a mapping slice under an open write window — never
// appended to the slab, never recycled into the buffer pool, skipped by
// commit's pwrite loop (its bytes are already in the page cache), and
// its window recorded open. Reused window pages carry prior on-disk
// content; the page-initializer contract (every initializer overwrites
// the full page) covers them exactly as it covers recycled slab
// buffers.
func (p *Pager) register(id node.UnitID, n, frame int, reused bool, windowBuf []byte) []byte {
	if windowBuf != nil {
		return p.registerRun(id, n, frame, reused, windowBuf, true)
	}
	buf := p.finishSlab(n, p.takeSlabLocked(n))
	return p.registerRun(id, n, frame, reused, buf, false)
}

func (p *Pager) registerRun(id node.UnitID, n, frame int, reused bool, buf []byte, window bool) []byte {
	capEnd := n * UnitSize
	if p.checksums && n > 0 {
		p.verifyMu.Lock()
		for i := 0; i < n; i++ {
			pid := id + node.UnitID(i)
			p.pageVerified.clearUnit(pid)
			p.runVerified.clearUnit(pid)
		}
		p.verifyMu.Unlock()
	}
	for i := 0; i < n; i++ {
		pid := id + node.UnitID(i)
		end := i * UnitSize
		if i%frame == 0 {
			end = (i + frame) * UnitSize
		}
		p.dirty[pid] = buf[i*UnitSize : end : capEnd]
		if window {
			p.winPages[pid] = struct{}{}
		}
		if reused {
			p.sinceReused[pid] = struct{}{}
		}
	}
	if !window {
		p.slab = append(p.slab, buf)
	}
	p.recordAlloc(id, n)
	p.batchAllocs = append(p.batchAllocs, batchAlloc{first: id, n: n, frame: frame, window: window, open: window})
	return buf
}

// AllocExtent allocates an overflow run for contentLen extent bytes: a
// head page plus enough followers, the followers exempted from trailing
// page digests — they are raw content end to end, which is what keeps a
// value of any size one contiguous byte range. Runs at or above
// windowExtentMin write through a map window when the platform offers
// one — the caller's copy into the returned buffer is then the only
// copy — and fall back to slab buffers identically otherwise.
func (p *Pager) AllocExtent(contentLen uint64) (node.UnitID, []byte, []byte) {
	pages := node.ExtentRunUnits(contentLen)
	id, buf, windowed := node.UnitID(0), []byte(nil), false
	if contentLen >= p.windowExtentMin {
		id, buf, windowed = p.AllocWindowRun(pages)
	}
	if !windowed {
		id, buf = p.AllocRun(pages)
	}
	p.batchAllocs[len(p.batchAllocs)-1].extHead = true
	for i := 1; i < pages; i++ {
		p.exempt[id+node.UnitID(i)] = struct{}{}
	}
	p.extHeads = append(p.extHeads, id)
	return id, buf[:UnitSize], buf[UnitSize:]
}

func (p *Pager) rawRunFor(dirty map[node.UnitID][]byte, hw node.UnitID, fsize int64, first node.UnitID, n int) []byte {
	b := sliceCommitted(p.m, first, hw, n, fsize, fsize)
	if b != nil && dirtyOverlaps(dirty, first, n) {
		return nil
	}
	return b
}

func (p *Pager) readableFor(dirty map[node.UnitID][]byte, exempt map[node.UnitID]struct{}, hw node.UnitID, fsize int64, first node.UnitID, n int) bool {
	if n <= 0 {
		return false
	}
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
	return p.rawRunFor(dirty, hw, fsize, first, n) != nil
}

func (p *Pager) errExemptFrame(what string, first node.UnitID, n int) error {
	if p.checksums || p.cipher != nil {
		return fmt.Errorf("%w: frame %d", ErrPageDigest, first)
	}
	return errUnreadable(what, first, n)
}

func (p *Pager) runFor(dirty map[node.UnitID][]byte, exempt map[node.UnitID]struct{}, hw node.UnitID, fsize int64, first node.UnitID, n int) []byte {
	if b, ok := dirty[first]; ok {
		if exemptOverlaps(exempt, first, n) {
			return nil
		}
		return sliceDirty(b, n)
	}
	if p.cipher != nil {
		b, _ := readFrameCommitted(p, p.rawRunFor(dirty, hw, fsize, first, n), first, n)
		return b
	}
	return p.rawRunFor(dirty, hw, fsize, first, n)
}

func (p *Pager) frameFor(dirty map[node.UnitID][]byte, exempt map[node.UnitID]struct{}, hw node.UnitID, fsize int64, first node.UnitID, n int) ([]byte, error) {
	b, _, err := p.frameForTrack(dirty, exempt, hw, fsize, first, n)
	return b, err
}

func (p *Pager) frameForTrack(dirty map[node.UnitID][]byte, exempt map[node.UnitID]struct{}, hw node.UnitID, fsize int64, first node.UnitID, n int) ([]byte, bool, error) {
	if b, ok := dirty[first]; ok {
		if exemptOverlaps(exempt, first, n) {
			return nil, false, p.errExemptFrame("read", first, n)
		}
		if d := sliceDirty(b, n); d != nil {
			return d, false, nil
		}
		return nil, false, errUnreadable("read", first, n)
	}
	return readFrameCommittedTrack(p, p.rawRunFor(dirty, hw, fsize, first, n), first, n)
}

func (p *Pager) readJudgedFor(dirty map[node.UnitID][]byte, exempt map[node.UnitID]struct{}, hw node.UnitID, fsize int64, dst []byte, first node.UnitID, n int) ([]byte, error) {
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
	return readJudgedCommitted(p, dst, p.rawRunFor(dirty, hw, fsize, first, n), first, n)
}

func (p *Pager) extentBodyFor(dirty map[node.UnitID][]byte, exempt map[node.UnitID]struct{}, hw node.UnitID, fsize int64, head node.UnitID, hb []byte, length uint64) ([]byte, error) {
	followers, err := extentFollowers(head, length)
	if err != nil {
		return nil, err
	}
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
	return readExtentBodyCommitted(p, p.rawRunFor(dirty, hw, fsize, head, 1+followers), hb, head, followers, length)
}

func (p *Pager) extentBodyJudgedFor(dirty map[node.UnitID][]byte, exempt map[node.UnitID]struct{}, hw node.UnitID, fsize int64, dst []byte, head node.UnitID, hb []byte, length uint64) ([]byte, error) {
	followers, err := extentFollowers(head, length)
	if err != nil {
		return nil, err
	}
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
	return readExtentBodyJudgedCommitted(p, dst, p.rawRunFor(dirty, hw, fsize, head, 1+followers), hb, head, followers, length)
}

func (p *Pager) rawRun(first node.UnitID, n int) []byte {
	return p.rawRunFor(p.dirty, node.UnitID(p.meta.HighWater), p.fileSize, first, n)
}

// Readable reports whether n consecutive units starting at first lie
// inside the open batch's or committed readable bounds.
func (p *Pager) Readable(first node.UnitID, n int) bool {
	return p.readableFor(p.dirty, p.exempt, node.UnitID(p.meta.HighWater), p.fileSize, first, n)
}

// Run returns n consecutive units starting at first as one contiguous
// borrowed slice.
func (p *Pager) Run(first node.UnitID, n int) []byte {
	return p.runFor(p.dirty, p.exempt, node.UnitID(p.meta.HighWater), p.fileSize, first, n)
}

// Frame returns the verified (and, when encrypted, decrypted) n-unit frame
// starting at first.
func (p *Pager) Frame(first node.UnitID, n int) ([]byte, error) {
	return p.frameFor(p.dirty, p.exempt, node.UnitID(p.meta.HighWater), p.fileSize, first, n)
}

// ReadJudged copies and re-verifies (or directly decrypts and authenticates)
// frame first+n into dst, bypassing read and plaintext caches.
func (p *Pager) ReadJudged(dst []byte, first node.UnitID, n int) ([]byte, error) {
	return p.readJudgedFor(p.dirty, p.exempt, node.UnitID(p.meta.HighWater), p.fileSize, dst, first, n)
}

// ExtentBody returns the verified (and, when encrypted, decrypted) follower
// payload of overflow run head for length bytes.
func (p *Pager) ExtentBody(head node.UnitID, hb []byte, length uint64) ([]byte, error) {
	return p.extentBodyFor(p.dirty, p.exempt, node.UnitID(p.meta.HighWater), p.fileSize, head, hb, length)
}

// ExtentBodyJudged copies and re-verifies (or directly decrypts and
// authenticates) the follower payload of overflow run head into dst,
// bypassing read and plaintext caches.
func (p *Pager) ExtentBodyJudged(dst []byte, head node.UnitID, hb []byte, length uint64) ([]byte, error) {
	return p.extentBodyJudgedFor(p.dirty, p.exempt, node.UnitID(p.meta.HighWater), p.fileSize, dst, head, hb, length)
}

// digestOf checks a digest-bearing frame's trailing digest over the
// bytes given — the one hash check every verifier and judge shares.
func digestOf(first node.UnitID, b []byte) error {
	if xxh3.Hash(b[:len(b)-8]) != le.Uint64(b[len(b)-8:]) {
		return fmt.Errorf("%w: frame %d", ErrPageDigest, first)
	}
	return nil
}

// Writable returns page id's buffer when the page may be mutated in
// place: allocated in the open batch after the last savepoint.
// Committed pages and savepoint-frozen pages return nil — they are
// shadowed instead, which is what makes savepoint rollback purely
// structural (drop the allocations after the savepoint; nothing before
// it changed). Fresh pages answer through the frozen watermark; reused
// pages sit below it, so their eligibility rides sinceReused. Two
// encodings of one rule, kept on purpose: the shard answers the same
// question with one rule — each unit's allocation position against
// the savepoint's (its ids interleave with other shards' and never
// form a range) — and the serial path measured that rule as a cost
// with no reachable difference: carrying the position in every dirty
// record (a 32-byte value for a 24-byte one) priced the first-fit
// allocation cycle at +4% to +5% with the tree's write family flat,
// a second index map on top of it at +4.6% to +12.9% across the
// pager's paths with seven to sixteen more allocations per op. The
// watermark is the floor for fresh units — nothing per unit — and
// this map the cost of reuse alone.
func (p *Pager) Writable(id node.UnitID, n int) []byte {
	if n <= 0 {
		return nil
	}
	b, ok := p.dirty[id]
	if !ok || len(b)/UnitSize != n || exemptOverlaps(p.exempt, id, n) {
		return nil
	}
	// Frame eligibility rides the head unit: a frame is allocated
	// atomically, so its units share one position relative to every
	// savepoint.
	if id >= p.frozen {
		return b[:len(b):len(b)]
	}
	if _, ok := p.sinceReused[id]; ok {
		return b[:len(b):len(b)]
	}
	return nil
}

// MaxAllocEpoch reports the highest batch allocation epoch among the
// units in [first, first+n): 0 for committed units, 1 for batch-dirty
// units frozen by a savepoint, and 2 for units allocated after the
// last savepoint.
func (p *Pager) MaxAllocEpoch(first node.UnitID, n int) uint8 {
	if n <= 0 || len(p.dirty) == 0 {
		return 0
	}
	rem, last := clampUnitSpan(first, n)
	var maxEp uint8
	if rem <= uint64(len(p.dirty)) {
		for i := uint64(0); i < rem; i++ {
			id := first + node.UnitID(i)
			if _, ok := p.dirty[id]; !ok {
				continue
			}
			if id >= p.frozen {
				return 2
			}
			if _, ok := p.sinceReused[id]; ok {
				return 2
			}
			maxEp = 1
		}
		return maxEp
	}
	for id := range p.dirty {
		if id < first || id > last {
			continue
		}
		if id >= p.frozen {
			return 2
		}
		if _, ok := p.sinceReused[id]; ok {
			return 2
		}
		maxEp = 1
	}
	return maxEp
}

// Retire hands over pages the new state no longer references; the
// commit lists them in the retired-page log under its seq.
func (p *Pager) Retire(ids ...node.UnitID) {
	p.retired = append(p.retired, ids...)
}

// RetireRun retires n consecutive units starting at first without variadic
// slice allocation across interface boundaries.
func (p *Pager) RetireRun(first node.UnitID, n int) {
	for i := 0; i < n; i++ {
		p.retired = append(p.retired, first+node.UnitID(i))
	}
}

// Retired exposes the open batch's retire accumulator (testing and,
// later, the reclamation feed).
func (p *Pager) Retired() []node.UnitID { return p.retired }

// Savepoint marks a rollback point inside the open batch. Savepoints
// are LIFO: RollbackTo restores the most recent unrolled savepoint.
type Savepoint struct {
	hw         node.UnitID
	slabLen    int
	retLen     int
	extLen     int
	allocLen   int
	curSeg     int
	curEnt     int
	pool       []freeRun
	poolLo     int
	poolSorted bool
	poolDirtyN int
	poolDeadN  int
	poolMaxRun int
	frozen     node.UnitID
	blockedLen int
	blockedUse int
	mkLen      int
	packed     []node.UnitRange
}

// Save opens a savepoint: pages allocated before it freeze (mutating
// them now shadows), so rolling back is dropping every allocation after
// it. The free pool and the log-consumption cursor are captured by
// value: a rollback un-pulls what the rolled-back work pulled.
func (p *Pager) Save() Savepoint {
	var sp Savepoint
	p.SaveInto(&sp)
	return sp
}

// SaveInto opens a savepoint into *sp, reusing sp's slice backing arrays.
// Callers nesting multiple live savepoints must use distinct Savepoint values.
func (p *Pager) SaveInto(sp *Savepoint) {
	sp.hw = p.highWater
	sp.slabLen = len(p.slab)
	sp.retLen = len(p.retired)
	sp.extLen = len(p.extHeads)
	sp.allocLen = len(p.batchAllocs)
	sp.curSeg = p.cursorSeg
	sp.curEnt = p.cursorEnt
	// The pool is captured RAW — slice plus invariant metadata,
	// restored verbatim. Normalizing here re-ran the full O(pool)
	// pass once per update (the serial group-commit loop Saves per
	// update, and each intervening serve re-dirties), the very
	// cost the lazy serving invariant exists to kill; a raw copy
	// is exact because the metadata travels with it.
	sp.pool = append(sp.pool[:0], p.freePool...)
	sp.poolLo = p.poolLo
	sp.poolSorted = p.poolSorted
	sp.poolDirtyN = p.poolDirtyN
	sp.poolDeadN = p.poolDeadN
	sp.poolMaxRun = p.poolMaxRun
	sp.frozen = p.frozen
	sp.blockedLen = len(p.blocked)
	sp.blockedUse = p.blockedUsed
	// pendingMk is append-only within a batch, so a length capture
	// is exact — no by-value copy needed (contrast packed below).
	sp.mkLen = len(p.pendingMk)
	// By value, like pool: strikes only DROP entries, so within a
	// batch len(p.packed) can fall below any recorded watermark —
	// a length-based truncation would re-extend over the
	// compacted array, resurrecting stale duplicates.
	sp.packed = append(sp.packed[:0], p.packed...)
	p.frozen = p.highWater
	clear(p.sinceReused)
}

// RollbackTo discards everything allocated after sp: dirty pages, runs,
// digest exemptions, retire records, and log pulls. State before the
// savepoint is untouched — the freeze guaranteed no in-place mutation
// crossed it. Reused pages return to availability through the restored
// pool and cursor, not through explicit returns: every run they came
// from was either in the pool at Save time or is un-pulled by the
// cursor restore.
func (p *Pager) RollbackTo(sp Savepoint) {
	// Windows opened after the savepoint protect back without stamping —
	// their content is discarded garbage in unreferenced pages. Reused
	// window runs return through the restored pool and cursor like any
	// reused allocation.
	p.closeWindows(sp.allocLen, false)
	stillOpen := p.hasOpenWindowBefore(sp.allocLen)
	hadRolledWindow := false
	for i := sp.allocLen; i < len(p.batchAllocs); i++ {
		if p.batchAllocs[i].window {
			hadRolledWindow = true
			break
		}
	}
	if (!stillOpen && p.mapWriteOpen) || (hadRolledWindow && p.checksums) {
		p.verifyMu.Lock()
		if !stillOpen {
			p.endMapWrite()
		}
		if hadRolledWindow && p.checksums {
			for _, a := range p.batchAllocs[sp.allocLen:] {
				if !a.window {
					continue
				}
				for i := 0; i < a.n; i++ {
					pid := a.first + node.UnitID(i)
					p.pageVerified.clearUnit(pid)
					p.runVerified.clearUnit(pid)
				}
			}
		}
		p.verifyMu.Unlock()
	}
	for _, a := range p.batchAllocs[sp.allocLen:] {
		for i := 0; i < a.n; i++ {
			id := a.first + node.UnitID(i)
			delete(p.dirty, id)
			delete(p.exempt, id)
			delete(p.sinceReused, id)
			// Discarded allocations lose their alloc record: they list
			// with AllocSeq 0 if a shard retires them, and the map
			// stays O(live recorded pages), never accreting rolled-back
			// work (REQ-reclaim-alloc-tracking).
			delete(p.allocSeqs, id)
			if a.window {
				delete(p.winPages, id)
			}
		}
	}
	for _, b := range p.slab[sp.slabLen:] {
		p.putSlab(b)
	}
	clear(p.slab[sp.slabLen:])
	p.batchAllocs = p.batchAllocs[:sp.allocLen]
	p.slab = p.slab[:sp.slabLen]
	p.retired = p.retired[:sp.retLen]
	p.extHeads = p.extHeads[:sp.extLen]
	p.cursorSeg, p.cursorEnt = sp.curSeg, sp.curEnt
	// Restore by COPY: the serve path mutates runs in place and
	// poolNorm compacts through p.freePool[:0], so aliasing the
	// savepoint's own slice would let post-restore activity corrupt a
	// capture. The capture is the raw pool with its invariant
	// metadata; restoring both verbatim reproduces the Save-time
	// state exactly.
	p.freePool = append(p.freePool[:0], sp.pool...)
	p.poolLo, p.poolSorted, p.poolDirtyN, p.poolDeadN = sp.poolLo, sp.poolSorted, sp.poolDirtyN, sp.poolDeadN
	p.poolMaxRun = sp.poolMaxRun
	// The cursor restore un-pulls the rolled-back work's blocked
	// relocations too; the budget refund keeps a savepoint-heavy
	// batch from starving its own later pulls.
	p.blocked = p.blocked[:sp.blockedLen]
	p.blockedUsed = sp.blockedUse
	// Rolled-back targeted takes retract their suppression with the
	// pull the pool restore un-pulled (REQ-reclaim-targeted): a
	// surviving key with no consumption behind it would emit a durable
	// marker for a take that never happened — the target's pages
	// neither listed nor reachable.
	for _, k := range p.pendingMk[sp.mkLen:] {
		delete(p.consumedMk, k)
	}
	p.pendingMk = p.pendingMk[:sp.mkLen]
	// Un-suppression restores candidates and the cursor rewinds, so
	// the memoized pass no longer covers the domain.
	p.scanValid = false
	p.packed = append(p.packed[:0], sp.packed...)
	p.highWater = sp.hw
	p.frozen = sp.frozen
}

// errUnreadable is every verifier's and shadower's answer to a frame
// outside the readable extent: the reference that named it is the
// structure's fault.
func errUnreadable(what string, first node.UnitID, n int) error {
	return fmt.Errorf("%w: %s of unreadable frame %d+%d", node.ErrStructure, what, first, n)
}

// Shadow allocates a fresh n-unit frame and copies (and re-verifies or
// directly decrypts and authenticates, bypassing read and plaintext caches)
// frame id's bytes into its writable buffer.
func (p *Pager) Shadow(id node.UnitID, n int) (node.UnitID, []byte, error) {
	if b, ok := p.dirty[id]; ok {
		if exemptOverlaps(p.exempt, id, n) {
			return 0, nil, p.errExemptFrame("shadow", id, n)
		}
		d := sliceDirty(b, n)
		if d == nil {
			return 0, nil, errUnreadable("shadow", id, n)
		}
		nid, buf := p.AllocFrames(1, n)
		copy(buf, d)
		return nid, buf, nil
	}
	raw := p.rawRun(id, n)
	if raw == nil {
		return 0, nil, errUnreadable("shadow", id, n)
	}
	buf := p.finishSlab(n, p.takeSlabLocked(n))
	if _, err := readJudgedCommitted(p, buf, raw, id, n); err != nil {
		p.putSlab(buf)
		return 0, nil, err
	}
	nid, reused := p.allocUnits(n)
	return nid, p.registerRun(nid, n, n, reused, buf, false), nil
}

// Commit publishes root as the new committed state: grow to the
// frontier, write pages, barrier, compose and write the alternating
// meta slot, barrier. In anchored sync the barriers and the slot write
// are deferred to Checkpoint — the commit publishes in memory and its
// durability rides the next anchor. On error the file may hold
// unreachable garbage past the old state but the old state itself is
// intact — recovery selects it — and the batch stays open for Abort
// back to the committed frontier; Commit is not retried (a failed data
// barrier has dropped the batch's pages from writeback, so no barrier
// after it can be trusted for them; the batch's own buffers still hold
// the bytes and the next batch writes fresh units). A failed slot
// barrier instead faults the engine (the fault field). Digests are
// stamped in place into the batch
// buffers — outside the node layouts' content region — and the buffers
// are pager-owned again after Commit or Abort returns: the mapping
// serves committed pages, and reused buffers carry undefined contents.
func (p *Pager) Commit(root node.UnitID) error {
	if err := p.Faulted(); err != nil {
		return err
	}
	if p.readOnly {
		return ErrReadOnly
	}
	if p.releaseArmed {
		// One release mechanism, both sync modes: the commit's meta
		// carries the lowered frontier and the advanced RPL cursor
		// TOGETHER, so whichever slot eventually names this state —
		// this commit's own in every-commit sync, the next
		// checkpoint's in anchored sync — recovery sees frontier and
		// ledger move atomically. The file shrinks only after that
		// slot's barrier returns (applyShrink). In anchored sync the
		// pool is floor-gated at the last anchor, so a release lags
		// one checkpoint cycle — the step driver's checkpoint-per-step
		// keeps it converging.
		p.doRelease()
	}
	if !p.hasPendingRPL {
		// Composed once per batch, before the grow (segments raise the
		// frontier) and memoized: a retried Commit must reuse the same
		// segments, not allocate another set. The memo assumes retry
		// without further mutation — the caller's contract.
		p.pendingRPL = p.composeRPL(p.meta.Seq + 1)
		p.hasPendingRPL = true
	}
	if uint64(p.highWater) > uint64(p.maxSize/UnitSize) {
		return fmt.Errorf("%w: the batch's frontier (%d pages) exceeds MaxSize %d", ErrMaxSize, p.highWater, p.maxSize)
	}
	if err := p.ensureAdoptedSynced(); err != nil {
		return err
	}
	need := int64(p.highWater) * UnitSize
	if need > p.fileSize {
		// The grow is sparse: it allocates no blocks, so a full disk
		// does not refuse here. Space failures surface where the
		// filesystem allocates — a slab write below, or on
		// delayed-allocation filesystems the data barrier (a window
		// whose fallocate is refused has already fallen back to slab
		// buffers) — and the batch aborts whole as ErrNoSpace
		// (REQ-reclaim-space-edges, REQ-batch-failure-isolation).
		if err := classSpace(p.f.Truncate(need)); err != nil {
			return err
		}
		p.fileSize = need
		p.liveFileSize.Store(need)
	}
	// Digests first, frame-granular: a node frame carries ONE trailing
	// digest over its whole unit run (REQ-format-node-geometry), so
	// stamping walks the batch's allocations — which know each run's
	// frame granule — not the per-unit dirty map. Idempotent across
	// commit retries: the hash excludes the trailer it overwrites.
	if p.cipher != nil {
		if err := p.sealAndWriteEncrypted(); err != nil {
			return err
		}
	} else {
		p.beginMapWrite()
		abortUnencryptedWriteback := func() {
			p.verifyMu.Lock()
			if !p.hasOpenWindow() {
				p.endMapWrite()
			}
			if p.checksums {
				p.clearVerifiedUnitsLocked(p.dirty)
			}
			p.verifyMu.Unlock()
		}
		p.stampFrames()
		// Ordered writeback: deterministic I/O schedules make crash-sweep
		// failures replayable (map iteration order would vary the torn page
		// per schedule index run to run).
		if cap(p.dirtyIDs) < len(p.dirty) {
			p.dirtyIDs = make([]node.UnitID, 0, len(p.dirty))
		}
		ids := p.dirtyIDs[:0]
		for id := range p.dirty {
			ids = append(ids, id)
		}
		slices.Sort(ids)
		p.dirtyIDs = ids[:0]
		for i := 0; i < len(ids); {
			id := ids[i]
			if _, w := p.winPages[id]; w {
				i++
				continue
			}
			b0 := p.dirty[id]
			full := b0[:cap(b0)]
			units := 1
			for i+units < len(ids) && ids[i+units] == id+node.UnitID(units) && units*UnitSize < len(full) {
				nid := ids[i+units]
				if _, w := p.winPages[nid]; w {
					break
				}
				nb := p.dirty[nid]
				if cap(nb) < UnitSize || &nb[:UnitSize][0] != &full[units*UnitSize] {
					break
				}
				units++
			}
			wb := full[:units*UnitSize]
			if err := p.pwrite(wb, int64(id)*UnitSize); err != nil {
				abortUnencryptedWriteback()
				return err
			}
			p.writtenBytes.Add(uint64(len(wb)))
			i += units
		}
		// Windows close — digests stamped, protection back to read-only —
		// before the data barrier and before either publication path below.
		// Each closed window run charges its bytes inside closeWindows as soon
		// as WindowClose succeeds.
		if err := p.closeWindows(0, true); err != nil {
			abortUnencryptedWriteback()
			return err
		}
		p.verifyMu.Lock()
		p.endMapWrite()
		if p.checksums {
			p.clearVerifiedUnitsLocked(p.dirty)
		}
		p.verifyMu.Unlock()
	}
	m := p.meta
	m.Seq++
	m.HighWater = uint64(p.highWater)
	m.Root = uint64(root)
	switch p.leakMark {
	case leakMarkSet:
		m.Flags |= file.FlagLeakPending
	case leakMarkSettle:
		m.Flags &^= file.FlagLeakPending
	}
	p.leakMark = leakMarkKeep
	u := &p.pendingRPL
	m.RPLHead = u.head
	m.RPLTail = u.tail
	m.RPLHeadSkip = u.headSkip
	if p.anchored {
		// Anchored sync: publication is in-memory only. The pages are
		// written (above) but not barriered, and no slot names this
		// state yet — Checkpoint does both. The anchor, and with it the
		// reclaim floor, stays where the last checkpoint put it, which
		// is exactly what keeps every page the recovery state references
		// unreused until this state is durable.
		p.meta = m
		p.adoptRPL(*u)
		p.finishPublish()
		return nil
	}
	if err := p.sync(); err != nil {
		return err // a clean discard: no slot names this batch
	}
	// The meta slot is composed only after the data barrier: it never
	// names state that might not be durable.
	if err := p.writeSlot(m); err != nil {
		return p.setFault(err)
	}
	p.meta = m
	// Both barriers returned: this commit's meta is the anchor — the
	// reclaim floor's durable term.
	p.anchor = m.Seq
	p.anchorMeta = m
	p.adoptRPL(*u)
	p.finishPublish()
	if p.coord != nil && p.pendingShrink != 0 {
		hwBytes := int64(p.highWater) * UnitSize
		if p.pendingShrink < hwBytes && p.fileSize > minPhysicalStoreBytes(hwBytes) {
			p.pendingShrink = hwBytes
			p.pendingShrinkSeq = p.meta.Seq
			p.syncReleaseOwed()
		}
	}
	p.applyShrink()
	return nil
}

// doRelease lowers the allocation frontier over the pool-held tail:
// the largest W such that every page in [W, highWater) sits in the
// free pool. Those runs leave the pool (their terminal disposition is
// "released", not re-retirement), and the file truncation is owed
// once a meta slot names the lowered frontier. A tail touched by
// anything not pool-held — live pages, this batch's writes, log
// segments — bounds W above it, so nothing referenced is ever
// released.
func (p *Pager) doRelease() {
	p.releaseArmed = false
	p.poolNorm()
	if len(p.freePool) == 0 {
		return
	}
	runs := p.freePool
	w := p.highWater
	for i := len(runs) - 1; i >= 0; i-- {
		if runs[i].first+node.UnitID(runs[i].n) < w {
			break // gap: something not pool-held sits below w
		}
		if runs[i].first < w {
			w = runs[i].first
		}
	}
	// The releasing commit still needs pool pages for its own RPL
	// segments (composeRPL runs after this): releasing the entire
	// covered tail would force fresh growth at the very boundary just
	// lowered — an oscillation that forfeits every shrink. Hold back a
	// small segment reserve at the bottom of the released range, and
	// skip releases smaller than it.
	segReserve := p.segReserveUnits()
	if w+segReserve >= p.highWater {
		return
	}
	w += segReserve
	// Released pages leave the ledger too: past the lowered frontier
	// their ids can be re-handed out by fresh growth, which never
	// strikes — a stale entry would name live pages (harm bounded to
	// chooser/placement skips, but nothing else could ever clear it).
	p.strikePacked(w, ^node.UnitID(0))
	// w now sits segReserve pages above a run start — usually mid-run.
	// The straddling run SPLITS at w: its below-w prefix stays pooled
	// (the segment reserve), its at-or-above-w tail releases. Keeping
	// the run whole would leave pool pages above the lowered frontier,
	// and the pool serving one while fresh growth re-allocates the
	// same id is a double allocation — two live pages aliased.
	p.poolExcise(w, ^node.UnitID(0), nil)
	p.stagedReleased = uint64(p.highWater - w)
	p.highWater = w
	if p.frozen > w {
		p.frozen = w
	}
	p.stagedShrink = int64(w) * UnitSize
	p.syncReleaseOwed()
}

// applyShrink truncates the file to a released frontier once the slot
// naming it is durable. A failure leaves a longer-than-needed file —
// harmless residue the next release retries. The after-the-slot
// ordering is robustness, not a correctness dependency: released
// pages were pool-held, hence RPL-listed in every prior durable
// state, so a recovery landing on an older slot re-pulls them and
// rewrites before any read — a shrink racing the crash either way
// never strands a readable reference past the file end.
func (p *Pager) applyShrink() {
	// Reached only after a slot naming the lowered frontier is
	// durable — the release is real from here even if the truncation
	// itself fails (a longer-than-needed file is harmless residue).
	// Self-guarding: a stale target below the CURRENT frontier is
	// never applied — if the file grew past an owed shrink before a
	// slot-writing moment consumed it, truncating to the stale target
	// would chop committed pages; the shrink is simply forfeited (the
	// release itself was already durable with its slot).
	p.releasedUnits.Add(p.pendingReleased)
	p.pendingReleased = 0
	if p.pendingShrink == 0 {
		return
	}
	if p.pendingShrink >= p.fileSize || p.pendingShrink < int64(p.highWater)*UnitSize {
		p.pendingShrink, p.pendingShrinkSeq = 0, 0
		p.syncReleaseOwed()
		return
	}
	var extBuf [16]ReaderPin
	for _, ep := range p.coordReadersInto(extBuf[:0], p.meta.Seq) {
		if ep.Unsettled || ep.Seq < p.pendingShrinkSeq {
			return
		}
	}
	// Snapshot gate: a pinned snapshot whose window predates the
	// release could turn a CORRUPT reference into the gap into a
	// mapping fault mid-read (its valid references all sit below the
	// target by the reclaim-floor argument, but the corrupt-reference
	// contract is an error, never a fault). Defer the owed truncation
	// until no such pin remains — retried at every slot-writing
	// moment; the live-size clamp in Snap reads stays as the belt.
	if WindowsShrinkGate {
		p.shrinkMu.lock()
		defer p.shrinkMu.unlock()
	}
	deferShrink := false
	p.lockSnaps()
	for _, sn := range p.snaps {
		if sn.Refs() > 0 && (WindowsShrinkGate || sn.fileSize > p.pendingShrink) {
			deferShrink = true
			break
		}
	}
	p.snapsMu.Unlock()
	if deferShrink {
		return
	}
	if p.coord != nil {
		p.coord.BeginShrink()
		defer p.coord.EndShrink()
	}
	if err := p.f.Truncate(p.pendingShrink); err == nil {
		p.fileSize = p.pendingShrink
		p.liveFileSize.Store(p.pendingShrink)
	} else if WindowsShrinkGate && isShrinkBusy(err) {
		return
	}
	p.pendingShrink, p.pendingShrinkSeq = 0, 0
	p.syncReleaseOwed()
}

// stepPlacement is one maintenance step's placement, held whole: a
// sum of the step kinds, so no step composes two. A compaction step
// bars reuse allocation from handing back ids at or above its bound
// — its target boundary (REQ-maint-compact; open-ended to the top).
// A defrag slice places best-fit: poolTake prefers the SMALLEST
// fitting run instead of the lowest, so relocation destinations fill
// stranded singles first and never break a contiguous run while a
// smaller one fits — the non-undo clause of REQ-maint-defrag (a
// step's placement must not dismantle the contiguity earlier packs
// created) — and, through the servable walk, the packed ledger is
// barred from the slice's own placement. The kinds compose with the
// circuit's window bar by precedence in that walk: a compaction
// bound is the compaction exemption and displaces the circuit's
// windows; the ledger bar rides the defrag kind alone. A step sets
// its placement once and clears it with the step; the zero value
// places nothing.
type stepPlacement struct {
	kind stepKind
	bar  [1]node.UnitRange // stepCompaction's one bar, [bound, top); zero under the other kinds
}

// stepKind names the maintenance step a placement serves.
type stepKind uint8

const (
	stepNone       stepKind = iota // no step: nothing barred, lowest-first
	stepCompaction                 // reuse barred at or above the bound
	stepDefrag                     // best-fit placement, the packed ledger barred
)

// bestFit reports whether the step places best-fit — a defrag slice —
// which also bars the packed ledger from the step's placement.
func (s stepPlacement) bestFit() bool { return s.kind == stepDefrag }

// bounded reports whether the step is a compaction step: its bound
// bars reuse at or above it and displaces the circuit's windows —
// the compaction exemption.
func (s stepPlacement) bounded() bool { return s.kind == stepCompaction }

// SetMaintBound makes the step a compaction step: reuse allocation
// is barred from ids at or above bound. ClearMaintPlacement lifts
// the step's placement whole (before the step's commit — placement
// governs relocation, not the commit machinery). MaintCanAlloc reports
// whether a contiguous run of n pages plus extra further single
// pages can be served below the bound, pulling eligible log entries
// as needed — the step's pre-flight check before each relocation
// item (extra carries the walk's ancestor-shadow reservation).
func (p *Pager) SetMaintBound(bound node.UnitID) {
	p.step = stepPlacement{kind: stepCompaction, bar: [1]node.UnitRange{{Lo: bound, Hi: ^node.UnitID(0)}}}
}

func (p *Pager) ClearMaintPlacement() { p.step = stepPlacement{} }

// SetBestFitPlacement makes the step a defrag slice: best-fit over
// the pool with packed-ledger runs excluded (the servable model) —
// never lowest-first, which would break packs. Cleared by
// ClearMaintPlacement. The circuit's cross-batch window bar is
// SetCircuitExclusions, not step state.
func (p *Pager) SetBestFitPlacement() { p.step = stepPlacement{kind: stepDefrag} }

// maintServable returns the FIRST servable subrange [s, e) of the
// candidate range [first, hi) under the bars binding this allocation
// — the compaction exemption and the best-fit-only ledger bar (which
// applies here even without circuit windows, the direction
// REQ-maint-defrag requires; the retired prefix model skipped it in
// that shape) — and a run that STARTS
// inside an interior bar serves its unbarred remainder instead of
// nothing: prefix-only clipping annihilated exactly the space
// in-pool coalescing manufactures when a merge crosses a bar's
// edge, re-creating the whole-log chase over free space the spec
// never barred. s == e means nothing servable.
func (p *Pager) maintServable(first, hi node.UnitID) (node.UnitID, node.UnitID) {
	if !p.barred() {
		return first, hi
	}
	// Advance s past every bar containing it (repeat until stable —
	// bars may abut), then cap e at the first bar start past s. The
	// bound is one bar and the circuit's windows a handful, scanned;
	// the packed ledger grows with completed packs until demand
	// consumes them and joins under defrag alone — sorted and
	// disjoint, so each pass bisects it: the range containing the
	// cursor is the last one starting at or before it, the cap the
	// first one starting past it.
	wins, ledger := p.windowBars(), p.ledgerBars()
	s := first
	for changed := true; changed; {
		changed = false
		for _, r := range wins {
			if s >= r.Lo && s < r.Hi {
				s = r.Hi
				changed = true
			}
		}
		if i := ledgerPast(ledger, s); i > 0 && ledger[i-1].Hi > s {
			s = ledger[i-1].Hi
			changed = true
		}
	}
	if s >= hi {
		return hi, hi
	}
	e := hi
	for _, r := range wins {
		if r.Lo > s && r.Lo < e {
			e = r.Lo
		}
	}
	if i := ledgerPast(ledger, s); i < len(ledger) && ledger[i].Lo < e {
		e = ledger[i].Lo
	}
	return s, e
}

// ledgerPast is the index of the first ledger range starting past
// unit u — the ranges before it start at or before u, and the ledger
// is sorted and disjoint, so the one before the index is the only
// range that can hold u.
func ledgerPast(ledger []node.UnitRange, u node.UnitID) int {
	return sort.Search(len(ledger), func(i int) bool { return ledger[i].Lo > u })
}

// barred reports whether the walk's selection holds any bar — the
// servable walk's fast path, run once per pool run judged or placed,
// so it asks the step's two predicates and two lengths rather than
// taking the views (whose slice headers cost on that path).
func (p *Pager) barred() bool {
	return p.step.bounded() || len(p.circuitExcl) > 0 || (p.step.bestFit() && len(p.packed) > 0)
}

// windowBars and ledgerBars are the servable walk's one selection of
// its bars, as half-open ranges the walk's two passes range over in
// place: a compaction bound (one bar, open to the top) displaces the
// circuit's windows and the packed ledger joins under a defrag slice
// alone — the step's two predicates decide, here and in barred.
// Views, never copies: the walk runs per pool run judged or placed,
// and both a visitor callback and a per-call materialized list
// measured as regressions there. The compaction bar is viewed in the
// placement itself — one element always, so a compaction step
// without its bar is not a state the type can hold.
func (p *Pager) windowBars() []node.UnitRange {
	if p.step.bounded() {
		return p.step.bar[:]
	}
	return p.circuitExcl
}

func (p *Pager) ledgerBars() []node.UnitRange {
	if p.step.bestFit() {
		return p.packed
	}
	return nil
}

// servableSubranges visits every servable subrange of the run
// [first, first+count) in address order — the ONE walk everything
// that judges or places against the pool's servable space shares
// (poolHas, poolTake, targetedTake, maintWindow). A judge and a
// placer walking different copies of this loop is a divergence bug
// class: the judge claims space the placer refuses (chase stall) or
// refuses space the placer would serve (frontier growth past an
// eligible target). The run is clamped at the frontier here, so no
// judge or placer can omit the clamp — the belt for the frontier
// invariant: the pool must never serve an id at or above highWater
// (a released straddler would alias fresh growth; the enforced fix
// is doRelease's run split, this clips defensively). Stops early
// when f returns false.
func (p *Pager) servableSubranges(first node.UnitID, count int, f func(s, e node.UnitID) bool) {
	hi := first + node.UnitID(count)
	if hi > p.highWater {
		hi = p.highWater
	}
	for lo := max(first, metaUnits); lo < hi; {
		s, e := p.maintServable(lo, hi)
		if s >= e {
			return
		}
		if !f(s, e) {
			return
		}
		lo = e
	}
}

// servableFit reports a placement for n pages inside the run
// [first, first+count), clamped at the frontier like every walk: the
// first fitting servable subrange in address order, or under bestFit
// the SMALLEST fitting one (REQ-maint-defrag binds the preservation
// to servable subranges as much as to runs). fitLen == 0 means no
// fit; for pure existence the first-fit form is exact under either
// placement mode (the bar model itself always reads live state).
// Its inlining into the judge and the placer is load-bearing (the
// judge path refuses a call boundary, measured at poolHas) and sits
// exactly at the compiler's budget: a node added here de-inlines it
// at every hot site, so any change to its body pairs the judges.
func (p *Pager) servableFit(first node.UnitID, count, n int, bestFit bool) (start node.UnitID, fitLen int) {
	p.servableSubranges(first, count, func(s, e node.UnitID) bool {
		if w := int(e - s); w >= n {
			if !bestFit {
				start, fitLen = s, w
				return false
			}
			if fitLen == 0 || w < fitLen {
				start, fitLen = s, w
			}
		}
		return true
	})
	return start, fitLen
}

func (p *Pager) MaintCanAlloc(n, reserveFrames, frameUnits int) bool {
	for {
		if p.maintWindow(n, reserveFrames, frameUnits) {
			return true
		}
		if p.pullOne() != pulled {
			return false
		}
	}
}

// MaintCanAllocPooled is MaintCanAlloc against ALREADY-POOLED space
// only — it never pulls the log (REQ-maint-compact).
func (p *Pager) MaintCanAllocPooled(n, reserveFrames, frameUnits int) bool {
	return p.maintWindow(n, reserveFrames, frameUnits)
}

// maintWindow reports whether the pool's below-bound servable subranges
// can host one n-unit item and still leave at least reserveFrames disjoint
// frameUnits-sized contiguous slots for ancestor unwind shadows.
func (p *Pager) maintWindow(n, reserveFrames, frameUnits int) bool {
	if !p.poolSorted || p.poolDeadN >= poolNormEvery {
		p.poolNorm()
	}
	if frameUnits < 1 {
		frameUnits = 1
	}
	hasRun := false
	totalSlots := 0
	maxLoss := 0
	for _, r := range p.poolRuns() {
		if r.n == 0 {
			continue
		}
		p.servableSubranges(r.first, r.n, func(s, e node.UnitID) bool {
			w := int(e - s)
			slots := w / frameUnits
			totalSlots += slots
			if w >= n {
				hasRun = true
				loss := slots - (w-n)/frameUnits
				if loss > maxLoss {
					maxLoss = loss
				}
			}
			return true
		})
	}
	return hasRun && totalSlots-maxLoss >= reserveFrames
}

// RPLUnits reports retired-page-log storage composed this open, in
// 4 KiB units — physical page writes attributed to no tree (the
// dominant non-tree term of the write-attribution residual; scales
// with retirement churn).
func (p *Pager) RPLUnits() uint64 { return p.rplUnits.Load() }

// WrittenBytes reports physical bytes written this open — page and
// meta-slot writes, map-window pages included. The write-amplification
// numerator against a workload's logical bytes.
func (p *Pager) WrittenBytes() uint64 { return p.writtenBytes.Load() }

// ListedUnits reports the durable reclaim backlog: units listed in
// the retired-page log awaiting reuse or release. One of the health
// surface's two write-pressure classes (the other is the write-queue
// backlog, reported at the engine tier).
func (p *Pager) ListedUnits() uint64 { return p.listedUnits.Load() }

// Anchored reports whether the pager was opened in anchored sync mode.
func (p *Pager) Anchored() bool { return p.anchored }

func (p *Pager) syncReleaseOwed() {
	p.releaseOwedAtomic.Store(p.pendingShrink != 0 || p.stagedShrink != 0)
}

// ReleaseOwed reports release state awaiting a slot-writing moment —
// an owed shrink, or staged state an in-flight commit would promote.
func (p *Pager) ReleaseOwed() bool {
	return p.pendingShrink != 0 || p.stagedShrink != 0
}

// ReleaseOwedAtomic is ReleaseOwed safe to read off the committer goroutine.
func (p *Pager) ReleaseOwedAtomic() bool {
	return p.releaseOwedAtomic.Load()
}

// ArmRelease asks the next slot-writing moment (this commit in
// every-commit sync; the next checkpoint in anchored sync) to lower
// the frontier over the pool-held tail and shrink the file.
func (p *Pager) ArmRelease() { p.releaseArmed = true }

// ReleasedUnits reports units released by frontier lowering this open.
func (p *Pager) ReleasedUnits() uint64 { return p.releasedUnits.Load() }

// MaintStates returns the metas of every acquirable state: the
// current published state, the anchor (recovery's landing), and every
// pinned snapshot — the sweep's reachability sources. Returns an error
// wrapping node.ErrStructure if any live OS-locked cross-process reader
// slot has an unsettled generation seqlock whose pinned root cannot be
// read safely. Write-path callers only.
func (p *Pager) MaintStates() ([]file.Meta, error) {
	var extBuf [16]ReaderPin
	extPins := p.coordReadersInto(extBuf[:0], p.meta.Seq)
	for _, ep := range extPins {
		if ep.Unsettled {
			return nil, fmt.Errorf("%w: cross-process reader slot (pid %d) has unsettled generation", node.ErrStructure, ep.PID)
		}
	}
	p.lockSnaps()
	out := make([]file.Meta, 0, 2+len(p.snaps)+len(extPins))
	out = append(out, p.meta, p.anchorMeta)
	for _, s := range p.snaps {
		out = append(out, s.meta)
	}
	p.snapsMu.Unlock()
	for _, ep := range extPins {
		out = append(out, file.Meta{
			Version:  file.FormatVersion,
			UnitSize: UnitSize,
			Seq:      ep.Seq,
			Root:     uint64(ep.Root),
		})
	}
	return out, nil
}

// accountedRuns visits every batch-local run pulled off the log but
// not yet re-listed: the free pool and the pin-blocked set. The ONE
// enumerator of the pulled state — an accounting pass that walks the
// pool but forgets the blocked set classifies blocked pages leaked,
// re-retires them, and double-lists the run (two future allocations
// of one page).
func (p *Pager) accountedRuns(f func(first node.UnitID, n int)) {
	for _, r := range p.poolRuns() {
		f(r.first, r.n)
	}
	for _, e := range p.blocked {
		f(e.first, int(e.count))
	}
}

// RPLReach visits the retired-page log's own footprint: every chain
// segment, every listed run at or after the consumption cursor, and
// the batch-local pulled state (accounted pages, not leaks).
// Write-path callers only.
func (p *Pager) RPLReach(listed func(first node.UnitID, count int)) {
	for _, seg := range p.rpl {
		listed(seg.id, 1)
	}
	p.walkListed(p.cursorSeg, p.cursorEnt, func(e rplEntry) {
		listed(e.first, int(e.count))
	})
	p.accountedRuns(func(first node.UnitID, n int) { listed(first, n) })
}

// BatchReach visits the open batch's own footprint: every page the
// batch has allocated and every page it has marked retired so far.
// The sweep's accounting needs both — a shared group-commit batch may
// hold earlier updates' work, published or properly listed by the
// very commit the sweep rides, and neither class is a leak.
// Write-path callers only.
func (p *Pager) BatchReach(listed func(first node.UnitID, count int)) {
	for _, a := range p.batchAllocs {
		listed(a.first, a.n)
	}
	for _, id := range p.retired {
		listed(id, 1)
	}
}

// HighWater is the allocation frontier (first unallocated page id).
func (p *Pager) HighWater() node.UnitID { return p.highWater }

// MaxUnits is the mapping bound in units: MaxSize over UnitSize,
// rounded down — the bound the allocation frontier obeys
// (REQ-reclaim-backlog).
func (p *Pager) MaxUnits() uint64 { return uint64(p.maxSize / UnitSize) }

// MetaUnitCount is the reserved meta region's extent in unit ids.
func (p *Pager) MetaUnitCount() node.UnitID { return metaUnits }

// ClearQuarantinedThrough settles the surfaced quarantine count once a
// sweep has marked every acquirable state with no state preceding the
// newest quarantined RPL truncation (oldestMarked >= qNewestSeq).
func (p *Pager) ClearQuarantinedThrough(oldestMarked uint64) {
	p.quarantineMu.Lock()
	if p.qCount > 0 && p.qNewestSeq <= oldestMarked {
		p.qCount = 0
		p.qNewestSeq = 0
		p.quarantined.Store(0)
	}
	p.quarantineMu.Unlock()
}

// stampFrame writes a frame's trailing digest: the last 8 bytes hold
// XXH3-64 over everything before them; the node layouts reserve them
// at the frame's tail, whatever the frame's unit count.
func stampFrame(fb []byte) {
	le.PutUint64(fb[len(fb)-8:], xxh3.Hash(fb[:len(fb)-8]))
}

// stampFrames writes the batch's trailing digests at each allocation's
// declared frame granule. Window allocations are skipped — closeWindows
// stamps them while their mapping is still writable. Overflow follower
// units (p.exempt; RPL 0x08 segments are ordinary 1-unit frames that
// carry a trailing XXH3-64 frame digest) carry payload in their trailing
// bytes and are skipped.
func (p *Pager) stampFrames() {
	if !p.checksums {
		return
	}
	for _, a := range p.batchAllocs {
		if a.window {
			continue
		}
		for j := 0; j < a.n; j += a.frame {
			head := a.first + node.UnitID(j)
			if _, skip := p.exempt[head]; skip {
				continue
			}
			stampFrame(p.dirty[head][:a.frame*UnitSize])
		}
	}
}

// finishPublish closes out a successful publication: verified marks
// for the batch's pages (the bytes hashed are the bytes written —
// verification is about content, not durability) and batch-state
// recycling.
func (p *Pager) finishPublish() {
	// The ledger's batch boundary: this (now successful) batch's
	// marks and strikes become the stable set Abort restores.
	p.packedStable = append(p.packedStable[:0], p.packed...)
	if p.stagedShrink != 0 {
		p.pendingShrink = p.stagedShrink
		p.pendingShrinkSeq = p.meta.Seq
		p.pendingReleased += p.stagedReleased
		p.stagedShrink, p.stagedReleased = 0, 0
		p.syncReleaseOwed()
	}
	if p.checksums {
		// Only stamped frame heads carry a trailing XXH3-64 digest;
		// multi-unit frame interiors and digest-exempt overflow
		// followers carry raw payload and must remain unmarked so any
		// corrupt frame read targeting them runs digestOf and fails.
		p.verifyMu.Lock()
		p.clearVerifiedUnitsLocked(p.dirty)
		for _, a := range p.batchAllocs {
			for j := 0; j < a.n; j += a.frame {
				head := a.first + node.UnitID(j)
				if _, skip := p.exempt[head]; !skip {
					p.pageVerified.set(head, a.frame)
				}
			}
			if a.extHead {
				p.runVerified.set(a.first, a.n)
			}
		}
		p.verifyMu.Unlock()
	}
	p.listedUnits.Store(p.sumListed())
	p.recycle()
}

func (p *Pager) encStageBuf(nBytes int) []byte {
	const maxRetainedEnc = node.MaxPageSize + file.TagSize
	needCap := nBytes + file.TagSize
	if needCap <= maxRetainedEnc {
		if cap(p.encBuf) < maxRetainedEnc {
			p.encBuf = make([]byte, maxRetainedEnc)
		}
		return p.encBuf[:nBytes]
	}
	return make([]byte, nBytes, needCap)
}

// sealAndWriteEncrypted seals all batch frames and overflow runs from clean
// plaintext in p.dirty into staging buffers and writes contiguous runs in
// strictly ascending unit order without modifying p.dirty in place.
func (p *Pager) sealAndWriteEncrypted() error {
	p.beginMapWrite()
	defer func() {
		p.verifyMu.Lock()
		p.endMapWrite()
		if p.plainCache != nil {
			p.plainCache.invalidateDirty(p.dirty)
		}
		p.verifyMu.Unlock()
	}()
	allocs := append(p.commitAllocs[:0], p.batchAllocs...)
	slices.SortFunc(allocs, func(a, b batchAlloc) int {
		return cmp.Compare(a.first, b.first)
	})
	p.commitAllocs = allocs[:0]

	const maxStageUnits = node.MaxPageSize / UnitSize
	stage := p.encStageBuf(node.MaxPageSize)
	var (
		stagedStart node.UnitID
		stagedUnits int
	)
	flushStaged := func() error {
		if stagedUnits == 0 {
			return nil
		}
		nBytes := stagedUnits * UnitSize
		if err := p.pwrite(stage[:nBytes], int64(stagedStart)*UnitSize); err != nil {
			return err
		}
		p.writtenBytes.Add(uint64(nBytes))
		stagedUnits = 0
		return nil
	}

	for _, a := range allocs {
		if a.extHead {
			if err := flushStaged(); err != nil {
				clear(p.headPlain[:])
				return err
			}
			followers := a.n - 1
			total := a.n * UnitSize
			enc := p.encStageBuf(total)
			copy(p.headPlain[:], p.dirty[a.first][:UnitSize])
			auth := p.headPlain[node.ExtentBodyAuthOff : node.ExtentBodyAuthOff+file.AEADOverhead]
			if followers > 0 {
				bodyBytes := followers * UnitSize
				if err := p.cipher.SealOverflowBody(enc[UnitSize:total], p.dirty[a.first+1][:bodyBytes], auth, uint64(a.first+1), uint32(followers)); err != nil {
					clear(p.headPlain[:])
					return err
				}
			} else {
				clear(auth)
			}
			if err := p.cipher.SealFrame(enc[:UnitSize], p.headPlain[:], uint64(a.first), 1); err != nil {
				clear(p.headPlain[:])
				return err
			}
			if err := p.pwrite(enc, int64(a.first)*UnitSize); err != nil {
				clear(p.headPlain[:])
				return err
			}
			p.writtenBytes.Add(uint64(total))
			continue
		}
		for j := 0; j < a.n; j += a.frame {
			head := a.first + node.UnitID(j)
			fbytes := a.frame * UnitSize
			if a.frame > maxStageUnits {
				if err := flushStaged(); err != nil {
					clear(p.headPlain[:])
					return err
				}
				enc := p.encStageBuf(fbytes)
				if err := p.cipher.SealFrame(enc, p.dirty[head][:fbytes], uint64(head), uint32(a.frame)); err != nil {
					clear(p.headPlain[:])
					return err
				}
				if err := p.pwrite(enc, int64(head)*UnitSize); err != nil {
					clear(p.headPlain[:])
					return err
				}
				p.writtenBytes.Add(uint64(fbytes))
				continue
			}
			if stagedUnits > 0 && (head != stagedStart+node.UnitID(stagedUnits) || stagedUnits+a.frame > maxStageUnits) {
				if err := flushStaged(); err != nil {
					clear(p.headPlain[:])
					return err
				}
			}
			if stagedUnits == 0 {
				stagedStart = head
			}
			off := stagedUnits * UnitSize
			dst := stage[off : off+fbytes : off+fbytes]
			if err := p.cipher.SealFrame(dst, p.dirty[head][:fbytes], uint64(head), uint32(a.frame)); err != nil {
				clear(p.headPlain[:])
				return err
			}
			stagedUnits += a.frame
		}
	}
	if err := flushStaged(); err != nil {
		clear(p.headPlain[:])
		return err
	}
	clear(p.headPlain[:])
	return nil
}

// writeSlot writes m to the alternating meta slot and barriers it.
// Alternation is by last-written slot, never Seq parity: the target is
// the slot holding the older durable state, so a torn write can only
// damage that one. A retry after a failed slot write re-targets the
// same (already sacrificed) slot — lastSlot advances only on success.
func (p *Pager) writeSlot(m file.Meta) error {
	target := 1 - p.lastSlot
	buf := p.slotBuf[:file.SlotEncodedSize(p.cipher)]
	if err := file.EncodeMetaSlot(buf, target, m, p.cipher); err != nil {
		return err
	}
	slotOff := int64(target) * file.SlotBOffset
	if err := p.pwrite(buf, slotOff); err != nil {
		if p.coord != nil {
			p.coord.invalidateVerifiedSlots()
		}
		return err
	}
	p.writtenBytes.Add(uint64(len(buf)))
	if err := p.sync(); err != nil {
		if p.coord != nil {
			p.coord.invalidateVerifiedSlots()
		}
		return err
	}
	p.lastSlot = target
	if p.coord != nil {
		p.coord.recordWrittenSlot(target, buf, m)
	}
	return nil
}

// Checkpoint makes everything committed since the last anchor durable:
// one data barrier covering every page written since, then the meta
// slot for the newest committed state, then the slot barrier — the
// anchor advances to the committed seq. A no-op when the anchor is
// current. Safe mid-batch: the meta names only committed state, and
// open-batch pages are either unwritten (slab) or unreferenced
// in-flight bytes under an open window that the barrier flushes
// harmlessly.
func (p *Pager) Checkpoint() error {
	if err := p.Faulted(); err != nil {
		return err
	}
	if p.readOnly {
		return ErrReadOnly
	}
	if err := p.ensureAdoptedSynced(); err != nil {
		return err
	}
	if p.anchor == p.meta.Seq {
		// Nothing new to anchor — but an owed shrink (a release whose
		// naming slot is already durable) still applies.
		p.applyShrink()
		return nil
	}
	if err := p.sync(); err != nil {
		return p.setFault(err)
	}
	if err := p.writeSlot(p.meta); err != nil {
		return p.setFault(err)
	}
	p.anchor = p.meta.Seq
	p.anchorMeta = p.meta
	p.applyShrink()
	return nil
}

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

// recycle reclaims the batch's slab buffers for reuse and clears the
// open batch state while retaining backing map and slice capacities.
func (p *Pager) recycle() {
	for _, b := range p.slab {
		p.putSlab(b)
	}
	if n := len(p.dirty); n > p.dirtyPeak {
		p.dirtyPeak = n
	}
	if p.dirtyPeak > 128 && len(p.dirty)*4 < p.dirtyPeak {
		capHint := max(len(p.dirty), 16)
		p.dirty = make(map[node.UnitID][]byte, capHint)
		p.dirtyPeak = capHint
	} else {
		clear(p.dirty)
	}
	if n := len(p.exempt); n > p.exemptPeak {
		p.exemptPeak = n
	}
	if p.exemptPeak > 64 && len(p.exempt)*4 < p.exemptPeak {
		capHint := max(len(p.exempt), 8)
		p.exempt = make(map[node.UnitID]struct{}, capHint)
		p.exemptPeak = capHint
	} else {
		clear(p.exempt)
	}
	p.extHeads = p.extHeads[:0]
	p.retired = p.retired[:0]
	clear(p.slab)
	p.slab = p.slab[:0]
	p.batchAllocs = p.batchAllocs[:0]
	clear(p.sinceReused)
	clear(p.winPages)
	p.mapDirtied = false
	p.gateValid = false
	p.hasPendingRPL = false
	p.pendingRPL = rplUpdate{}
	p.frozen = p.highWater
}

// Abort discards the open batch: allocation rolls back to the committed
// frontier, every slab buffer is dropped, and the batch's log pulls are
// un-pulled (the free pool empties, the cursor rewinds to the durable
// one). Nothing durable changed.
// leakMark is what the next commit does to the meta's leak-pending
// flag (REQ-reclaim-drop-lenient): keep it, set it (the batch holds
// a lenient drop with a fault), or settle it (the batch holds a
// sweep that settled every standing signal).
const (
	leakMarkKeep = iota
	leakMarkSet
	leakMarkSettle
)

// MarkLeak makes the next commit set the meta's leak-pending flag; a
// settle requested earlier in the batch is overridden — the new leak
// stands.
func (p *Pager) MarkLeak() { p.leakMark = leakMarkSet }

// SettleLeak makes the next commit clear the meta's leak-pending flag
// unless a leak is marked in the same batch.
func (p *Pager) SettleLeak() {
	if p.leakMark != leakMarkSet {
		p.leakMark = leakMarkSettle
	}
}

// LeakPending reports the committed meta's leak-pending flag.
func (p *Pager) LeakPending() bool { return p.meta.Flags&file.FlagLeakPending != 0 }

// resetTransientPoolState resets batch-scoped pool, pin-blocked, staged-shrink,
// leak-intent, and scan-validity state (shared by Abort and peer adoption).
func (p *Pager) resetTransientPoolState() {
	p.leakMark = leakMarkKeep
	p.poolReset()
	p.blocked = p.blocked[:0]
	p.blockedUsed = 0
	p.scanValid = false
	p.stagedShrink, p.stagedReleased = 0, 0
	p.syncReleaseOwed()
}

func (p *Pager) Abort() {
	// Best-effort: a failed protect-back cannot fail Abort itself; the
	// batch discards its dirty slices and batchAllocs below and never
	// writes through those buffers again.
	p.closeWindows(0, false)
	if p.mapWriteOpen || p.mapDirtied {
		p.verifyMu.Lock()
		p.endMapWrite()
		if p.checksums {
			p.clearVerifiedUnitsLocked(p.dirty)
		}
		if p.plainCache != nil {
			p.plainCache.invalidateDirty(p.dirty)
		}
		p.verifyMu.Unlock()
	}
	p.highWater = node.UnitID(p.meta.HighWater)
	p.resetTransientPoolState()
	// The aborted batch's alloc records go with it: nothing it
	// allocated publishes, so nothing it recorded may outlive it
	// (REQ-reclaim-alloc-tracking) — un-pulled listed entries keep
	// the alloc seqs of their own prior lives.
	for _, a := range p.batchAllocs {
		for i := 0; i < a.n; i++ {
			delete(p.allocSeqs, a.first+node.UnitID(i))
		}
	}
	// The batch's takes retract whole: the chain is unchanged, the
	// targets are still listed, and their durable markers were never
	// adopted (REQ-reclaim-targeted's batch-abort discard).
	for _, k := range p.pendingMk {
		delete(p.consumedMk, k)
	}
	p.pendingMk = p.pendingMk[:0]
	// The ledger is batch-scoped like every other maintenance intent:
	// a failed batch's marks and strikes both roll back.
	p.packed = append(p.packed[:0], p.packedStable...)
	p.resetCursor()
	p.recycle()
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
