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
// engine's approach) are retired for the primary platform: a dependent
// load on every access, vm.max_map_count pressure, and broken virtual
// contiguity at segment boundaries; they remain the correct fallback
// for 32-bit or Windows ports, where beyond-EOF mappings behave
// differently.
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
	"sort"
	"sync"
	"sync/atomic"
	"syscall"

	"github.com/zeebo/xxh3"

	"github.com/greatliontech/pando/internal/file"
	"github.com/greatliontech/pando/internal/node"
)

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
	// UnitSize is the allocation unit — the denomination of every id,
	// interval, and reference — fixed at creation and immutable for
	// the database's lifetime; on an existing file it must match or be
	// zero. A power of two in [1024, 4096]; node sizes above the unit
	// are per-tree runs over it.
	UnitSize int
	// MaxSize bounds the mapping (virtual address space is the only
	// cost). Immutable and generous by default: 1 TiB.
	MaxSize int64
	// Checksums enables page digests at creation: every committed node
	// page carries a trailing XXH3-64 over the bytes before it, written
	// at commit and verified via Verify. A creation property,
	// recorded in the meta flags; reopening adopts the file's setting.
	Checksums bool
	// Anchored selects the anchored sync mode: commits write their
	// pages and publish in memory without barriers or a meta slot
	// write; Checkpoint (and Close) makes everything since the last
	// anchor durable in one barrier pair. A crash recovers to the last
	// anchor — bounded loss, never an inconsistent state. Default is
	// every-commit sync.
	Anchored bool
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
}

const (
	defaultUnitSize = 4096
	defaultMaxSize  = 1 << 40

	// blockSize is the write and serving granule
	// (REQ-format-block-cohort): every write the engine issues covers
	// only whole blocks composed of the issuing batch's bytes, and
	// free space serves in whole blocks — the assumed device/FS
	// atomicity granule of the primary platform. At UnitSize ==
	// blockSize the rule is vacuous.
	blockSize = 4096

	// metaBytes is the file's fixed head: two meta slots in DISTINCT
	// blocks (byte 0 and file.SlotBOffset), block-disjoint at every
	// unit size; unit ids below metaBytes/UnitSize are never
	// allocated.
	metaBytes = 2 * blockSize
)

// metaUnits is the reserved meta region's extent in unit ids.
func (p *Pager) metaUnits() node.UnitID { return node.UnitID(metaBytes / p.unitSize) }

// blockUnits is the block's extent in units — the serving alignment
// when the unit is finer than the block (1 when they coincide).
func (p *Pager) blockUnits() int { return blockSize / p.unitSize }

// Pager is one open database file. The zero value is not usable; Open
// constructs it. Not safe for concurrent mutation: the engine's write
// path is single-writer by design, and read snapshots arrive with the
// epoch machinery.
type Pager struct {
	f            VFS
	m            []byte // the read-only mapping, [0, MaxSize)
	unitSize     int
	unitExplicit bool // Options carried a nonzero UnitSize: a differing file refuses instead of being adopted
	maxSize      int64
	fileSize     int64 // current file length (covers committed pages)
	// liveFileSize mirrors fileSize atomically for snapshot readers:
	// a pinned Snap's own bound predates any later shrink, and a
	// CORRUPT page reference inside the shrunk-away gap must fail the
	// nil-guard, never dereference the mapping past EOF (SIGBUS).
	liveFileSize atomic.Int64

	meta file.Meta // the last durable commit's meta

	checksums bool
	// forceSlab is the window policy resolved for this pager (Options,
	// the vfs's allocation report; window.go); windowExtentMin the
	// window path's size knob.
	forceSlab       bool
	windowExtentMin uint64
	poisonRecycled  bool // Options: pool hits filled with 0xAA

	highWater node.UnitID // first unallocated page id
	frozen    node.UnitID // savepoint frontier for fresh pages: below it shadows, not mutates
	// The batch's open block tail (REQ-format-block-cohort, unit <
	// block only): whole-block acquisitions leave their last block's
	// unused units here; sub-block demands bump-allocate from it, and
	// flushBump retires any remainder so every acquired unit either
	// carries content or re-lists at commit.
	bumpFirst  node.UnitID
	bumpLeft   int
	bumpReused bool
	// flushedTail records the batch's own-acquisition retires (the
	// tails flushBump re-listed): with batchAllocs and the open tail
	// it completes the batch-owned unit set — the record the
	// block-cohort witness checks writes against.
	flushedTail []node.UnitID
	dirty       map[node.UnitID][]byte
	slab        [][]byte                 // dirty buffers of the open batch
	exempt      map[node.UnitID]struct{} // overflow followers: no trailing page digest
	extHeads    []node.UnitID            // overflow heads of the open batch
	retired     []node.UnitID            // pages the batch unreferenced (feeds the retired-page log)
	pool        [][]byte                 // recycled single-page buffers (contents undefined)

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
	// for a run's units, flushBump for a retiring block tail — from
	// the committer or a shard worker's acquisition under allocMu;
	// read at composeRPL after every worker has joined.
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
	gateValid   bool
	gateAnchor  uint64
	gatePins    []uint64
	pendingRPL  *rplUpdate
	quarantined atomic.Uint64 // read and reset off the write path
	reusedUnits uint64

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
	stagedShrink    int64
	stagedReleased  uint64
	pendingShrink   int64         // 0 = none; owed once a publish promoted it
	pendingReleased uint64        // units the owed release freed
	releasedUnits   atomic.Uint64 // read off the write path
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

	pageVerified verifiedSet // trailing page digests checked this open
	runVerified  verifiedSet // extent run digests checked this open, by head id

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
	anchor   uint64
	anchored bool
	hints    MapHints

	// lastSlot is the meta slot (0 or 1) holding the newest durable
	// state; the next slot write targets the other one.
	lastSlot int

	// allocMu guards the allocation state shards share (shard.go); the
	// serial write path never takes it.
	allocMu sync.Mutex

	leakMark int // the next commit's leak-pending disposition (MarkLeak, SettleLeak)
}

// ErrPageDigest reports a page whose stored digest does not match its
// bytes: corruption between commit and read.
var ErrPageDigest = fmt.Errorf("%w: page", node.ErrDigest)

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

// open is Open (fresh false) and Create (fresh true).
func open(path string, opt Options, fresh bool) (*Pager, error) {
	unitExplicit := opt.UnitSize != 0
	if opt.windowExtentMin == 0 {
		opt.windowExtentMin = windowExtentMin
	}
	if opt.UnitSize == 0 {
		opt.UnitSize = defaultUnitSize
	}
	if opt.UnitSize < 1024 || opt.UnitSize > 4096 || opt.UnitSize&(opt.UnitSize-1) != 0 {
		return nil, fmt.Errorf("pager: unit size %d not a power of two in [1 KiB, 4 KiB]", opt.UnitSize)
	}
	if opt.MaxSize == 0 {
		opt.MaxSize = defaultMaxSize
	}
	v := opt.VFS
	owned := false // a failed open closes only the handle it opened itself
	if v == nil {
		var osv *osVFS
		var err error
		if fresh {
			osv, err = CreateOSVFS(path)
		} else {
			osv, err = OpenOSVFS(path)
		}
		if err != nil {
			return nil, err
		}
		v, owned = osv, true
	}
	// A failed open returns no object, so it must release the handle
	// it opened itself — the caller has nothing to close — and a
	// failed creation removes the file it made (nothing is left at
	// the path for a later create to refuse). Unlinked before the
	// close, while the lock still holds the name.
	opened := false
	defer func() {
		if owned && !opened {
			if fresh {
				v.Remove()
			}
			v.Close()
		}
	}()
	size, err := v.Size()
	if err != nil {
		return nil, err
	}
	if fresh && size != 0 {
		return nil, fmt.Errorf("pager: create over a %d-byte file", size)
	}
	p := &Pager{
		f:               v,
		unitSize:        opt.UnitSize,
		unitExplicit:    unitExplicit,
		maxSize:         opt.MaxSize,
		fileSize:        size,
		checksums:       opt.Checksums,
		anchored:        opt.Anchored,
		forceSlab:       opt.Windows == WindowsOff || (opt.Windows == WindowsAuto && cowAllocation(v)),
		windowExtentMin: opt.windowExtentMin,
		poisonRecycled:  opt.poisonRecycled,
		hints:           opt.Hints,
		dirty:           map[node.UnitID][]byte{},
		exempt:          map[node.UnitID]struct{}{},
		sinceReused:     map[node.UnitID]struct{}{},
		winPages:        map[node.UnitID]struct{}{},
		allocSeqs:       map[node.UnitID]uint64{},
	}
	p.liveFileSize.Store(size)
	if fresh {
		p.initCreated()
	} else if err := p.recover(); err != nil {
		return nil, err
	}
	// The mapping must cover the frontier — the recovered one, or a
	// fresh file's meta region: a MaxSize below it could neither
	// serve reads (a page dereference would run past the mapping)
	// nor hints — REQ-core-recovery's yield-or-fail fails the open
	// cleanly, and a creation so refused leaves no file
	// (REQ-core-create, REQ-reclaim-space-edges).
	if need := int64(p.highWater) * int64(p.unitSize); need > p.maxSize {
		what := "recovered frontier"
		if fresh {
			what = "fresh file's meta region"
		}
		return nil, fmt.Errorf("%w: the %s of %d pages needs %d bytes, MaxSize %d", ErrMaxSize, what, p.highWater, need, p.maxSize)
	}
	if p.m, err = v.Map(p.maxSize); err != nil {
		return nil, err
	}
	p.applyOpenHints()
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

// initCreated adopts the empty state of a just-created file without
// writing a slot: the first Commit writes slot A (the alternation
// starts as if slot B were the last written), and only that commit
// makes the file a store — before it the file holds no valid slot,
// exactly what recover refuses, and the path names it only once the
// caller installs it. No truncation either: the
// first commit's grow sizes the file, and a 0-byte file reads as two
// zero slots.
func (p *Pager) initCreated() {
	m := file.Meta{
		Version:   file.FormatVersion,
		UnitSize:  uint32(p.unitSize),
		Seq:       0,
		HighWater: uint64(metaBytes / p.unitSize),
		Root:      0,
	}
	if p.checksums {
		m.Flags |= file.FlagChecksums
	}
	p.meta = m
	p.lastSlot = 1
	p.highWater = node.UnitID(m.HighWater)
}

// recover selects the newest valid meta slot and adopts its state.
// Both slot offsets are FIXED — slot A at byte 0, slot B at
// file.SlotBOffset — independent of the unit size, so recovery is two
// reads with no probe: nothing about the file must be known to find
// its slots, no data byte can ever be read as one (the meta region's
// first 8 KiB is never allocated), and the two slots are
// block-disjoint so a torn writeback of one block cannot reach the
// other.
func (p *Pager) recover() error {
	a := make([]byte, file.SlotSize)
	if err := p.readAt(a, 0); err != nil {
		return err
	}
	b := make([]byte, file.SlotSize)
	if err := p.readAt(b, file.SlotBOffset); err != nil {
		return err
	}
	m, slot, err := file.Recover(a, b)
	if err != nil {
		// No slot verifies under the current version. If a slot
		// CLASSIFIES as another version (magic + version fields alone —
		// its digest family is that version's, unknowable here), refuse
		// by name instead of misdiagnosing the file as torn
		// (REQ-format-version-gate). Refusal is the conclusion of failed
		// current-version recovery, never a pre-check: a slot torn in
		// its version bytes must not mask a valid sibling slot.
		magic := false
		for _, slot := range [][]byte{a, b} {
			if ver := file.ClassifyMeta(slot); ver != 0 && ver != file.FormatVersion {
				return fmt.Errorf("pager: unrecognized format version %d", ver)
			}
			// The magic alone, whatever the version field: a slot
			// whose version bytes rotted to zero is damage, not bytes
			// that were never a slot (REQ-format-file-head).
			if file.HasMagic(slot) {
				magic = true
			}
		}
		// One piece of evidence decides the kind: no slot carrying
		// the store's magic is a file that was never a store — the
		// structure's, whatever its size (an empty file included:
		// every byte past the file's end is zero-filled by readAt); a
		// slot carrying it but none verifying is the medium's — a
		// store at its path always holds a durable verifying slot
		// (its first commit before the install, then one slot per
		// commit with the sibling untouched) and a crash tears only
		// the slot being replaced, so no verifying slot means a
		// durable slot was changed. (An injected file may hold a
		// first commit torn before its slot; it reads as the medium's
		// too, the one answer the clause gives a magic-bearing slot.)
		kind := node.ErrStructure
		if magic {
			kind = node.ErrDigest
		}
		return fmt.Errorf("%w: %w", kind, err)
	}
	// Deliberate: when a valid current-version slot exists, an
	// other-version sibling is silently ignored — mixed-version state is
	// crashed-upgrade territory, owned by the upgrade protocol when one
	// is specced; recovery here answers only for whole current-version
	// files.
	if m.UnitSize < 1024 || m.UnitSize > 4096 || m.UnitSize&(m.UnitSize-1) != 0 {
		return fmt.Errorf("%w: file's unit size %d not a power of two in [1 KiB, 4 KiB]", node.ErrStructure, m.UnitSize)
	}
	if int(m.UnitSize) != p.unitSize {
		if p.unitExplicit {
			// An explicitly requested unit that differs from the
			// file's is a caller error — silently adopting would hand
			// back a database with different geometry than asked for.
			return fmt.Errorf("pager: unit size %d does not match the file's %d", p.unitSize, m.UnitSize)
		}
		p.unitSize = int(m.UnitSize)
	}
	p.meta = m
	p.lastSlot = slot
	p.highWater = node.UnitID(m.HighWater)
	p.checksums = m.Flags&file.FlagChecksums != 0
	// The adopted slot is written back and barriered before anything
	// is served over it: the page cache may hold a slot the platter
	// never received — its barrier failed and dropped it, and the
	// process that saw the failure is gone — and a recovery point the
	// engine has not itself made durable is no recovery point (a later
	// commit would overwrite the sibling slot, the only durable one).
	adopted, off := a, int64(0)
	if slot == 1 {
		adopted, off = b, file.SlotBOffset
	}
	if err := p.pwrite(adopted, off); err != nil {
		return fmt.Errorf("pager: adopted slot write-back: %w", err)
	}
	if err := p.sync(); err != nil {
		return fmt.Errorf("pager: adopted slot barrier: %w", err)
	}
	return nil
}

// readAt reads into b at off through the file (the mapping may not exist
// yet during recovery).
func (p *Pager) readAt(b []byte, off int64) error {
	if off+int64(len(b)) > p.fileSize {
		for i := range b {
			b[i] = 0
		}
		return nil
	}
	// Recovery-time reads go through a temporary mapping-free path: the
	// VFS seam has no Pread — recovery happens before Map, so use a
	// short-lived map of the head.
	m, err := p.f.Map(off + int64(len(b)))
	if err != nil {
		return err
	}
	copy(b, m[off:])
	return p.f.Unmap(m)
}

// UnitSize reports the database's allocation unit in bytes.
func (p *Pager) UnitSize() int { return p.unitSize }

// Meta returns the last durable commit's meta.
func (p *Pager) Meta() file.Meta { return p.meta }

// Root returns the last committed root page (0 = empty database).
func (p *Pager) Root() node.UnitID { return node.UnitID(p.meta.Root) }

// Checksums reports whether page digests are enabled for this file.
func (p *Pager) Checksums() bool { return p.checksums }

// Verify checks a committed frame's digest, once per committed frame
// version per open — the provider owns the dedup; callers just call. A
// no-op when checksums are disabled or the page is in the open batch
// (its digest is written at commit, and commit marks it verified: the
// bytes hashed are the bytes written).
func (p *Pager) Verify(first node.UnitID, n int) error {
	if !p.checksums || p.pageVerified.has(first) {
		return nil
	}
	if _, ok := p.dirty[first]; ok {
		return nil
	}
	b := p.Run(first, n)
	if b == nil {
		return errUnreadable("verify", first, n)
	}
	if err := digestOf(first, b); err != nil {
		return err
	}
	p.pageVerified.set(first)
	return nil
}

// RunVerified reports whether head's extent run digest was already
// checked this open; MarkRunVerified records a successful check. The
// hashing itself lives with the extent reader (the run layout is the
// tree tier's); the provider only owns the once-per-version dedup.
func (p *Pager) RunVerified(head node.UnitID) bool { return p.runVerified.has(head) }

// MarkRunVerified records a successful extent-run digest check.
func (p *Pager) MarkRunVerified(head node.UnitID) { p.runVerified.set(head) }

// Unit returns unit id's bytes. Committed units are borrowed slices of
// the mapping, valid while the state referencing them stays pinned or
// current — a unit retired below the reclaim floor may be rewritten,
// so readers hold a pinned Snap for as long as they dereference.
// Units allocated in the open write batch return their slab buffers,
// so the writer reads its own uncommitted pages. Out-of-range ids —
// beyond the allocation frontier, or the meta head — return nil:
// corrupt references yield an error path, never a fault.
func (p *Pager) Unit(id node.UnitID) []byte {
	if b, ok := p.dirty[id]; ok {
		return b
	}
	if id < p.metaUnits() || id >= p.highWater {
		return nil
	}
	off := int64(id) * int64(p.unitSize)
	if off+int64(p.unitSize) > p.fileSize {
		return nil
	}
	return p.m[off : off+int64(p.unitSize)]
}

// batchAlloc is one allocation of the open batch: a run of n pages at
// first — fresh (high-water) or reused (pulled from the retired-page
// log through the free pool), slab-backed or under a write window.
type batchAlloc struct {
	first  node.UnitID
	n      int
	frame  int  // units per digest frame: node runs carry one trailing digest per frame; 1 = per-unit (extents, raw runs)
	window bool // buffer is mapping memory under a write window
	open   bool // window still writable (closeWindows clears)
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
	return id, false
}

// roundUpBlocks rounds an n-unit demand up to whole blocks — the
// acquisition granule under the block-cohort rule (identity at
// unit == block).
func (p *Pager) roundUpBlocks(n int) int {
	bu := p.blockUnits()
	return (n + bu - 1) / bu * bu
}

// alignUpID rounds a unit id up to the next block boundary — the
// serving/release alignment under the block-cohort rule (identity at
// unit == block).
func (p *Pager) alignUpID(id node.UnitID) node.UnitID {
	bu := node.UnitID(p.blockUnits())
	return (id + bu - 1) / bu * bu
}

// allocUnits reserves an n-unit run under the block-cohort rule and
// is the ONE point the serial and shard paths mint (and count) a
// reuse verdict: reusedUnits advances here, once per served run at
// its verdict — never at the consuming sites — so a future path
// crossing the serial/shard seam cannot double- or under-count. The
// window path mints its own verdict (AllocWindowFrames bypasses this
// on purpose: mapping buffers) and counts there.
func (p *Pager) allocUnits(n int) (node.UnitID, bool) {
	id, reused := p.cohortAlloc(n)
	if reused {
		p.reusedUnits += uint64(n)
	}
	return id, reused
}

// cohortAlloc places an n-unit run under the block-cohort rule: at
// unit == block it is a direct placement; below it, sub-block runs
// pack into the batch's open block tail, acquisitions round up to
// whole blocks, and the last block's remainder becomes the new tail.
// The result's alignment: every acquisition starts on a block
// boundary (aligned serving plus the block-aligned frontier), and
// bump-served runs sit inside a block the batch owns whole.
func (p *Pager) cohortAlloc(n int) (node.UnitID, bool) {
	bu := p.blockUnits()
	if bu == 1 {
		return p.place(n)
	}
	if n <= p.bumpLeft {
		id := p.bumpFirst
		p.bumpFirst += node.UnitID(n)
		p.bumpLeft -= n
		return id, p.bumpReused
	}
	// A fresh acquisition abandons the old tail (one contiguous run
	// cannot span two regions); the tail re-lists as a batch-scoped
	// retire, exactly like an unused remainder at commit.
	p.flushBump()
	whole := p.roundUpBlocks(n)
	id, reused := p.place(whole)
	if rem := whole - n; rem > 0 {
		p.bumpFirst, p.bumpLeft, p.bumpReused = id+node.UnitID(n), rem, reused
	}
	return id, reused
}

// flushBump retires the batch's open block tail: acquired from free
// space, unused by any run. Batch-scoped like any retire — the units
// re-list at commit and roll back with the batch.
func (p *Pager) flushBump() {
	// The flushed units' fate is decided here: retiring, allocated at
	// this batch's publish seq (tails never outlive their batch).
	p.recordAlloc(p.bumpFirst, p.bumpLeft)
	for i := 0; i < p.bumpLeft; i++ {
		id := p.bumpFirst + node.UnitID(i)
		p.retired = append(p.retired, id)
		p.flushedTail = append(p.flushedTail, id)
	}
	p.bumpLeft = 0
}

// recordAlloc records n units' allocation at the batch's publish seq
// for the interval rule (REQ-reclaim-alloc-tracking); reuse is
// rebirth, so a reused unit's interval starts here too. One writer
// per unit, at the single point its fate is decided: a run's units
// where the run registers (serial register, shard Fold), a retiring
// block tail at its flush. Units a rollback discards before
// publication carry no record — a rollback or abort deletes any the
// batch wrote — and list with AllocSeq 0, the spec's conservative
// unknown for allocations no state ever referenced.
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
	return id, p.register(id, n, 1, false, nil)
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
func (p *Pager) register(id node.UnitID, n, frame int, reused bool, buf []byte) []byte {
	window := buf != nil // mapping memory: nothing to allocate or recycle
	if !window && n == 1 && len(p.pool) > 0 {
		// Recycled buffer, contents undefined — every page initializer
		// (Build, Shadow's copy) overwrites the full page.
		buf = p.pool[len(p.pool)-1]
		p.pool = p.pool[:len(p.pool)-1]
		if p.poisonRecycled {
			// Tests observe the contents-undefined contract instead of
			// meeting zeros by scheduling luck.
			for i := range buf {
				buf[i] = 0xAA
			}
		}
	} else if !window {
		buf = make([]byte, n*p.unitSize)
	}
	for i := 0; i < n; i++ {
		pid := id + node.UnitID(i)
		// The three-index cap clamp makes every dirty slice's capacity
		// end exactly at its run's end: Run's O(1) batch-local read
		// extends a unit's slice to any in-run length through cap, and
		// the clamp is what keeps a window slice (mapping memory) from
		// extending past the run into foreign bytes.
		p.dirty[pid] = buf[i*p.unitSize : (i+1)*p.unitSize : n*p.unitSize]
		// A reallocated id is a new page version: its verified state
		// must not carry over. Commit re-marks every batch page it
		// writes (bytes hashed are bytes written), so these clears are
		// defense in depth for abort paths, not the primary guard.
		p.pageVerified.clear(pid)
		p.runVerified.clear(pid)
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
	pages := node.ExtentRunUnits(p.unitSize, contentLen)
	id, buf, windowed := node.UnitID(0), []byte(nil), false
	if contentLen >= p.windowExtentMin {
		id, buf, windowed = p.AllocWindowRun(pages)
	}
	if !windowed {
		id, buf = p.AllocRun(pages)
	}
	for i := 1; i < pages; i++ {
		p.exempt[id+node.UnitID(i)] = struct{}{}
	}
	p.extHeads = append(p.extHeads, id)
	return id, buf[:p.unitSize], buf[p.unitSize:]
}

// Run returns n consecutive units starting at first as one contiguous
// borrowed slice. Batch-local runs resolve through the dirty slice's
// capacity — register clamps every unit's slice cap at its run's end,
// so extending first's slice to n units is O(1) and cannot cross into
// another run's buffer (first may sit anywhere inside an allocated
// run); committed runs are mapping slices. nil when the run is not
// readable.
func (p *Pager) Run(first node.UnitID, n int) []byte {
	if b, ok := p.dirty[first]; ok {
		// n is bounded by the buffer before it is multiplied: a count
		// a rotten length names can wrap the product to zero.
		if n > 0 && n <= cap(b) && n*p.unitSize <= cap(b) {
			return b[:n*p.unitSize]
		}
		return nil
	}
	if first < p.metaUnits() || first+node.UnitID(n) > p.highWater {
		return nil
	}
	off := int64(first) * int64(p.unitSize)
	end := off + int64(n)*int64(p.unitSize)
	if end > p.fileSize {
		return nil
	}
	// Capacity-capped: a reslice past the run's end panics instead of
	// reading the neighbouring frame — the tree's decoders bound every
	// read to the page they hold, and the cap makes a missed bound
	// loud rather than silent.
	return p.m[off:end:end]
}

// digestOf checks a digest-bearing frame's trailing digest over the
// bytes given — the one hash check every verifier and judge shares.
func digestOf(first node.UnitID, b []byte) error {
	if xxh3.Hash(b[:len(b)-8]) != le.Uint64(b[len(b)-8:]) {
		return fmt.Errorf("%w: frame %d", ErrPageDigest, first)
	}
	return nil
}

// Judge checks frame id's digest over the bytes given — a batch's
// private copy of the frame, or the frame itself — caches
// notwithstanding: a walk whose outcome retires, relocates or shadows
// pages trusts no page name it read from a frame it has not judged
// since the medium could have changed it. Nil when checksums are off
// or the batch owns the frame (its bytes are the batch's own, their
// digest written at commit). A match marks the frame verified, as
// Verify's would: the bytes judged were the frame's when the copy
// was taken, so a judged path hashes a cold frame once.
func (p *Pager) Judge(id node.UnitID, b []byte) error {
	if !p.checksums {
		return nil
	}
	if _, ok := p.dirty[id]; ok {
		return nil
	}
	if err := digestOf(id, b); err != nil {
		return err
	}
	p.pageVerified.set(id)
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
	b, ok := p.dirty[id]
	if !ok || n*p.unitSize > cap(b) {
		return nil
	}
	// Frame eligibility rides the head unit: a frame is allocated
	// atomically, so its units share one position relative to every
	// savepoint.
	if id >= p.frozen {
		return b[:n*p.unitSize]
	}
	if _, ok := p.sinceReused[id]; ok {
		return b[:n*p.unitSize]
	}
	return nil
}

// Retire hands over pages the new state no longer references; the
// commit lists them in the retired-page log under its seq.
func (p *Pager) Retire(ids ...node.UnitID) {
	p.retired = append(p.retired, ids...)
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
	bumpFirst  node.UnitID
	bumpLeft   int
	bumpReused bool
	flushedLen int
}

// Save opens a savepoint: pages allocated before it freeze (mutating
// them now shadows), so rolling back is dropping every allocation after
// it. The free pool and the log-consumption cursor are captured by
// value: a rollback un-pulls what the rolled-back work pulled.
func (p *Pager) Save() Savepoint {
	sp := Savepoint{
		hw: p.highWater, slabLen: len(p.slab), retLen: len(p.retired),
		extLen: len(p.extHeads), allocLen: len(p.batchAllocs),
		curSeg: p.cursorSeg, curEnt: p.cursorEnt,
		// The pool is captured RAW — slice plus invariant metadata,
		// restored verbatim. Normalizing here re-ran the full O(pool)
		// pass once per update (the serial group-commit loop Saves per
		// update, and each intervening serve re-dirties), the very
		// cost the lazy serving invariant exists to kill; a raw copy
		// is exact because the metadata travels with it.
		pool:   append([]freeRun(nil), p.freePool...),
		poolLo: p.poolLo, poolSorted: p.poolSorted,
		poolDirtyN: p.poolDirtyN, poolDeadN: p.poolDeadN,
		poolMaxRun: p.poolMaxRun,
		frozen:     p.frozen,
		blockedLen: len(p.blocked), blockedUse: p.blockedUsed,
		// pendingMk is append-only within a batch, so a length capture
		// is exact — no by-value copy needed (contrast packed below).
		mkLen: len(p.pendingMk),
		// By value, like pool: strikes only DROP entries, so within a
		// batch len(p.packed) can fall below any recorded watermark —
		// a length-based truncation would re-extend over the
		// compacted array, resurrecting stale duplicates.
		packed: append([]node.UnitRange(nil), p.packed...),
		// The open block tail rolls back with the batch: its units came
		// from the captured pool/cursor/frontier state, which the
		// rollback restores.
		bumpFirst: p.bumpFirst, bumpLeft: p.bumpLeft, bumpReused: p.bumpReused,
		flushedLen: len(p.flushedTail),
	}
	p.frozen = p.highWater
	clear(p.sinceReused)
	return sp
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
		if len(b) == p.unitSize {
			p.pool = append(p.pool, b)
		}
	}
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
	p.freePool = append(p.freePool[:0:0], sp.pool...)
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
	p.packed = sp.packed
	p.highWater = sp.hw
	p.frozen = sp.frozen
	p.bumpFirst, p.bumpLeft, p.bumpReused = sp.bumpFirst, sp.bumpLeft, sp.bumpReused
	// Un-flushed tail units return to the open tail, whose fate is
	// undecided again — their flush-time records go with them.
	for _, id := range p.flushedTail[sp.flushedLen:] {
		delete(p.allocSeqs, id)
	}
	p.flushedTail = p.flushedTail[:sp.flushedLen]
}

// errUnreadable is every verifier's and shadower's answer to a frame
// outside the readable extent: the reference that named it is the
// structure's fault.
func errUnreadable(what string, first node.UnitID, n int) error {
	return fmt.Errorf("%w: %s of unreadable frame %d+%d", node.ErrStructure, what, first, n)
}

// Shadow allocates a fresh n-unit frame and copies frame id's current
// bytes into its writable buffer: the copy-on-write primitive — a
// mutation writes its result into freshly allocated frames and every
// committed state remains intact. The source may be a committed frame
// or an open-batch frame; the caller re-points its parent, and retiring
// the source belongs to the reclamation machinery. An unreadable source
// errors, never faults.
func (p *Pager) Shadow(id node.UnitID, n int) (node.UnitID, []byte, error) {
	src := p.Run(id, n)
	if src == nil {
		return 0, nil, errUnreadable("shadow", id, n)
	}
	nid, buf := p.AllocFrames(1, n)
	copy(buf, src)
	return nid, buf, nil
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
	// The open block tail re-lists before the RPL composes: every
	// acquired unit either carries content or retires in this commit.
	p.flushBump()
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
	if p.pendingRPL == nil {
		// Composed once per batch, before the grow (segments raise the
		// frontier) and memoized: a retried Commit must reuse the same
		// segments, not allocate another set. The memo assumes retry
		// without further mutation — the caller's contract.
		u := p.composeRPL(p.meta.Seq + 1)
		p.pendingRPL = &u
	}
	need := int64(p.highWater) * int64(p.unitSize)
	if need > p.maxSize {
		return fmt.Errorf("%w: the batch's frontier %d, MaxSize %d", ErrMaxSize, need, p.maxSize)
	}
	if need > p.fileSize {
		// The grow is sparse: it allocates no blocks, so a full disk
		// does not refuse here. Space failures surface where the
		// filesystem allocates — a slab write below, or on
		// delayed-allocation filesystems the data barrier (a window
		// whose fallocate is refused has already fallen back to slab
		// buffers) — and the batch aborts whole as ErrNoSpace
		// (REQ-reclaim-space-edges, REQ-batch-failure-isolation).
		if err := p.f.Truncate(need); err != nil {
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
	p.stampFrames()
	// Ordered writeback: deterministic I/O schedules make crash-sweep
	// failures replayable (map iteration order would vary the torn page
	// per schedule index run to run).
	ids := make([]node.UnitID, 0, len(p.dirty))
	for id := range p.dirty {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	if bu := p.blockUnits(); bu > 1 {
		// Sub-block units: each block is written ONCE, composed
		// (REQ-format-block-cohort) — the batch owns every byte of a
		// written block, so absent units (flushed tails) fill as
		// zeros, and the physical numerator counts whole blocks.
		// Window units never share a block with slab units (window
		// runs are whole OS-page-aligned blocks), so a window block
		// skips wholesale exactly as its units did before.
		block := make([]byte, blockSize)
		for i := 0; i < len(ids); {
			blk := ids[i] / node.UnitID(bu)
			if _, w := p.winPages[ids[i]]; w {
				for i < len(ids) && ids[i]/node.UnitID(bu) == blk {
					i++
				}
				continue
			}
			clear(block)
			for i < len(ids) && ids[i]/node.UnitID(bu) == blk {
				id := ids[i]
				copy(block[int(id%node.UnitID(bu))*p.unitSize:], p.dirty[id])
				i++
			}
			if err := p.pwrite(block, int64(blk)*blockSize); err != nil {
				return err
			}
			p.writtenBytes.Add(blockSize)
		}
	} else {
		for _, id := range ids {
			if _, w := p.winPages[id]; w {
				// Window pages are already in the page cache through the
				// mapping, and closeWindows stamps their digests while the
				// window is writable; stamping here on a retried commit
				// would write into protected memory. (The bytes still hit
				// the file through the mapping — counted once per publish
				// in finishPublish, so a commit retry cannot double-count.)
				continue
			}
			b := p.dirty[id]
			if err := p.pwrite(b, int64(id)*int64(p.unitSize)); err != nil {
				return err
			}
			p.writtenBytes.Add(uint64(len(b)))
		}
	}
	// Windows close — digests stamped, protection back to read-only —
	// before the data barrier and before either publication path below:
	// the barrier must cover final bytes, and nothing publishable stays
	// writable through the map.
	if err := p.closeWindows(0, true); err != nil {
		return err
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
	u := p.pendingRPL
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
	// The frontier stays block-aligned (REQ-format-block-cohort):
	// releasing less is always safe. Identity at unit == block; the
	// re-check below fires only when alignment consumed the release.
	w = p.alignUpID(w)
	if w >= p.highWater {
		return
	}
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
	p.stagedShrink = int64(w) * int64(p.unitSize)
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
	if p.pendingShrink >= p.fileSize || p.pendingShrink < int64(p.highWater)*int64(p.unitSize) {
		p.pendingShrink = 0
		return
	}
	// Snapshot gate: a pinned snapshot whose window predates the
	// release could turn a CORRUPT reference into the gap into a
	// mapping fault mid-read (its valid references all sit below the
	// target by the reclaim-floor argument, but the corrupt-reference
	// contract is an error, never a fault). Defer the owed truncation
	// until no such pin remains — retried at every slot-writing
	// moment; the live-size clamp in Snap reads stays as the belt.
	p.snapsMu.Lock()
	p.drainSnapsLocked()
	deferShrink := false
	for _, sn := range p.snaps {
		if sn.Refs() > 0 && sn.fileSize > p.pendingShrink {
			deferShrink = true
			break
		}
	}
	p.snapsMu.Unlock()
	if deferShrink {
		return
	}
	if err := p.f.Truncate(p.pendingShrink); err == nil {
		p.fileSize = p.pendingShrink
		p.liveFileSize.Store(p.pendingShrink)
	}
	p.pendingShrink = 0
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
	for lo := first; lo < hi; {
		s, e := p.maintServable(lo, hi)
		if s >= e {
			return
		}
		next := e
		// Block-cohort serving: only block-aligned starts are
		// servable (REQ-format-block-cohort), judged here so every
		// consumer — fit, capacity window, targeted judge — agrees
		// with the placement. Identity at unit == block.
		s = p.alignUpID(s)
		if s < e {
			if !f(s, e) {
				return
			}
		}
		lo = next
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
	// Every caller's demand is already whole blocks: allocUnits
	// rounds placements, maintNeed rounds the maintenance judges, and
	// the window guard admits only block multiples — the rounding is
	// single-homed there, never re-done here.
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

func (p *Pager) MaintCanAlloc(n, extra int) bool {
	// Bound-aware demand pull: eligibility is judged on the
	// below-bound window, so pulling must be too — a pull target
	// satisfied by an above-bound run while below-bound space sits
	// deeper in the log would report a false "cannot" and stall the
	// item. Pulled-but-unused runs re-enter the log as the commit's
	// re-retired remainder, floor-eligible again by the next step —
	// and when a starved step ends up publishing nothing, its abort
	// un-pulls everything, so the worst-case whole-log pull costs no
	// re-retirement, no segment rewrite, and no fsync.
	for {
		run, total := p.maintWindow(n)
		if run && total >= p.maintNeed(n, extra) {
			return true
		}
		if p.pullOne() != pulled {
			return false
		}
	}
}

// maintNeed converts an (item, extra) demand to the block-honest unit
// need: the item's run rounds to whole blocks like every placement,
// and each extra unit is an INDEPENDENT allocation (an ancestor
// shadow) that worst-cases to its own block. Identity at unit ==
// block — the judge and the placer share one arithmetic.
func (p *Pager) maintNeed(n, extra int) int {
	return p.roundUpBlocks(n) + extra*p.blockUnits()
}

// MaintCanAllocPooled is MaintCanAlloc against ALREADY-POOLED space
// only — it never pulls the log. The escalated over-budget item's
// placement check (REQ-maint-compact): a per-step log-draining probe
// for a permanently unplaceable item would re-list the whole backlog
// every step forever; the ordinary drain cadence is what surfaces
// the log into the pool.
func (p *Pager) MaintCanAllocPooled(n, extra int) bool {
	run, total := p.maintWindow(n)
	return run && total >= p.maintNeed(n, extra)
}

// maintWindow reports the pool's below-bound servable window: whether
// a contiguous below-bound run of at least n units exists, and the
// total below-bound servable unit count.
func (p *Pager) maintWindow(n int) (run bool, total int) {
	bu := p.blockUnits()
	for _, r := range p.poolRuns() {
		if r.n == 0 {
			continue
		}
		// The shared servable-subrange walk under the frontier clamp
		// every judge and placer runs, so the pre-flight agrees with
		// the take: a run starting inside an interior bar still counts
		// its unbarred remainder, nothing at or above the frontier
		// counts, and the capacity is placement-honest — at sub-block
		// units only whole blocks serve (the enumerator already
		// aligned s up), so the countable width floors to whole
		// blocks, and a floored width answering the RAW demand is
		// exact (w is a block multiple, so w >= n iff w >= the rounded
		// demand); the judge agrees with allocUnits, the placer.
		p.servableSubranges(r.first, r.n, func(s, e node.UnitID) bool {
			w := int(e-s) / bu * bu
			total += w
			if w >= n {
				run = true
			}
			return true
		})
	}
	return run, total
}

// RPLUnits reports retired-page-log storage composed this open, in
// UNITS (a segment costs one whole 4 KiB run: blockUnits per segment)
// — physical page writes attributed to no tree (the dominant
// non-tree term of the write-attribution residual; scales with
// retirement churn).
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

// ReleaseOwed reports release state awaiting a slot-writing moment —
// an owed shrink, or staged state an in-flight commit would promote.
func (p *Pager) ReleaseOwed() bool {
	return p.pendingShrink != 0 || p.stagedShrink != 0
}

// ArmRelease asks the next slot-writing moment (this commit in
// every-commit sync; the next checkpoint in anchored sync) to lower
// the frontier over the pool-held tail and shrink the file.
func (p *Pager) ArmRelease() { p.releaseArmed = true }

// ReleasedUnits reports units released by frontier lowering this open.
func (p *Pager) ReleasedUnits() uint64 { return p.releasedUnits.Load() }

// MaintStates returns the metas of every acquirable state: the
// current published state, the anchor (recovery's landing), and every
// pinned snapshot — the sweep's reachability sources. Write-path
// callers only.
func (p *Pager) MaintStates() []file.Meta {
	p.snapsMu.Lock()
	defer p.snapsMu.Unlock()
	p.drainSnapsLocked()
	out := make([]file.Meta, 0, 2+len(p.snaps))
	out = append(out, p.meta, p.anchorMeta)
	for _, s := range p.snaps {
		out = append(out, s.meta)
	}
	return out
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
// segment (a whole blockUnits-long run — head-only marking would read
// a sub-block segment's tail units as leaked, REQ-maint-sweep's
// RPL-segment clause), every listed run at or after the consumption
// cursor, and the batch-local pulled state (accounted pages, not
// leaks). Write-path callers only.
func (p *Pager) RPLReach(listed func(first node.UnitID, count int)) {
	for _, seg := range p.rpl {
		listed(seg.id, p.blockUnits())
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

// MaxUnits is the mapping bound in units: MaxSize over the unit size,
// rounded down — the bound the allocation frontier obeys
// (REQ-reclaim-backlog).
func (p *Pager) MaxUnits() uint64 { return uint64(p.maxSize / int64(p.unitSize)) }

// MetaUnitCount is the reserved meta region's extent in unit ids.
func (p *Pager) MetaUnitCount() node.UnitID { return p.metaUnits() }

// ResetQuarantined clears the surfaced quarantine count — the sweep's
// completion, having re-entered the leaked pages.
func (p *Pager) ResetQuarantined() { p.quarantined.Store(0) }

// stampFrame writes a frame's trailing digest: the last 8 bytes hold
// XXH3-64 over everything before them; the node layouts reserve them
// at the frame's tail, whatever the frame's unit count.
func stampFrame(fb []byte) {
	le.PutUint64(fb[len(fb)-8:], xxh3.Hash(fb[:len(fb)-8]))
}

// stampFrames writes the batch's trailing digests at each allocation's
// declared frame granule. Window allocations are skipped — closeWindows
// stamps them while their mapping is still writable. An exempt frame
// head (overflow followers, RPL segment units — always frame 1) carries
// content in its trailing bytes and is skipped.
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
			stampFrame(p.dirty[head][:a.frame*p.unitSize])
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
	p.flushedTail = p.flushedTail[:0]
	if p.stagedShrink != 0 {
		p.pendingShrink = p.stagedShrink
		p.pendingReleased += p.stagedReleased
		p.stagedShrink, p.stagedReleased = 0, 0
	}
	if p.checksums {
		// Exempt followers get marked too — harmless (nothing calls
		// Verify on a follower; the mark only rides that
		// invariant).
		for id := range p.dirty {
			p.pageVerified.set(id)
		}
		for _, h := range p.extHeads {
			p.runVerified.set(h)
		}
	}
	// Window pages' bytes hit the file through the mapping, not
	// Pwrite: counted here, once per successful publish.
	p.writtenBytes.Add(uint64(len(p.winPages)) * uint64(p.unitSize))
	p.listedUnits.Store(p.sumListed())
	p.recycle()
}

// writeSlot writes m to the alternating meta slot and barriers it.
// Alternation is by last-written slot, never Seq parity: the target is
// the slot holding the older durable state, so a torn write can only
// damage that one. A retry after a failed slot write re-targets the
// same (already sacrificed) slot — lastSlot advances only on success.
func (p *Pager) writeSlot(m file.Meta) error {
	buf := make([]byte, file.SlotSize)
	file.EncodeMeta(buf, m)
	slotOff := int64(1-p.lastSlot) * file.SlotBOffset
	if err := p.pwrite(buf, slotOff); err != nil {
		return err
	}
	p.writtenBytes.Add(uint64(len(buf)))
	if err := p.sync(); err != nil {
		return err
	}
	p.lastSlot = 1 - p.lastSlot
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
var ErrFaulted = errors.New("pager: barrier failed; reopen to recover the newest durable anchor")

// The space edges (REQ-reclaim-space-edges): ErrNoSpace wraps the
// disk's refusal to allocate — surfaced where the filesystem
// allocates, a slab write or the data barrier at the batch's commit
// (the window path falls back to slab buffers when its allocation is
// refused), the slots and their barrier at creation and recovery;
// ErrMaxSize is the mapping bound's refusal, the batch's at commit
// and the open's as a configuration refusal. Neither is a corruption
// verdict, and neither latches, except a refusal met by the slot
// write or its barrier, which the fault latch wraps.
var (
	ErrNoSpace = errors.New("pager: no space")
	ErrMaxSize = errors.New("pager: allocation frontier beyond MaxSize")
)

// classSpace names the disk's refusal to allocate under ErrNoSpace;
// any other write failure passes as it is, and one already named
// passes unchanged.
func classSpace(err error) error {
	if err == nil || errors.Is(err, ErrNoSpace) {
		return err
	}
	if errors.Is(err, syscall.ENOSPC) {
		return fmt.Errorf("%w: %w", ErrNoSpace, err)
	}
	return err
}

// pwrite and sync are the pager's write and barrier over its own
// file, and pwriteTo and syncOf the classing seam beneath them: a
// lint keeps every write and barrier in the package on the seam,
// which names the disk's refusal under ErrNoSpace at this one place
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
var ErrLocked = errors.New("pager: store file is open elsewhere")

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

// recycle reclaims the batch's single-page buffers for reuse and drops
// the batch state.
func (p *Pager) recycle() {
	for _, b := range p.slab {
		if len(b) == p.unitSize {
			p.pool = append(p.pool, b)
		}
	}
	p.dirty = map[node.UnitID][]byte{}

	p.exempt = map[node.UnitID]struct{}{}
	p.extHeads = nil
	p.retired = nil
	p.slab = nil
	p.batchAllocs = nil
	clear(p.sinceReused)
	clear(p.winPages)
	p.pendingRPL = nil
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

func (p *Pager) Abort() {
	p.leakMark = leakMarkKeep
	// Best-effort: a failed protect-back leaves an unreferenced window
	// writable until the next commit's close; the abort itself cannot
	// fail for it.
	p.closeWindows(0, false)
	p.highWater = node.UnitID(p.meta.HighWater)
	p.poolReset()
	// The aborted batch's alloc records go with it: nothing it
	// allocated publishes, so nothing it recorded may outlive it
	// (REQ-reclaim-alloc-tracking) — un-pulled listed entries keep
	// the alloc seqs of their own prior lives.
	for _, a := range p.batchAllocs {
		for i := 0; i < a.n; i++ {
			delete(p.allocSeqs, a.first+node.UnitID(i))
		}
	}
	for _, id := range p.flushedTail {
		delete(p.allocSeqs, id)
	}
	p.bumpLeft = 0
	p.flushedTail = p.flushedTail[:0]
	p.blocked = nil
	p.blockedUsed = 0
	// The batch's takes retract whole: the chain is unchanged, the
	// targets are still listed, and their durable markers were never
	// adopted (REQ-reclaim-targeted's batch-abort discard).
	for _, k := range p.pendingMk {
		delete(p.consumedMk, k)
	}
	p.pendingMk = p.pendingMk[:0]
	p.scanValid = false
	// The ledger is batch-scoped like every other maintenance intent:
	// a failed batch's marks and strikes both roll back.
	p.packed = append(p.packed[:0:0], p.packedStable...)
	// Only the failed batch's own staged release rolls back; an owed
	// (published) release survives — a checkpoint-only batch aborts
	// by design on its way to the pager checkpoint that applies it.
	// The ARM does not: the commit consumed it before it failed, so a
	// refused commit costs the release one step — the loop re-arms
	// every step (REQ-maint-release's probe), an explicit caller
	// re-arms with its next step.
	p.stagedShrink, p.stagedReleased = 0, 0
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
	return firstErr
}
