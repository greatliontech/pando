package tree

import (
	"bytes"
	"errors"
	"fmt"
	"sync/atomic"

	"github.com/greatliontech/pando/internal/node"
)

// Error is an immutable tree-tier sentinel error for non-corruption refusals.
type Error string

func (e Error) Error() string { return string(e) }

// ErrCorrupt tags every structural-corruption error the tree surfaces:
// unreadable page ids, foreign type bytes, extent cross-check failures.
// Corrupt input yields an error, never a fault.
const ErrCorrupt = node.ErrStructure

// ErrReadOnly reports a mutation attempted through a read view. The
// public surface refuses a read-only transaction's writes before any
// tree is reached; this guard is the belt beneath that gate — a
// handle built as a reader refuses every mutating entry point
// (writable), whoever calls it — and a worker group's scoped
// transaction relies on it: its registry is built as a reader
// because every registry mutation there becomes an intent for the
// leader, so a mutation that escaped the intent path fails loudly
// here instead of landing under a worker root that is never
// published.
const ErrReadOnly Error = "tree: read-only view"

// writable is the one read-only guard: nil on a handle built as a
// writer, ErrReadOnly on a reader. Every entry point that writes
// pages — Put, Delete, DeleteRange, Load, Drop, the relocation walk —
// asks it first, so the guarded set is the set of callers of this
// one function, and asks it before anything else — the poison gate
// included, so a reader's refusal reads the same whatever state the
// handle carries. Touch and SetRoot are in-memory bookkeeping that
// writes no page and stay outside it on purpose.
func (t *Tree) writable() error {
	if t.w == nil {
		return ErrReadOnly
	}
	return nil
}

// ErrPoisoned reports an operation on a tree whose write state is
// abort-only: an earlier mutating operation failed mid-flight and the
// only sound continuation is rolling the batch back.
const ErrPoisoned Error = "tree: write state poisoned, abort-only"

// maxDepth bounds descent so a pointer cycle in corrupt input terminates
// as an error. A tree of this depth cannot arise: fanout is at least two
// at every level.
const maxDepth = 64

// Tree is one open tree bound to one transaction: its configuration and
// layouts, the current root, and the page seam the transaction supplies.
// Not safe for concurrent use; a write transaction's trees share its
// single writer.
type Tree struct {
	cfg    node.Config
	leaf   Leaf
	branch Branch
	root   node.UnitID
	r      PageReader
	w      PageWriter // nil in a read view
	// units, when set, accumulates the units this tree produces
	// (shadow copies, fresh allocations, extent runs) — the per-tree
	// write-attribution counter set. Counted at allocation, so it is
	// an upper bound on durably written units: a savepoint rollback
	// or abort discards allocations already counted. Reset clears it —
	// tree objects are pooled, and a stale counter would attribute
	// one tree's units to another.
	units *UnitCounters

	// runUnits is the node frame's length in 4 KiB allocation units
	// (PageSize / node.UnitSize). Every node allocation, read, shadow,
	// and retire covers a whole frame; extent runs stay unit-granular.
	runUnits int

	inlineT int // effective inline threshold T

	// poisoned marks the tree abort-only: a mutating operation errored
	// mid-flight, so the batch may hold half-applied state (a replaced
	// entry already removed, extents already retired, a splice done
	// under a parked comparator error). Every operation refuses until a
	// rollback rewinds the state; committing a poisoned tree would make
	// the residue durable.
	poisoned error

	sc           node.Scratch
	kb           []byte           // key-reconstruction buffer for searches
	path         []level          // write-descent scratch
	sc2kids      []node.UnitID    // bounds-recompute scratch
	chainScratch []node.ChainPage // sidecar-chain read scratch
	judgedScratch
	tcFn  node.TailCompare // cached t.tc method value (0-alloc comparator argument)
	tcErr error            // a parked fault: a comparator's extent read, a retirement's run (park)
	// skip, while a lenient drop walks, takes what the walk cannot
	// vouch for in place of park: the page or run head, the units it
	// names that go unretired, and the verdict (DropLenient).
	skip func(id node.UnitID, units int, err error)
	// dropRetired tracks units retired during Drop or DeleteRange.
	// A unit named twice — a reference rotted onto a run or
	// frame already retired, which a judge cannot see on a store
	// without checksums — is a verdict, never a second retirement.
	dropRetired     *unitSet
	dropSeen        *unitSet
	shadowLogActive bool
	shadowLog       []node.UnitRange

	// gen counts mutations in its low 63 bits and sets genPoisonBit when
	// poisoned != nil; cursors capture gen &^ genPoisonBit at open and
	// refuse to run once c.gen != t.gen — their decoded position stands
	// on pages a mutation or mid-flight failure may have rebuilt or retired.
	gen uint64

	// The descent hint: the last leaf a Get landed on. A hit in the
	// hinted leaf is proof-positive — a stored key routes to exactly one
	// leaf, so finding it anywhere IS the answer — while absence proves
	// nothing and falls through to a full descent. Correlated point
	// reads (a DNS query's ancestor walk) skip most descents this way;
	// the generation guard kills the hint on any mutation.
	hintID    node.UnitID
	hintGen   uint64
	hintMiss  uint8 // consecutive probe misses; the probe disarms at the cap
	hintEpoch uint8
	hintDepth uint8

	// The routing-fence containment upgrade: the hinted leaf's exact
	// half-open routing interval [hintLo, hintHi) captured during the
	// first descent as a root-to-leaf value stack (hintStack / hintExtra) —
	// plain value IDs with zero borrowed page pointers or GC write
	// barriers — and materialized lazily on the first hintProbe (zero
	// SepAt cost on uncorrelated descents) with full top-down ancestor
	// containment validation. Within [hintLo, hintHi) the leaf owns the
	// entire key range — including leaf-edge gaps — so absence proves
	// tree-wide absence immediately without descending, and probes outside
	// [hintLo, hintHi) skip the leaf search altogether. Disarmed if any
	// bounding separator is an overflow form (KeyExt != nil) or fails
	// validation.
	hintBounds     bool
	hintHasLo      bool
	hintHasHi      bool
	hintFenceState uint8
	hintStack      [8]hintLevel
	hintExtra      []hintLevel
	hintLo, hintHi []byte
	quiescentGen   uint64 // matches gen on read-only views when root quiescence is cached
	quiescent      bool
	chainSink      func(sid node.UnitID, sb []byte) bool
	getChainSink   func(sid node.UnitID, sb []byte) bool
	getKey         []byte
	getMsg         node.Msg
	getFound       bool
	getErr         error
	walkIDs        []node.UnitID
	judgedIDs      []node.UnitID

	// The rightmost write cache: after a write descent that took the
	// rightmost pointer at every level, an append (key strictly above
	// the tree's maximum) can reuse the cached path — no descent, no
	// upsert probe (the key is absent by construction). Validity is
	// structural: the root must be unchanged and the leaf still
	// writable (savepoints freeze it, rollbacks deallocate it, batch
	// ends recycle it — all fail the Writable check); deletes and
	// rollbacks clear the flag as belt.
	wcValid   bool
	wcRoot    node.UnitID
	wcLeafID  node.UnitID
	wcLastKey []byte
	wcPath    []level // the cache's OWN path copy: t.path is rewritten by every descent

	// bb is non-nil when branch carries the message-buffer capability:
	// the write path buffers messages at the root and drains them down
	// in batches, the rightmost write cache stays off, and buffered or
	// writable reads consult branch buffers along the descent (read-only
	// quiescent trees whose root carries flagSubtreeBuffered == 0 bypass
	// buffers and dispatch Get through getPlain + hintProbe).
	// Placed with the buffered-path state, below the hot fields.
	bb BufferedBranch

	// Buffered-path state: structGen is the structural-change signal —
	// a monotone counter bumped by pushSep-deep and branch/root-collapsing
	// removeEmpty. Every drain frame snapshots it before each delivery and
	// compares after: a counter (unlike a consumed flag) lets NESTED
	// drains observe a change without blinding their ancestors' frames —
	// an outer frame holding a page whose separators moved must also
	// re-enter its residue, or it delivers through stale routing (a
	// silently lost write).
	structGen    uint64
	drainStack   []*drainFrame
	drainTop     int
	enqPathStack []*[maxDepth + 2]level
	enqPathTop   int

	visitKids          []node.UnitID
	visitSideFuncs     *visitFuncs
	visitSideErr       error
	visitJudgeSideSink func(node.UnitID, []byte) bool
	visitReadSideSink  func(node.UnitID, []byte) bool
	sinkOwner          *Tree

	dropSet    unitSet
	dropFuncs  visitFuncs
	reachFuncs visitFuncs
	reachPage  func(head node.UnitID, units int)
	reachRun   func(head node.UnitID, units int)

	tmpCfg   node.Config
	splitCfg node.Config

	rl                rangeLeafScratch
	rm                rangeMsgScratch
	rangeLeafSink     func(k, v []byte, ke *node.KeyExtentRef, ve *node.ExtentRef)
	rbLevels          []*rangeBranchLevel
	rbCur             *rangeBranchLevel
	rangeBranchSink   func(node.Sep)
	rangeSurvivors    []survivorRun
	survivorErr       error
	survKeySink       func(node.KeyExtentRef)
	survValSink       func(node.ExtentRef)
	refKids           []node.UnitID
	frameRefEpoch     uint8
	frameRefShadowNID node.UnitID
	frameRefErr       error
	frameRefKeySink   func(node.KeyExtentRef)
	frameRefValSink   func(node.ExtentRef)
	hasRetireEpoch    bool
	retireMaxEpoch    uint8
	hasReadEpoch      bool
	readMaxEpoch      uint8
	rootMaxEpoch      uint8

	// splitEscalations counts leaf splits that had to raise the rebuild
	// group cadence above the configured target (see splitLeaf) — a
	// coverage witness for tests and a future stats-surface candidate.
	splitEscalations uint64
	// lcps is the leaf split's reused buffer of the merged set's
	// adjacent common-prefix lengths (node.AdjacentLCPs); weights is
	// the split pivots' reused buffer of per-item weights
	// (weightedMedian).
	lcps         []int
	weights      []int
	groupScratch []uint8
	clipScratch  []uint8
	sepBuf       [2][]byte
	sepIdx       uint8
	rootSep      [1]node.Sep

	relo        reloWalk
	reloKeySink func(node.KeyExtentRef)
	reloValSink func(node.ExtentRef)
	reloLookup  func(node.UnitID) (node.UnitID, bool)

	dirty        bool // root changed by this transaction
	scDirty      bool // sc, chainScratch, or judgedIDs may hold slices since ReleasePages
	writeDirty   bool // write-only scratch may hold slices since ReleasePages
	encDirty     bool // tree ran under Encrypted since ReleasePages
	justVerified bool // current visit verdict frame was just digest-checked cold by Frame
}

// NewReader opens a read view of a tree.
func NewReader(cfg node.Config, leaf Leaf, branch Branch, root node.UnitID, r PageReader) *Tree {
	t := &Tree{}
	t.ResetReader(cfg, leaf, branch, root, r)
	return t
}

// NewWriter opens a writable view of a tree. pages is the write-
// attribution counter set (nil = unattributed).
func NewWriter(cfg node.Config, leaf Leaf, branch Branch, root node.UnitID, w PageWriter, pages *UnitCounters) *Tree {
	t := &Tree{}
	t.ResetWriter(cfg, leaf, branch, root, w, pages)
	return t
}

// Touch marks the tree dirty without changing it — a maintenance
// batch whose only effect is retirement still needs its commit to
// publish (the retired-page log rides the commit).
func (t *Tree) Touch() { t.dirty = true }

// ResetReader re-points t at a read view, keeping its buffers — the
// pooled-transaction path; equivalent to a fresh NewReader.
func (t *Tree) ResetReader(cfg node.Config, leaf Leaf, branch Branch, root node.UnitID, r PageReader) {
	// The layouts the tree runs are the ones its threshold derives from
	// (REQ-format-inline-threshold): stamped from the layout objects, so
	// a config naming other layouts cannot skew T.
	lt, bt := leaf.Type(), branch.Type()
	if (cfg.LeafType != 0 && cfg.LeafType != lt) || (cfg.BranchType != 0 && cfg.BranchType != bt) {
		cfg.InlineT = 0
	}
	cfg.LeafType, cfg.BranchType = lt, bt
	if cfg.InlineT <= 0 {
		cfg.InlineT = cfg.InlineThreshold()
	}
	bb, _ := branch.(BufferedBranch)
	t.ResetReaderBound(cfg, leaf, branch, bb, root, r)
}

const genPoisonBit uint64 = 1 << 63

const (
	hintFenceNone uint8 = iota
	hintFencePending
	hintFenceDisarmed
)

type hintLevel struct {
	id    node.UnitID
	idx   int32 // DescendIdx separator index (-1 = Ptr0; child ordinal is idx+1)
	epoch uint8
}

// ClearHint disarms the cached leaf descent hint and routing fence so the next
// lookup descends from the root.
func (t *Tree) ClearHint() { t.clearHint() }

func (t *Tree) clearHint() {
	t.hintID = 0
	t.hintEpoch = 0
	t.hintDepth = 0
	t.hintExtra = t.hintExtra[:0]
	t.hintBounds = false
	t.hintHasLo, t.hintHasHi = false, false
	t.hintFenceState = hintFenceNone
}

// ResetReaderBound is ResetReader when cfg already carries LeafType,
// BranchType, and a positive InlineT matching leaf and branch, and bb is
// branch's pre-resolved BufferedBranch capability (nil when unbuffered).
func (t *Tree) ResetReaderBound(cfg node.Config, leaf Leaf, branch Branch, bb BufferedBranch, root node.UnitID, r PageReader) {
	t.inlineT = cfg.InlineT
	t.cfg, t.leaf, t.branch, t.root = cfg, leaf, branch, root
	t.bb = bb
	if bb != nil {
		t.scDirty = true
	}
	if cfg.Encrypted {
		t.encDirty = true
	}
	t.justVerified = false
	t.r, t.w = r, nil
	t.runUnits = cfg.FrameUnits()
	if t.sinkOwner != t {
		t.initSinks()
	}
	t.poisoned, t.tcErr, t.dirty = nil, nil, false
	t.hasRetireEpoch, t.hasReadEpoch = false, false
	t.shadowLogActive = false
	t.shadowLog = t.shadowLog[:0]
	t.rootMaxEpoch = 0
	t.wcValid, t.hintBounds = false, false
	t.drainTop, t.enqPathTop = 0, 0
	t.units = nil
	t.gen = (t.gen &^ genPoisonBit) + 1 // invalidates outstanding cursors, hintGen, and quiescentGen
}

func (t *Tree) initSinks() {
	t.sinkOwner = t
	t.tcFn = t.tc
	t.sc.KeyTail = t.keyTail
	t.chainSink = t.onChainPage
	t.getChainSink = t.onGetChainPage
	t.visitJudgeSideSink = t.onVisitJudgedSidecar
	t.visitReadSideSink = t.onVisitReadSidecar
	t.rangeLeafSink = t.onRangeLeafEntry
	t.rangeBranchSink = t.onRangeBranchSep
	t.survKeySink = t.onSurvivorKeyExt
	t.survValSink = t.onSurvivorValExt
	t.frameRefKeySink = t.onFrameRefKeyExt
	t.frameRefValSink = t.onFrameRefValExt
	t.reloKeySink = t.relo.onKeyExt
	t.reloValSink = t.relo.onValExt
	t.reloLookup = t.relo.lookupRemap
	t.dropFuncs = visitFuncs{
		judge:   true,
		keyExt:  t.retireKeyExtent,
		valExt:  t.retireExtent,
		sidecar: t.retireNode,
		leave:   t.retireNode,
	}
	t.reachFuncs = visitFuncs{
		node:    t.onReachFrame,
		sidecar: t.onReachFrame,
		keyExt:  t.onReachKeyExt,
		valExt:  t.onReachValExt,
	}
}

// ReleasePages scrubs borrowed page and slab slices retained in scratch
// backing arrays before t returns to a transaction pool.
func (t *Tree) ReleasePages() {
	if t.scDirty {
		t.sc.ReleasePages()
		if cap(t.chainScratch) > 0 {
			clear(t.chainScratch[:cap(t.chainScratch)])
			t.chainScratch = t.chainScratch[:0]
		}
		t.getKey = nil
		t.getMsg = node.Msg{}
		t.getFound = false
		t.getErr = nil
		t.walkIDs = t.walkIDs[:0]
		t.judgedIDs = t.judgedIDs[:0]
		t.scDirty = false
	}
	if t.writeDirty {
		t.releaseWritePages()
		t.writeDirty = false
	}
	t.visitKids = t.visitKids[:0]
	if t.encDirty {
		t.releaseEncryptedPages()
		t.encDirty = false
	}
	t.justVerified = false
	t.jbufTop, t.sbufTop = 0, 0
	t.visitSideFuncs, t.visitSideErr = nil, nil
	t.reachPage, t.reachRun = nil, nil
	t.hintExtra = t.hintExtra[:0]
	t.poisoned, t.tcErr, t.units = nil, nil, nil
	t.r, t.w = nil, nil
}

// judgedScratch groups the private judged-copy and top-level caller-staging
// byte buffers owned by a Tree handle. Embedded by value on Tree for zero
// indirection while encapsulating write-end reset, caller-slice detaching, and
// encrypted plaintext scrubbing in one place.
type judgedScratch struct {
	jbufs      [][]byte // judged-frame copies, LIFO-stacked per walk depth (judgedPage)
	sbuf       []byte   // primary judged sidecar copy under a judging walk
	sbufs      [][]byte // overflow/re-entrant judged sidecar copies
	jbufTop    int      // active jbufs high-water slot across nested judged walks
	sbufTop    int      // active sidecar slot depth across nested judged chain walks
	putScratch []byte   // top-level Put/Delete/DeleteRange caller-slice aliasing staging buffer
	extHeadBuf []byte   // judged overflow-head copy for relocation
	extBodyBuf []byte   // judged overflow-body copy for relocation
}

func (s *judgedScratch) reset() {
	s.putScratch = s.putScratch[:0]
	s.jbufTop, s.sbufTop = 0, 0
}

func (s *judgedScratch) stagePair(a, b []byte) ([]byte, []byte) {
	need := len(a) + len(b)
	if need == 0 {
		return a, b
	}
	buf := s.putScratch[:0]
	if cap(buf) < need {
		buf = make([]byte, 0, max(need, 128))
	}
	if len(a) > 0 {
		buf = append(buf, a...)
		a = buf[:len(buf):len(buf)]
	}
	if len(b) > 0 {
		off := len(buf)
		buf = append(buf, b...)
		b = buf[off:len(buf):len(buf)]
	}
	s.putScratch = buf
	return a, b
}

func (s *judgedScratch) scrubPlaintext() {
	for i := range s.jbufs {
		clear(s.jbufs[i][:cap(s.jbufs[i])])
		s.jbufs[i] = s.jbufs[i][:0]
	}
	clear(s.sbuf[:cap(s.sbuf)])
	s.sbuf = s.sbuf[:0]
	for i := range s.sbufs {
		clear(s.sbufs[i][:cap(s.sbufs[i])])
		s.sbufs[i] = s.sbufs[i][:0]
	}
	clear(s.putScratch[:cap(s.putScratch)])
	s.putScratch = s.putScratch[:0]
	clear(s.extHeadBuf[:cap(s.extHeadBuf)])
	s.extHeadBuf = s.extHeadBuf[:0]
	clear(s.extBodyBuf[:cap(s.extBodyBuf)])
	s.extBodyBuf = s.extBodyBuf[:0]
	s.jbufTop, s.sbufTop = 0, 0
}

func (t *Tree) releaseWritePages() {
	clear(t.path[:cap(t.path)])
	t.path = t.path[:0]
	clear(t.wcPath[:cap(t.wcPath)])
	t.wcPath = t.wcPath[:0]
	for _, df := range t.drainStack {
		df.reset()
	}
	t.drainTop = 0
	for _, pb := range t.enqPathStack {
		clear(pb[:])
	}
	t.enqPathTop = 0
	t.rl.reset()
	for _, lv := range t.rbLevels {
		lv.reset()
	}
	t.rbCur = nil
	t.rm.reset()
	t.judgedScratch.reset()
	t.rangeSurvivors = t.rangeSurvivors[:0]
	t.refKids = t.refKids[:0]
	t.survivorErr = nil
	t.frameRefErr = nil
	t.hasRetireEpoch = false
	t.hasReadEpoch = false
	t.shadowLogActive = false
	t.shadowLog = t.shadowLog[:0]
	t.rootSep[0] = node.Sep{}
	t.relo.releasePages()
	t.wcValid = false
}

func (t *Tree) releaseEncryptedPages() {
	t.sc.ScrubPlaintext()
	clear(t.kb[:cap(t.kb)])
	t.kb = t.kb[:0]
	clear(t.hintLo[:cap(t.hintLo)])
	t.hintLo = t.hintLo[:0]
	clear(t.hintHi[:cap(t.hintHi)])
	t.hintHi = t.hintHi[:0]
	clear(t.wcLastKey[:cap(t.wcLastKey)])
	t.wcLastKey = t.wcLastKey[:0]
	for i := range t.sepBuf {
		clear(t.sepBuf[i][:cap(t.sepBuf[i])])
		t.sepBuf[i] = t.sepBuf[i][:0]
	}
	for _, df := range t.drainStack {
		df.scrubPlaintext()
	}
	t.rl.scrubPlaintext()
	for _, lv := range t.rbLevels {
		lv.scrubPlaintext()
	}
	t.rm.scrubPlaintext()
	t.judgedScratch.scrubPlaintext()
}

// UnitCounters is a tree's write-attribution counter set: the
// alloc-time upper bound on durably written units, decomposed by what
// each counting site produced — a node charges its whole frame run.
// There is no stored total — Total derives from the columns, so a
// total diverging from its decomposition is unrepresentable. The
// decomposition is what write-amplification design work reads: which
// class a tree's physical volume actually is (leaf rewrites,
// interior/buffer churn, sidecars, overflow extents, bulk runs).
// One column per unitKind, indexed by the kind; Snapshot's mapping
// into the exported plain form is the only place the columns are
// named.
type UnitCounters struct {
	cols [kindCount]atomic.Uint64
}

// UnitKinds is one coherent reading of a UnitCounters — the
// plain-value form surfaces hand to readers. All deriving (Total)
// happens on a single snapshot, so a total can never disagree with
// the columns it was derived from.
type UnitKinds struct {
	Leaf     uint64
	Branch   uint64 // all branch layouts; a buffered tree's buffer churn lands here
	Sidecar  uint64
	Overflow uint64
	Bulk     uint64
}

// Total is the whole attribution count — the sum of the kind columns.
func (k UnitKinds) Total() uint64 {
	return k.Leaf + k.Branch + k.Sidecar + k.Overflow + k.Bulk
}

// SetUnits rebinds the tree's write-attribution counter set.
func (t *Tree) SetUnits(pages *UnitCounters) {
	t.units = pages
}

// Snapshot reads the counter set once into its plain-value form. The
// columns are loaded individually while a writer may be advancing
// them, so a snapshot is a monotone-consistent reading, not an
// instantaneous one — fine for counters that only grow.
func (c *UnitCounters) Snapshot() UnitKinds {
	return UnitKinds{
		Leaf:     c.cols[kindLeaf].Load(),
		Branch:   c.cols[kindBranch].Load(),
		Sidecar:  c.cols[kindSidecar].Load(),
		Overflow: c.cols[kindOverflow].Load(),
		Bulk:     c.cols[kindBulk].Load(),
	}
}

// AddKinds atomically adds each kind column of k into c.
func (c *UnitCounters) AddKinds(k UnitKinds) {
	if k == (UnitKinds{}) {
		return
	}
	c.cols[kindLeaf].Add(k.Leaf)
	c.cols[kindBranch].Add(k.Branch)
	c.cols[kindSidecar].Add(k.Sidecar)
	c.cols[kindOverflow].Add(k.Overflow)
	c.cols[kindBulk].Add(k.Bulk)
}

// Reset zeroes every column of a transaction-private counter set.
func (c *UnitCounters) Reset() {
	for i := range c.cols {
		c.cols[i].Store(0)
	}
}

// unitKind names what a counting site produced its units as.
type unitKind uint8

const (
	kindLeaf unitKind = iota
	kindBranch
	kindSidecar
	kindOverflow
	kindBulk

	// kindCount is the kind cardinality and MUST stay the trailing
	// member: every kind above it gets a column automatically, and
	// indexing cols is total over it (an out-of-range kind would
	// panic on the write path). Snapshot must name a column for
	// every kind — TestUnitKindColumnsComplete pins the identity.
	kindCount
)

// countUnits records n units of one kind produced for this tree. The
// counting sites are exactly the PageWriter allocation calls — the
// read path never pays for attribution.
func (t *Tree) countUnits(n int, k unitKind) {
	if t.units == nil {
		return
	}
	t.units.cols[k].Add(uint64(n))
}

// allocNode allocates one node frame — a runUnits-long unit run
// carrying one trailing digest — charging attribution in units.
func (t *Tree) allocNode(k unitKind) (node.UnitID, []byte) {
	id, buf := t.w.AllocFrames(1, t.runUnits)
	t.countUnits(t.runUnits, k)
	return id, buf
}

// retireNode hands a whole node frame to Retire: a node vacates as its
// full unit run, or the tail units leak (REQ-reclaim-conservation).
func (t *Tree) retireNode(id node.UnitID) {
	t.retireRun(id, t.runUnits)
}

const shadowLogInlineCap = 16

func (t *Tree) anyRetired(first node.UnitID, n int) bool {
	if n <= 0 {
		return false
	}
	if t.dropRetired != nil && t.dropRetired.any(first, n) {
		return true
	}
	if t.shadowLogActive && len(t.shadowLog) > 0 {
		rem := clampUnitSetRem(first, n)
		last := first + node.UnitID(rem-1)
		for _, r := range t.shadowLog {
			if r.Lo < r.Hi && first <= r.Hi-1 && last >= r.Lo {
				return true
			}
		}
	}
	return false
}

// retireRun hands a run of n units at first to RetireRun. During any
// retiring walk or mutation, a run sharing any previously retired unit
// is refused whole as the structure's verdict (parked, or a lenient
// drop's skip, named by its head), none of it retired again.
func (t *Tree) retireRun(first node.UnitID, n int) {
	if n <= 0 {
		return
	}
	if t.dropRetired != nil || t.shadowLogActive {
		if t.anyRetired(first, n) {
			t.refuseRun(first, 0, fmt.Errorf("%w: run %d named twice by the walk: a reference rotted onto units already retired", ErrCorrupt, first))
			return
		}
		if t.dropRetired != nil {
			t.dropRetired.set(first, n)
		} else {
			rem := clampUnitSetRem(first, n)
			last := first + node.UnitID(rem-1)
			hi := last + 1
			if last == ^node.UnitID(0) {
				hi = ^node.UnitID(0)
			}
			t.shadowLog = append(t.shadowLog, node.UnitRange{Lo: first, Hi: hi})
			if len(t.shadowLog) >= shadowLogInlineCap {
				if _, err := t.promoteRetireTrack(); err != nil {
					t.refuseRun(first, 0, err)
					return
				}
			}
		}
	}
	t.w.RetireRun(first, n)
}

func (t *Tree) beginLazyRetireTrack() (own bool) {
	if t.dropRetired != nil || t.shadowLogActive {
		return false
	}
	t.shadowLogActive = true
	t.shadowLog = t.shadowLog[:0]
	return true
}

func (t *Tree) endLazyRetireTrack(own bool) {
	if !own {
		return
	}
	t.shadowLogActive = false
	t.shadowLog = t.shadowLog[:0]
	if t.dropRetired == &t.dropSet {
		t.dropSet.reset()
		t.dropRetired = nil
	}
}

func (t *Tree) promoteRetireTrack() (ownDrop bool, err error) {
	if t.dropRetired != nil {
		return false, nil
	}
	t.dropSet.reset()
	t.dropRetired = &t.dropSet
	for _, r := range t.shadowLog {
		if r.Hi <= r.Lo {
			continue
		}
		n := int(r.Hi - r.Lo)
		if t.dropSet.any(r.Lo, n) {
			t.shadowLog = t.shadowLog[:0]
			return !t.shadowLogActive, fmt.Errorf("%w: run %d named twice by the walk: a reference rotted onto units already retired", ErrCorrupt, r.Lo)
		}
		t.dropSet.set(r.Lo, n)
	}
	t.shadowLog = t.shadowLog[:0]
	return !t.shadowLogActive, nil
}

// unitSet tracks units during structural walks. Its paged bitmap
// uses one 4 KiB block per region of 32 Ki units, acquired on the
// first mark in that region. The number of active blocks is bounded
// by the number of marked units, regardless of file size (a dense bitmap
// sized by the highest id would zero one bit per unit of the file
// below the tree, tens of megabytes for a tiny tree at a large
// file's tail; a map per unit was measured at +90% on an
// extent-heavy drop). The last region's block is cached: a walk
// retires runs mostly in allocation order, so a run costs a word
// operation per 64 units and a map probe only when the region changes.
type unitSet struct {
	blocks  map[node.UnitID]*unitBlock
	touched []node.UnitID
	free    []*unitBlock
	region  node.UnitID // the cached block's region
	cached  *unitBlock  // nil until the first set
}

const maxFreeUnitBlocks = 16

// block returns the region's block, the cached one when it matches
// — allocating when alloc is set, nil otherwise for an untouched
// region.
func (s *unitSet) block(r node.UnitID, alloc bool) *unitBlock {
	if s.cached != nil && r == s.region {
		return s.cached
	}
	blk := s.blocks[r]
	if blk == nil && alloc {
		if s.blocks == nil {
			s.blocks = map[node.UnitID]*unitBlock{}
		}
		if n := len(s.free); n > 0 {
			blk = s.free[n-1]
			s.free[n-1] = nil
			s.free = s.free[:n-1]
		} else {
			blk = new(unitBlock)
		}
		s.blocks[r] = blk
		s.touched = append(s.touched, r)
	}
	if blk != nil {
		s.region, s.cached = r, blk
	}
	return blk
}

func (s *unitSet) reset() {
	for _, r := range s.touched {
		blk := s.blocks[r]
		delete(s.blocks, r)
		if len(s.free) < maxFreeUnitBlocks {
			*blk = unitBlock{}
			s.free = append(s.free, blk)
		}
	}
	s.touched = s.touched[:0]
	s.region = 0
	s.cached = nil
}

// unitBlock is one region's bits.
type unitBlock [unitRegionBits / 64]uint64

const unitRegionBits = 1 << 15 // units per block: 4 KiB of bits

func clampUnitSetRem(first node.UnitID, n int) uint64 {
	rem := uint64(n)
	maxRem := ^uint64(0) - uint64(first)
	if rem-1 > maxRem {
		rem = maxRem + 1
	}
	return rem
}

func (s *unitSet) blockAny(blk *unitBlock, lo, hi int) bool {
	w0, w1 := lo>>6, hi>>6
	loMask := ^uint64(0) << (lo & 63)
	hiMask := ^uint64(0) >> (63 - (hi & 63))
	if w0 == w1 {
		return blk[w0]&(loMask&hiMask) != 0
	}
	if blk[w0]&loMask != 0 {
		return true
	}
	for w := w0 + 1; w < w1; w++ {
		if blk[w] != 0 {
			return true
		}
	}
	return blk[w1]&hiMask != 0
}

// any reports whether any unit of [first, first+n) is set.
func (s *unitSet) any(first node.UnitID, n int) bool {
	if n <= 0 || len(s.touched) == 0 {
		return false
	}
	rem := clampUnitSetRem(first, n)
	last := first + node.UnitID(rem-1)
	rFirst := first / unitRegionBits
	rLast := last / unitRegionBits
	if uint64(rLast-rFirst) > uint64(len(s.touched)) {
		for _, r := range s.touched {
			if r < rFirst || r > rLast {
				continue
			}
			lo, hi := 0, unitRegionBits-1
			if r == rFirst {
				lo = int(first % unitRegionBits)
			}
			if r == rLast {
				hi = int(last % unitRegionBits)
			}
			if s.blockAny(s.blocks[r], lo, hi) {
				return true
			}
		}
		return false
	}
	cur := first
	for rem > 0 {
		r := cur / unitRegionBits
		lo := int(cur % unitRegionBits)
		take := min(rem, uint64(unitRegionBits-lo))
		if blk := s.block(r, false); blk != nil {
			if s.blockAny(blk, lo, lo+int(take)-1) {
				return true
			}
		}
		cur += node.UnitID(take)
		rem -= take
	}
	return false
}

// set marks [first, first+n).
func (s *unitSet) set(first node.UnitID, n int) {
	if n <= 0 {
		return
	}
	cur := first
	rem := clampUnitSetRem(first, n)
	for rem > 0 {
		r := cur / unitRegionBits
		lo := int(cur % unitRegionBits)
		take := min(rem, uint64(unitRegionBits-lo))
		blk := s.block(r, true)
		hi := lo + int(take) - 1
		w0, w1 := lo>>6, hi>>6
		loMask := ^uint64(0) << (lo & 63)
		hiMask := ^uint64(0) >> (63 - (hi & 63))
		if w0 == w1 {
			blk[w0] |= loMask & hiMask
		} else {
			blk[w0] |= loMask
			for w := w0 + 1; w < w1; w++ {
				blk[w] = ^uint64(0)
			}
			blk[w1] |= hiMask
		}
		cur += node.UnitID(take)
		rem -= take
	}
}

// ResetWriter re-points t at a writable view, keeping its buffers.
// pages is the write-attribution counter set (nil = deliberately
// unattributed) — a parameter rather than a follow-on setter so a
// writer with no attribution decision is unrepresentable: every
// wiring site states its choice.
func (t *Tree) ResetWriter(cfg node.Config, leaf Leaf, branch Branch, root node.UnitID, w PageWriter, pages *UnitCounters) {
	t.ResetReader(cfg, leaf, branch, root, w)
	t.w = w
	t.units = pages
	t.scDirty, t.writeDirty = true, true
	if w != nil && root != 0 {
		t.rootMaxEpoch = w.MaxAllocEpoch(root, t.runUnits)
	} else {
		t.rootMaxEpoch = 2
	}
}

// ResetWriterBound is ResetWriter when cfg already carries LeafType,
// BranchType, and a positive InlineT matching leaf and branch, and bb is
// branch's pre-resolved BufferedBranch capability.
func (t *Tree) ResetWriterBound(cfg node.Config, leaf Leaf, branch Branch, bb BufferedBranch, root node.UnitID, w PageWriter, pages *UnitCounters) {
	t.ResetReaderBound(cfg, leaf, branch, bb, root, w)
	t.w = w
	t.units = pages
	t.scDirty, t.writeDirty = true, true
	if root == 0 {
		t.rootMaxEpoch = 2
	} else {
		t.rootMaxEpoch = 0
	}
}

// FreshlyVerified reports whether the active visit verdict callback's frame
// was just digest-verified cold by Frame during this visit step, allowing
// ScrubFrame callers to avoid hashing the same cold frame twice while still
// re-verifying every previously cached frame unconditionally.
func (t *Tree) FreshlyVerified() bool { return t.justVerified }

// Root is the tree's current root page (0 = empty tree).
func (t *Tree) Root() node.UnitID { return t.root }

// FrameUnits reports the number of 4 KiB allocation units per node or sidecar frame.
func (t *Tree) FrameUnits() int { return t.runUnits }

// Dirty reports whether this transaction changed the tree's root.
func (t *Tree) Dirty() bool { return t.dirty }

// RootMaxEpoch returns the maximum batch allocation epoch permitted at t's
// current root without copy-on-write shadowing (`0` committed, `1` savepoint
// frozen, `2` active closure).
func (t *Tree) RootMaxEpoch() uint8 { return t.rootMaxEpoch }

// FreezeRootEpoch invalidates write/descent caches across a savepoint boundary
// and clamps a dirty root's permitted batch allocation epoch to its writer's
// current allocation epoch when SaveInto freezes prior batch allocations from
// Epoch 2 to Epoch 1.
func (t *Tree) FreezeRootEpoch() {
	if t.w == nil {
		return
	}
	t.wcValid = false
	clear(t.wcPath[:cap(t.wcPath)])
	t.wcPath = t.wcPath[:0]
	t.clearHint()
	if t.dirty && t.root != 0 && t.rootMaxEpoch > 1 && t.w.Writable(t.root, t.runUnits) == nil {
		t.rootMaxEpoch = min(t.rootMaxEpoch, t.w.MaxAllocEpoch(t.root, t.runUnits))
	}
}

// SetRoot rewinds the tree to an earlier root — the savepoint-rollback
// path; the caller owns the validity of the target and passes the
// saved maximum permitted batch allocation epoch (`maxEpoch`). Non-writable
// dirty roots are clamped to at most Epoch 1 (and never above their actual
// allocation epoch on t.w), while an unfrozen batch-writable dirty root
// retains up to Epoch 2. Rewinding discards whatever poisoned the state,
// so the tree is usable again.
func (t *Tree) SetRoot(root node.UnitID, dirty bool, maxEpoch uint8) {
	t.root, t.dirty = root, dirty
	if root == 0 {
		t.rootMaxEpoch = 2
	} else if !dirty {
		t.rootMaxEpoch = 0
	} else {
		ep := min(maxEpoch, uint8(2))
		if t.w != nil && t.w.Writable(root, t.runUnits) == nil {
			ep = min(ep, min(uint8(1), t.w.MaxAllocEpoch(root, t.runUnits)))
		}
		t.rootMaxEpoch = ep
	}
	t.poisoned = nil
	t.hasRetireEpoch, t.hasReadEpoch = false, false
	t.shadowLogActive = false
	t.shadowLog = t.shadowLog[:0]
	t.gen = (t.gen &^ genPoisonBit) + 1 // outstanding cursors stand on discarded state
	t.wcValid = false
	t.clearHint()
	t.quiescentGen, t.quiescent = 0, false
}

// Poisoned returns the error that made the write state abort-only, or
// nil.
func (t *Tree) Poisoned() error { return t.poisoned }

// gate opens an operation: it refuses poisoned state and clears any
// parked comparator error — a parked error belongs to the operation
// that parked it, and an error return that skipped checkTC (or a panic
// unwind) must not fail an unrelated later operation.
func (t *Tree) gate() error {
	if t.poisoned != nil {
		return t.errPoisoned()
	}
	t.tcErr = nil
	t.hasRetireEpoch, t.hasReadEpoch = false, false
	return nil
}

func (t *Tree) errPoisoned() error {
	return fmt.Errorf("%w (cause: %v)", ErrPoisoned, t.poisoned)
}

// poison marks a mutating operation's failure, making the state
// abort-only.
func (t *Tree) poison(err error) error {
	if err != nil && t.poisoned == nil {
		t.poisoned = err
		t.gen |= genPoisonBit
	}
	return err
}

// frame returns the units-long frame at id — digest-verified (the
// provider dedups to once per committed frame version per open). A
// nil frame is corruption: the reference points outside the readable
// extent. The one read every page fetch is built on; the unit count
// is the frame's geometry — a node frame is runUnits long, an
// overflow head one unit.
func (t *Tree) frame(id node.UnitID, units int) ([]byte, error) {
	if t.cfg.Checksums || t.cfg.Encrypted {
		b, err := t.r.Frame(id, units)
		if err != nil {
			return nil, corruptRead(err)
		}
		return b, nil
	}
	return t.rawFrame(id, units)
}

// rawFrame is frame without the verification: the read for a path
// that judges a copy of the frame next (judgedCopy), so a cold frame
// is hashed once, by the judge.
func (t *Tree) rawFrame(id node.UnitID, units int) ([]byte, error) {
	b := t.r.Run(id, units)
	if b == nil {
		return nil, fmt.Errorf("%w: unreadable page %d", ErrCorrupt, id)
	}
	return b, nil
}

// verdict names the page a decoder's structure verdict was given on:
// the node tier knows the layout, the tree knows the page. Every
// decoder answer that is an error passes through here.
func (t *Tree) verdict(id node.UnitID, err error) error {
	return fmt.Errorf("page %d: %w", id, err)
}

// judgedPage is nodePage for a walk whose outcome retires, relocates
// or shadows pages: the frame is copied into the depth's scratch and
// the copy judged — the digest over it, caches notwithstanding — so
// the page names the walk reads come from bytes the medium can no
// longer change and the judge has vouched for. A frame the batch
// owns passes the judge unhashed (its digest is written at commit).
func (t *Tree) judgedPage(id node.UnitID, depth int) ([]byte, bool, error) {
	for len(t.jbufs) <= depth {
		t.jbufs = append(t.jbufs, nil)
	}
	buf, err := t.judgedCopy(&t.jbufs[depth], id, t.runUnits)
	if err != nil {
		return nil, false, err
	}
	isLeaf, ok := t.nodeKind(buf)
	if !ok {
		return nil, false, t.errForeignNode(id, node.TypeOf(buf))
	}
	return buf, isLeaf, nil
}

// judgedCopy reads frame id raw, copies it into the scratch — grown
// when a tree of a larger geometry reuses it — and judges the copy:
// the one copy-and-judge every judged path shares. The copy is
// returned; the scratch keeps it until the next call.
func (t *Tree) judgedCopy(scratch *[]byte, id node.UnitID, units int) ([]byte, error) {
	if t.cfg.Encrypted {
		t.encDirty = true
	}
	buf, err := t.r.ReadJudged((*scratch)[:0], id, units)
	if err != nil {
		return nil, corruptRead(err)
	}
	*scratch = buf
	return buf, nil
}

// corruptRead classes a provider's read failure: a verdict the
// provider already gave (a digest mismatch) is returned as it is,
// anything else — a reference outside the readable extent — is the
// structure's fault.
func corruptRead(err error) error {
	if errors.Is(err, node.ErrCorrupt) {
		return err
	}
	return fmt.Errorf("%w: %v", ErrCorrupt, err)
}

// typedFrame is frame plus type-byte rejection: the reader half of
// the page-type contract — a page whose type byte is not the expected
// one for this position is an error, never a decode attempt.
func (t *Tree) typedFrame(id node.UnitID, units int, want byte) ([]byte, error) {
	b, err := t.frame(id, units)
	if err != nil {
		return nil, err
	}
	if node.TypeOf(b) != want {
		return nil, fmt.Errorf("%w: page %d type %#x, want %#x", ErrCorrupt, id, node.TypeOf(b), want)
	}
	return b, nil
}

// page returns node frame id's bytes — the whole runUnits run.
func (t *Tree) page(id node.UnitID) ([]byte, error) { return t.frame(id, t.runUnits) }

// typedPage is page plus type-byte rejection.
func (t *Tree) typedPage(id node.UnitID, want byte) ([]byte, error) {
	return t.typedFrame(id, t.runUnits, want)
}

// headPage reads an overflow extent HEAD: extent runs are
// unit-granular for every tree (REQ-format-node-geometry), so the head
// is one unit — never the tree's node-frame length — and verifies as a
// one-unit frame (its digest trails the head unit).
func (t *Tree) headPage(id node.UnitID) ([]byte, error) {
	b, err := t.typedFrame(id, 1, node.PageOverflowHead)
	if err != nil {
		return nil, err
	}
	if !node.OverflowHeadReservedOK(b) {
		return nil, fmt.Errorf("%w: page %d overflow head carries non-zero reserved bytes", ErrCorrupt, id)
	}
	return b, nil
}

func (t *Tree) frameTrack(id node.UnitID, units int) ([]byte, bool, error) {
	if ftr, ok := t.r.(frameTrackVerifiedReader); ok {
		b, fresh, err := ftr.FrameTrackVerified(id, units)
		if err != nil {
			return nil, false, corruptRead(err)
		}
		return b, fresh, nil
	}
	b, err := t.frame(id, units)
	return b, false, err
}

// nodePage is page plus this tree's two legal node types: the declared
// branch layout above the leaf level, the declared leaf layout at it.
// It reports which one the page is.
func (t *Tree) nodePage(id node.UnitID) (b []byte, isLeaf bool, err error) {
	b, err = t.page(id)
	if err != nil {
		return nil, false, err
	}
	isLeaf, ok := t.nodeKind(b)
	if !ok {
		return nil, false, t.errForeignNode(id, node.TypeOf(b))
	}
	return b, isLeaf, nil
}

func (t *Tree) nodePageTrack(id node.UnitID) (b []byte, fresh bool, isLeaf bool, err error) {
	b, fresh, err = t.frameTrack(id, t.runUnits)
	if err != nil {
		return nil, false, false, err
	}
	isLeaf, ok := t.nodeKind(b)
	if !ok {
		return nil, false, false, t.errForeignNode(id, node.TypeOf(b))
	}
	return b, fresh, isLeaf, nil
}

// nodeKind types page b as this tree's leaf or its branch — the one
// classification behind every typed read (nodePage) and every shadow
// (writableNode). Any other byte, a type the file knows included,
// reports ok=false so the caller refuses it as corrupt via errForeignNode.
func (t *Tree) nodeKind(b []byte) (isLeaf, ok bool) {
	typ := node.TypeOf(b)
	return typ == t.cfg.LeafType, typ == t.cfg.LeafType || typ == t.cfg.BranchType
}

func (t *Tree) errForeignNode(id node.UnitID, typ byte) error {
	return fmt.Errorf("%w: page %d type %#x is neither the tree's leaf %#x nor branch %#x",
		ErrCorrupt, id, typ, t.cfg.LeafType, t.cfg.BranchType)
}

// checkTC surfaces an extent-read failure recorded by the injected
// TailCompare during the preceding node operation. The signature of a
// comparator cannot carry an error; the tree parks it and every
// operation checks before trusting its result.
func (t *Tree) checkTC() error {
	if t.tcErr != nil {
		err := t.tcErr
		t.tcErr = nil
		return err
	}
	return nil
}

// Get returns the value stored under key, borrowed from the underlying
// view (the mapping for committed state, write buffers for the open
// batch): valid until the transaction ends. ok is false when the key is
// absent.
func (t *Tree) Get(key []byte) (val []byte, ok bool, err error) {
	if err := t.gate(); err != nil {
		return nil, false, err
	}
	if t.root == 0 {
		return nil, false, nil
	}
	if t.bb != nil {
		if t.w == nil && t.quiescentGen == t.gen && t.quiescent {
			return t.getQuiescent(key)
		}
		return t.getBuffered(key)
	}
	return t.getPlain(key)
}

func (t *Tree) recordHintLeaf(id node.UnitID, leafEpoch uint8, stack []hintLevel, extra []hintLevel) {
	t.hintEpoch = leafEpoch
	if id == t.hintID && t.hintGen == t.gen {
		t.hintMiss = 0
		if t.hintBounds || t.hintFenceState != hintFenceNone {
			return
		}
	} else {
		if t.hintGen != t.gen {
			t.hintMiss = 0
		}
		t.hintID, t.hintGen, t.hintBounds = id, t.gen, false
		if t.hintMiss >= 2 {
			t.hintFenceState = hintFenceNone
			return
		}
	}
	copy(t.hintStack[:], stack)
	t.hintDepth = uint8(len(stack) + len(extra))
	if len(extra) > 0 {
		t.hintExtra = append(t.hintExtra[:0], extra...)
	} else {
		t.hintExtra = t.hintExtra[:0]
	}
	t.hintFenceState = hintFencePending
}

// getPlain is the unbuffered point get, outlined verbatim so the
// buffered dispatch cannot perturb its code layout (inlining budget
// and block placement — the dispatch inside one big Get measured a
// few percent on the box).
func (t *Tree) getPlain(key []byte) (val []byte, ok bool, err error) {
	if t.hintID != 0 && t.hintGen == t.gen && t.hintID != t.root && t.hintMiss < 2 {
		v, ve, hasVE, ok, absent := t.hintProbe(key)
		if ok {
			if hasVE {
				if t.w != nil {
					t.hasReadEpoch, t.readMaxEpoch = t.hintEpoch < 2, t.hintEpoch
				}
				ext, err := t.extent(ve.Page, ve.Len)
				t.hasReadEpoch = false
				if err != nil {
					return nil, false, err
				}
				return ext, true, nil
			}
			return v, true, nil
		}
		if absent {
			return nil, false, nil
		}
	}
	id := t.root
	curEpoch := t.rootMaxEpoch
	var hstack [8]hintLevel
	var hextra []hintLevel
	for depth := 0; ; depth++ {
		if depth > maxDepth {
			return nil, false, fmt.Errorf("%w: descent exceeded depth %d", ErrCorrupt, maxDepth)
		}
		if t.w != nil {
			var err error
			curEpoch, err = t.stepFrameEpoch(id, curEpoch)
			if err != nil {
				return nil, false, err
			}
		}
		b, isLeaf, err := t.nodePage(id)
		if err != nil {
			return nil, false, err
		}
		if isLeaf {
			if depth > 0 {
				t.recordHintLeaf(id, curEpoch, hstack[:min(depth, len(hstack))], hextra)
			}
			if t.w != nil {
				t.hasReadEpoch, t.readMaxEpoch = curEpoch < 2, curEpoch
			}
			v, ve, hasVE, ok, err := t.leaf.Search(&t.cfg, b, key, &t.kb, t.tcFn)
			t.hasReadEpoch = false
			if err != nil {
				return nil, false, t.verdict(id, err)
			}
			if err := t.checkTC(); err != nil {
				return nil, false, err
			}
			if !ok {
				return nil, false, nil
			}
			if hasVE {
				if t.w != nil {
					t.hasReadEpoch, t.readMaxEpoch = curEpoch < 2, curEpoch
				}
				ext, err := t.extent(ve.Page, ve.Len)
				t.hasReadEpoch = false
				if err != nil {
					return nil, false, err
				}
				return ext, true, nil
			}
			return v, true, nil
		}
		if t.w != nil {
			t.hasReadEpoch, t.readMaxEpoch = curEpoch < 2, curEpoch
		}
		i, next, err := t.branch.DescendIdx(&t.cfg, b, key, t.tcFn)
		t.hasReadEpoch = false
		if err != nil {
			return nil, false, t.verdict(id, err)
		}
		if err := t.checkTC(); err != nil {
			return nil, false, err
		}
		if depth < len(hstack) {
			hstack[depth] = hintLevel{id: id, idx: int32(i), epoch: curEpoch}
		} else {
			hextra = append(hextra, hintLevel{id: id, idx: int32(i), epoch: curEpoch})
		}
		id = next
	}
}

// getQuiescent serves Get on a read-only buffered tree whose root has already
// been verified quiescent at t.gen, preserving the leaf routing-fence probe
// while verifying quiescent invariants on every descendant 0x05 branch visited
// on a hint miss.
func (t *Tree) getQuiescent(key []byte) (val []byte, ok bool, err error) {
	if t.hintID != 0 && t.hintGen == t.gen && t.hintID != t.root && t.hintMiss < 2 {
		v, ve, hasVE, ok, absent := t.hintProbe(key)
		if ok {
			if hasVE {
				ext, err := t.extent(ve.Page, ve.Len)
				if err != nil {
					return nil, false, err
				}
				return ext, true, nil
			}
			return v, true, nil
		}
		if absent {
			return nil, false, nil
		}
	}
	return t.getPlainFrom(t.root, nil, false, 0, t.rootMaxEpoch, key, true)
}

// getPlainFrom resumes a plain descent from an already-verified page at
// startDepth (used by getBuffered and getQuiescent when encountering a
// quiescent root or quiescent sub-branch). Keeping getPlain's own loop flat
// avoids adding a non-inlined wrapper frame to every unbuffered point lookup.
func (t *Tree) getPlainFrom(id node.UnitID, firstB []byte, firstIsLeaf bool, startDepth int, startEpoch uint8, key []byte, armHint bool) (val []byte, ok bool, err error) {
	armHint = armHint && startDepth == 0
	curEpoch := startEpoch
	var hstack [8]hintLevel
	var hextra []hintLevel
	for depth := startDepth; ; depth++ {
		if depth > maxDepth {
			return nil, false, fmt.Errorf("%w: descent exceeded depth %d", ErrCorrupt, maxDepth)
		}
		var b []byte
		var isLeaf bool
		if depth == startDepth && firstB != nil {
			b, isLeaf = firstB, firstIsLeaf
		} else {
			if t.w != nil {
				curEpoch, err = t.stepFrameEpoch(id, curEpoch)
				if err != nil {
					return nil, false, err
				}
			}
			b, isLeaf, err = t.nodePage(id)
			if err != nil {
				return nil, false, err
			}
			if !isLeaf {
				if err := t.verifyQuiescentChildBranch(id, b); err != nil {
					return nil, false, err
				}
			}
		}
		if isLeaf {
			if armHint && depth > 0 {
				t.recordHintLeaf(id, curEpoch, hstack[:min(depth, len(hstack))], hextra)
			}
			if t.w != nil {
				t.hasReadEpoch, t.readMaxEpoch = curEpoch < 2, curEpoch
			}
			v, ve, hasVE, ok, err := t.leaf.Search(&t.cfg, b, key, &t.kb, t.tcFn)
			t.hasReadEpoch = false
			if err != nil {
				return nil, false, t.verdict(id, err)
			}
			if err := t.checkTC(); err != nil {
				return nil, false, err
			}
			if !ok {
				return nil, false, nil
			}
			if hasVE {
				if t.w != nil {
					t.hasReadEpoch, t.readMaxEpoch = curEpoch < 2, curEpoch
				}
				ext, err := t.extent(ve.Page, ve.Len)
				t.hasReadEpoch = false
				if err != nil {
					return nil, false, err
				}
				return ext, true, nil
			}
			return v, true, nil
		}
		if t.w != nil {
			t.hasReadEpoch, t.readMaxEpoch = curEpoch < 2, curEpoch
		}
		i, next, err := t.branch.DescendIdx(&t.cfg, b, key, t.tcFn)
		t.hasReadEpoch = false
		if err != nil {
			return nil, false, t.verdict(id, err)
		}
		if err := t.checkTC(); err != nil {
			return nil, false, err
		}
		if armHint {
			if depth < len(hstack) {
				hstack[depth] = hintLevel{id: id, idx: int32(i), epoch: curEpoch}
			} else {
				hextra = append(hextra, hintLevel{id: id, idx: int32(i), epoch: curEpoch})
			}
		}
		id = next
	}
}

// stepRoutingFence validates one branch level (page b routed to childIdx in
// [0, SepCount(b)]) against the incoming ancestor interval [lo, hi), returning
// the tightened interval. It verifies non-empty inline bounding separators,
// nested ancestor containment (newLo >= lo, newLo < hi, newHi > outLo,
// newHi < hi), and binary-search pivot ordering along the decision path to
// childIdx so every key in [outLo, outHi) routes to childIdx on b. An overflow
// separator whose resident T-byte prefix does not violate [lo, hi) returns
// disarm=true with err=nil.
func (t *Tree) stepRoutingFence(
	id node.UnitID,
	b []byte,
	childIdx int,
	lo []byte, hasLo bool,
	hi []byte, hasHi bool,
) ([]byte, bool, []byte, bool, bool, error) {
	var disarm bool
	var err error
	switch t.cfg.BranchType {
	case node.PageBranchPlain:
		lo, hasLo, hi, hasHi, disarm, err = node.StepPlainChildFence(&t.cfg, b, childIdx, lo, hasLo, hi, hasHi)
	case node.PageBranchSegBase:
		lo, hasLo, hi, hasHi, disarm, err = node.StepSegregatedChildFence(&t.cfg, b, childIdx, lo, hasLo, hi, hasHi)
	case node.PageBranchSegBuffer:
		lo, hasLo, hi, hasHi, disarm, err = node.StepBufferedChildFence(&t.cfg, b, childIdx, lo, hasLo, hi, hasHi)
	default:
		return lo, false, hi, false, false, t.errForeignNode(id, t.cfg.BranchType)
	}
	if err != nil {
		return lo, false, hi, false, false, t.verdict(id, err)
	}
	return lo, hasLo, hi, hasHi, disarm, nil
}

// loadHintFence materializes and validates the hinted leaf's exact routing
// fence [hintLo, hintHi) top-down across the root-to-leaf branch path recorded
// during its first descent.
func (t *Tree) loadHintFence() {
	n := int(t.hintDepth)
	if n <= 0 {
		t.hintBounds = false
		t.hintFenceState = hintFenceDisarmed
		return
	}
	lo, hi := t.hintLo[:0], t.hintHi[:0]
	hasLo, hasHi := false, false
	for d := 0; d < n; d++ {
		var hl hintLevel
		if d < len(t.hintStack) {
			hl = t.hintStack[d]
		} else {
			hl = t.hintExtra[d-len(t.hintStack)]
		}
		if t.w != nil {
			if _, err := t.stepFrameEpoch(hl.id, hl.epoch); err != nil {
				t.hintBounds = false
				t.hintFenceState = hintFenceDisarmed
				return
			}
		}
		b, err := t.typedPage(hl.id, t.cfg.BranchType)
		if err != nil {
			t.hintBounds = false
			t.hintFenceState = hintFenceDisarmed
			return
		}
		var disarm bool
		lo, hasLo, hi, hasHi, disarm, err = t.stepRoutingFence(hl.id, b, int(hl.idx)+1, lo, hasLo, hi, hasHi)
		if err != nil || disarm {
			t.hintBounds = false
			t.hintFenceState = hintFenceDisarmed
			return
		}
	}
	t.hintLo, t.hintHasLo, t.hintHi, t.hintHasHi = lo, hasLo, hi, hasHi
	t.hintBounds = true
	t.hintFenceState = hintFenceNone
}

// hintProbe checks the hinted leaf using its routing fence [hintLo, hintHi).
// When the fence is armed and key falls outside [hintLo, hintHi), the leaf
// search is skipped immediately. When key lies inside [hintLo, hintHi), both
// hits and misses are authoritative — proving absence on the very first miss
// including in leaf-edge gaps — while any frame/decode/comparator fault
// falls through to a full descent so real corruption surfaces properly.
func (t *Tree) hintProbe(key []byte) (val []byte, ve node.ExtentRef, hasVE, ok, absent bool) {
	if t.w != nil {
		curEp := t.rootMaxEpoch
		for d := 0; d < int(t.hintDepth); d++ {
			var hl *hintLevel
			if d < len(t.hintStack) {
				hl = &t.hintStack[d]
			} else {
				hl = &t.hintExtra[d-len(t.hintStack)]
			}
			ep, err := t.stepFrameEpoch(hl.id, min(curEp, hl.epoch))
			if err != nil {
				t.clearHint()
				return nil, node.ExtentRef{}, false, false, false
			}
			hl.epoch = ep
			curEp = ep
		}
		leafEp, err := t.stepFrameEpoch(t.hintID, min(curEp, t.hintEpoch))
		if err != nil {
			t.clearHint()
			return nil, node.ExtentRef{}, false, false, false
		}
		t.hintEpoch = leafEp
	}
	if !t.hintBounds && t.hintFenceState == hintFencePending {
		t.loadHintFence()
	}
	if t.hintBounds {
		if (t.hintHasLo && bytes.Compare(key, t.hintLo) < 0) ||
			(t.hintHasHi && bytes.Compare(key, t.hintHi) >= 0) {
			t.hintMiss++
			return nil, node.ExtentRef{}, false, false, false
		}
	}
	var b []byte
	if t.cfg.Checksums || t.cfg.Encrypted {
		var err error
		b, err = t.r.Frame(t.hintID, t.runUnits)
		if err != nil {
			t.hintMiss++
			return nil, node.ExtentRef{}, false, false, false
		}
	} else {
		b = t.r.Run(t.hintID, t.runUnits)
	}
	if b == nil || node.TypeOf(b) != t.cfg.LeafType {
		t.hintMiss++
		return nil, node.ExtentRef{}, false, false, false
	}
	if t.w != nil {
		t.hasReadEpoch, t.readMaxEpoch = t.hintEpoch < 2, t.hintEpoch
	}
	v, ve, hasVE, found, err := t.leaf.Search(&t.cfg, b, key, &t.kb, t.tcFn)
	t.hasReadEpoch = false
	tcErr := t.checkTC()
	if err != nil || tcErr != nil {
		// A verdict on the hinted page reports a miss like every other
		// probe failure: the full descent re-reads the page and
		// surfaces it.
		t.hintMiss++
		return nil, node.ExtentRef{}, false, false, false
	}
	if found {
		t.hintMiss = 0
		return v, ve, hasVE, true, false
	}
	if t.hintBounds {
		// Contained within the leaf's exact routing interval [hintLo, hintHi)
		// and absent from the leaf: proven absent from the tree.
		t.hintMiss = 0
		return nil, node.ExtentRef{}, false, false, true
	}
	t.hintMiss++
	return nil, node.ExtentRef{}, false, false, false
}
