package tree

import "github.com/greatliontech/pando/internal/node"

// The tree defines what it consumes, at both seams: the node algebra
// below (Leaf, Branch — one value per layout, bound per tree at open)
// and the page store below that (PageReader, PageWriter — the pager
// satisfies them, the root package wires the two). The data vocabulary
// (Config, Entry, Sep, Scratch, UnitID, extent references) stays in
// package node, the import-free base both sides share.

// Leaf is the leaf half of the node algebra: the page-granular
// operations the tree requires of any leaf layout. Every operation works
// on one page's bytes and nothing else; tc resolves comparisons that tie
// through an overflow key's resident bytes (nil is legal only for trees
// that never store overflow keys).
type Leaf interface {
	// Type is the layout's page type byte.
	Type() byte
	// Build encodes as many of es as fit into page and returns how many
	// it consumed. es is sorted and unique, keys full-length; entries
	// with a key extent may carry either the full key or exactly the
	// resident first T bytes.
	Build(c *node.Config, page []byte, es []node.Entry) int
	// Fit is Build's dry run: how many of es fit one page by the same
	// sizing, no page written; lcps is node.AdjacentLCPs(es) or nil.
	Fit(c *node.Config, es []node.Entry, lcps []int) int
	// Search returns the entry stored under key: an inline value, or a
	// value-extent reference (hasVE true). Slices borrow the page; kb is
	// the caller's key-reconstruction buffer.
	Search(c *node.Config, page []byte, key []byte, kb *[]byte, tc node.TailCompare) (val []byte, ve node.ExtentRef, hasVE bool, ok bool, err error)
	// Insert splices e into sorted position; false (page unchanged) when
	// it does not fit. e.Key must be absent and full-length.
	Insert(c *node.Config, page []byte, sc *node.Scratch, e node.Entry, tc node.TailCompare) (bool, error)
	// Delete splices the entry under key out, returning the extent
	// references the removal unreferences — the caller routes them to
	// Retire; a dropped reference is a leaked extent. ok is false when
	// the key is absent (freed is then nil).
	Delete(c *node.Config, page []byte, sc *node.Scratch, key []byte, tc node.TailCompare) (freed []node.ExtentRef, ok bool, err error)
	// DecodeAll walks every entry in order, passing the key and value
	// views plus the extent references (nil for inline entries). Views
	// borrow the page, the shared key buffer, and per-call ref storage:
	// valid only until the next call. Overflow keys surface their
	// resident bytes plus the reference.
	DecodeAll(c *node.Config, page []byte, kb *[]byte, sink func(k, v []byte, ke *node.KeyExtentRef, ve *node.ExtentRef)) error
	// SeekGroup returns the last restart group whose restart key is <=
	// key, -1 when key precedes every restart. DecodeGroup walks one
	// group with DecodeAll's contract — together the cursor's
	// positioning tier: a seek decodes one group, not the leaf.
	SeekGroup(c *node.Config, page []byte, key []byte, tc node.TailCompare) (int, error)
	DecodeGroup(c *node.Config, page []byte, j int, kb *[]byte, sink func(k, v []byte, ke *node.KeyExtentRef, ve *node.ExtentRef)) error
	// VersionRunEnd reports how far group j continues a version run of
	// full key from headers alone: idx is the first in-group index that
	// is not such a version, all reports the whole group is.
	// Conservative at overflow restarts (not-a-version); the caller
	// decodes the landing group and re-checks.
	VersionRunEnd(c *node.Config, page []byte, j int, key []byte) (idx int, all bool, err error)
	// RemapExtents rewrites every remapped extent head id in place on
	// a writable page — geometry untouched; the maintenance tier's
	// relocation primitive.
	RemapExtents(c *node.Config, page []byte, remap func(node.UnitID) (node.UnitID, bool)) (int, error)
	// ExtentRefs enumerates every extent reference read-only over the
	// same walk RemapExtents rewrites through — the maintenance
	// reference scan (no key reconstruction, no allocation).
	ExtentRefs(c *node.Config, page []byte, keyExt func(node.KeyExtentRef), valExt func(node.ExtentRef)) error
	// Validate checks every structural fact the layout's writers rely
	// on, over a page nothing changes under the caller — the batch's
	// shadow copy; a verdict refuses the page before any writer indexes
	// by it.
	Validate(c *node.Config, page []byte) error
}

// Branch is the branch half of the node algebra. Every operation works
// on one page's bytes and nothing else.
type Branch interface {
	// Type is the layout's page type byte.
	Type() byte
	// Build encodes as many of ps as fit and returns how many it
	// consumed. ps is sorted and unique; ptr0 is the child for keys
	// below the first separator.
	Build(c *node.Config, page []byte, ps []node.Sep, ptr0 node.UnitID) int
	// Fit is Build's dry run: how many of ps fit one page by the same
	// physical sizing, no page written.
	Fit(c *node.Config, ps []node.Sep) int
	// Descend returns the child covering key: the pointer of the last
	// separator <= key, or ptr0 when key precedes them all. tc resolves
	// ties through overflow separators' resident bytes.
	Descend(c *node.Config, page []byte, key []byte, tc node.TailCompare) (node.UnitID, error)
	// DescendIdx is Descend returning also the separator index whose
	// pointer was taken; -1 names the below-first-separator child. The
	// index re-points the followed child after a copy-on-write shadow,
	// via SetChild.
	DescendIdx(c *node.Config, page []byte, key []byte, tc node.TailCompare) (idx int, child node.UnitID, err error)
	// Ptr0 is the below-first-separator child pointer.
	Ptr0(c *node.Config, page []byte) node.UnitID
	// SepCount is the separator count (children = SepCount + 1).
	SepCount(c *node.Config, page []byte) int
	// ChildAt returns child pointer ci in [0, SepCount] (0 = Ptr0,
	// ci > 0 = separator ci-1's right child) after verifying the page
	// directory and cell/span bounds, without materializing separator keys.
	ChildAt(c *node.Config, page []byte, ci int) (node.UnitID, error)
	// SepAt returns separator i without decoding its neighbours —
	// DecodeAll's per-index contract (borrowed views, kb assembly for
	// prefix-shared layouts, resident bytes plus reference for
	// overflow separators), random access.
	SepAt(c *node.Config, page []byte, i int, kb *[]byte) (node.Sep, error)
	// SetChild overwrites the pointer of separator idx in place; idx -1
	// names the below-first-separator pointer. Pointer bytes are
	// position-independent in every layout, so this never moves content.
	// Legal only on a writable (open-batch) page — an in-place write to
	// a committed page would violate the copy-on-write invariant; a
	// foreign page or out-of-range idx panics.
	SetChild(c *node.Config, page []byte, idx int, child node.UnitID)
	// DecodeAll walks every separator in order. Key views borrow the
	// page or kb, valid only until the next call; overflow separators
	// surface their resident bytes (absolute key bytes up to T) plus the
	// reference.
	DecodeAll(c *node.Config, page []byte, kb *[]byte, sink func(s node.Sep)) error
	// InsertSep splices s in; false (page unchanged) when it does not
	// fit or the layout refuses the splice (established prefix, marked
	// cells) — the tree rebuilds the page, its ordinary fallback. s.Key
	// must be absent.
	InsertSep(c *node.Config, page []byte, s node.Sep, tc node.TailCompare) (bool, error)
	// RemapSepExtents rewrites every remapped separator key-extent
	// head id in place on a writable page.
	RemapSepExtents(c *node.Config, page []byte, remap func(node.UnitID) (node.UnitID, bool)) (int, error)
	// SepExtentRefs enumerates separator key-extent references
	// read-only over RemapSepExtents' walk.
	SepExtentRefs(c *node.Config, page []byte, keyExt func(node.KeyExtentRef)) error
	// AppendChildren appends Ptr0 followed by each separator's pointer in
	// separator order to dst without key reconstruction or per-child
	// closure dispatch. On error, dst's original prefix is returned intact.
	AppendChildren(c *node.Config, page []byte, dst []node.UnitID) ([]node.UnitID, error)
	// Validate is the leaf's, for the branch layout.
	Validate(c *node.Config, page []byte) error
}

// BufferedBranch is the optional message-buffer capability a Branch
// layout may carry: pages buffer writes as messages awaiting
// application further down the tree. The tree detects the capability by
// type assertion at reset and dispatches its write and read paths on
// it; the message Op vocabulary belongs to the tree. The read-only
// accessors (BufferCount/BufferAt/MergedRun/BufferRead/Sidecar)
// never mutate the page; AppendMessage, ResetBuffer and the sidecar
// operations mutate and are legal only on writable pages.
type BufferedBranch interface {
	Branch
	// BuildPacked fills a branch subject to the message buffer target.
	BuildPacked(c *node.Config, page []byte, ps []node.Sep, ptr0 node.UnitID) int
	// FitPacked is BuildPacked's dry run: how many of ps fit one page
	// subject to the message buffer target, no page written.
	FitPacked(c *node.Config, ps []node.Sep) int
	// AppendMessage buffers m; false means it does not fit (the tree
	// drains, then retries).
	AppendMessage(c *node.Config, page []byte, m node.Msg) (bool, error)
	// BufferCount is the buffered message count.
	BufferCount(c *node.Config, page []byte) (int, error)
	// BufferAt returns message i in key order, arrival-stable within a
	// key — read-only.
	BufferAt(c *node.Config, page []byte, i int) (node.Msg, error)
	// BufferSeek finds the first in-page buffered message at or above key
	// (n if none), verifying the cursor's saved count, checking each probe
	// with check when non-nil, and writing the already-decoded boundary
	// messages immediately preceding (idx-1 when hasPrev) and at (idx when
	// hasCur) the lower-bound split into non-nil prevOut/curOut on success.
	BufferSeek(c *node.Config, page []byte, n int, key []byte, check func(node.Msg) error, prevOut, curOut *node.Msg) (idx int, hasPrev, hasCur bool, err error)
	// BufferEndpoints decodes the first and last messages of page's in-page run
	// into non-nil firstOut/lastOut (when n > 0) and returns its current message
	// count in a single window validation pass.
	BufferEndpoints(c *node.Config, page []byte, firstOut, lastOut *node.Msg) (n int, err error)
	// MergedRun returns the in-page run merged with the resolved
	// sidecar chain's runs (chain newest-first) in key order, older
	// runs' entries first on equal keys, as views into the pages —
	// read-only on the pages; the collection overwrites the scratch.
	// The result lands in dst, grown when short — never one of the
	// scratch's own buffers.
	MergedRun(c *node.Config, page []byte, chain []node.ChainPage, sc *node.Scratch, dst []node.Msg) ([]node.Msg, error)
	// BufferRead returns the newest in-page message for key.
	BufferRead(c *node.Config, page []byte, key []byte) (node.Msg, bool, error)
	// Sidecar reports a linked sidecar overflow page, holding a run
	// strictly older than the in-page one.
	Sidecar(c *node.Config, page []byte) (node.UnitID, bool, error)
	// ResetBuffer empties the buffer bookkeeping and unlinks any
	// sidecar, returning its id for the caller to retire.
	ResetBuffer(c *node.Config, page []byte) (node.UnitID, bool, error)
	// SetSidecar links an empty typed sidecar page to a page with an
	// empty buffer; false leaves both unchanged.
	SetSidecar(c *node.Config, page []byte, side []byte, id node.UnitID) (bool, error)
	// ArmSidecar moves an unlinked page's non-empty in-page run directly
	// into an empty typed sidecar page, links the sidecar at id, and
	// places m in the newly linked empty in-page window; false leaves
	// both unchanged.
	ArmSidecar(c *node.Config, page []byte, side []byte, id node.UnitID, sc *node.Scratch, m node.Msg) (bool, error)
	// CanSpill reports in O(1) from run headers whether SpillMessage can
	// fit page's in-page run into side and m into page's emptied window.
	CanSpill(c *node.Config, page []byte, side []byte, m node.Msg) (bool, error)
	// RelinkSidecar updates the linked sidecar's id in place — the
	// COW shadow of a sidecar changes its id, not its contents.
	RelinkSidecar(c *node.Config, page []byte, id node.UnitID) (bool, error)
	// SpillMessage merges the full in-page run into the sidecar run
	// (older side first on equal keys) and lands m in the emptied
	// window; false — nothing mutated — when the sidecar cannot absorb
	// the spill: the tree must drain.
	SpillMessage(c *node.Config, page []byte, side []byte, sc *node.Scratch, m node.Msg) (bool, error)
	// ValidateMessages checks every structural fact Validate checks and,
	// in the same run walk, checks each buffered message with check when
	// non-nil.
	ValidateMessages(c *node.Config, page []byte, check func(node.Msg) error) error
	// VerifyQuiescent checks in a single flat pass that a buffered branch
	// page on a quiescent read or cursor descent (and, when child is true,
	// beneath a quiescent parent) has valid trailer geometry and carries
	// neither a linked sidecar nor any in-page message.
	VerifyQuiescent(c *node.Config, page []byte, child bool) error
}

// PageReader is the tree's read seam: unit-run bytes by id. A nil
// return means the range is not readable in this view — beyond the
// allocation frontier, the meta head, or past the file extent — and the
// tree turns it into a corruption error, never a fault. The tree reads
// node frames as runUnits-long runs and extent content as unit runs;
// the provider is geometry-blind — the run length always comes from
// the caller.
type PageReader interface {
	// Readable reports whether n consecutive units starting at first lie
	// inside the view's readable bounds without decoding or decrypting
	// their bytes.
	Readable(first node.UnitID, n int) bool
	// Run returns n consecutive units starting at first as one
	// contiguous borrowed slice; nil when any unit of the run is not
	// readable or fails frame decryption.
	Run(first node.UnitID, n int) []byte
	// Frame returns the verified (and, when encrypted, decrypted) n-unit
	// frame starting at first.
	Frame(first node.UnitID, n int) ([]byte, error)
	// ReadJudged copies and re-verifies (or directly decrypts and
	// authenticates) frame first+n into dst, bypassing per-version read
	// and plaintext caches. A walk whose outcome retires, relocates, or
	// shadows pages reads page names only from judged frames.
	ReadJudged(dst []byte, first node.UnitID, n int) ([]byte, error)
	// ExtentBody returns the follower payload of overflow run head (hb is
	// its verified 0x06 head page) for length bytes.
	ExtentBody(head node.UnitID, hb []byte, length uint64) ([]byte, error)
	// ExtentBodyJudged copies and re-verifies (or directly decrypts and
	// authenticates) the follower payload of overflow run head into dst,
	// bypassing per-version read and plaintext caches.
	ExtentBodyJudged(dst []byte, head node.UnitID, hb []byte, length uint64) ([]byte, error)
	// RunVerified and MarkRunVerified are the once-per-version dedup for
	// unencrypted extent run digests, keyed by head page.
	RunVerified(head node.UnitID) bool
	MarkRunVerified(head node.UnitID)
}

// PageWriter is the tree's write seam: copy-on-write allocation over
// PageReader. The pager satisfies it; the tree threads one explicit
// handle per write transaction — no globals.
type PageWriter interface {
	PageReader
	// Writable returns frame id's buffer when the frame may be mutated
	// in place — allocated in the open batch after the last savepoint and
	// carrying no digest-exempt overflow follower units — and nil
	// otherwise (committed frames, savepoint-frozen frames, partial
	// multi-unit overlaps, and overflow followers must not be mutated as
	// frames).
	Writable(id node.UnitID, n int) []byte
	// MaxAllocEpoch reports the highest batch allocation epoch among the
	// units in [first, first+n): 0 when every unit is committed (outside
	// the open batch's dirty set), 1 when at least one unit was allocated
	// earlier in the open batch and frozen by a savepoint while none was
	// allocated after the last savepoint, and 2 when at least one unit
	// was allocated after the last savepoint (including digest-exempt
	// overflow followers). Non-positive n returns 0.
	MaxAllocEpoch(first node.UnitID, n int) uint8
	// Shadow allocates a fresh n-unit frame and copies frame id's bytes
	// into its writable buffer: the copy-on-write primitive. The caller
	// re-points the parent and retires the source run.
	Shadow(id node.UnitID, n int) (node.UnitID, []byte, error)
	// AllocFrames allocates frames consecutive node frames of
	// frameUnits units each — one contiguous run — returning the first
	// id and one writable buffer for the whole run. Each frame carries
	// its own trailing digest, stamped at commit.
	AllocFrames(frames, frameUnits int) (node.UnitID, []byte)
	// AllocWindowFrames is AllocFrames whose buffer is the file mapping
	// under a write window — the fresh-region path for builders
	// producing whole frames (bulk load), saving the slab copy.
	// ok=false means the provider cannot (platform, build, alignment)
	// and nothing was allocated; the caller falls back to AllocFrames
	// with identical semantics. The buffer is writable only until the
	// batch commits, aborts, or rolls back past the allocation.
	AllocWindowFrames(frames, frameUnits int) (node.UnitID, []byte, bool)
	// AllocExtent allocates an overflow run for contentLen extent bytes:
	// a head page plus enough follower pages, returning the head id, the
	// head's page buffer, and the content buffer spanning exactly the
	// followers. The provider exempts the followers from trailing page
	// digests — they are raw content end to end.
	AllocExtent(contentLen uint64) (head node.UnitID, headBuf, content []byte)
	// Retire hands over pages the new state no longer references —
	// shadowed sources and unreferenced extent runs. Retires are
	// batch-scoped: discarded on abort and rolled back with a savepoint,
	// handed to reclamation's epoch accounting only when the batch
	// commits — a sticky retire would mark pages the durable state still
	// references. Dropping a page instead of retiring it is a leak.
	Retire(ids ...node.UnitID)
	// RetireRun retires n consecutive units starting at first with
	// Retire's batch-scoped semantics and no variadic slice allocation.
	RetireRun(first node.UnitID, n int)
}
