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
// plus id times page size, no indirection.
//
// Allocation is a high-water mark handing out contiguous page ranges
// (bulk builders and parallel apply both need runs, so single-page
// allocation is just a run of one). Free-page reuse arrives with epochs
// and the retired-page log; until then the file is append-allocated and
// every committed state stays intact by construction.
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

	"github.com/zeebo/xxh3"

	"github.com/greatliontech/pando/internal/file"
	"github.com/greatliontech/pando/internal/node"
)

var le = binary.LittleEndian

// Options configures Open.
type Options struct {
	// PageSize is fixed at creation and immutable for the database's
	// lifetime; on an existing file it must match or be zero.
	PageSize int
	// MaxSize bounds the mapping (virtual address space is the only
	// cost). Immutable and generous by default: 1 TiB.
	MaxSize int64
	// Checksums enables page digests at creation: every committed node
	// page carries a trailing XXH3-64 over the bytes before it, written
	// at commit and verified via VerifyPage. A creation property,
	// recorded in the meta flags; reopening adopts the file's setting.
	Checksums bool
	// vfs overrides the OS implementation (tests inject faults).
	vfs vfs
}

const (
	defaultPageSize = 4096
	defaultMaxSize  = 1 << 40

	// metaPages is the file's fixed head: two alternating meta slots,
	// one page each (slot bytes at each page's start).
	metaPages = 2
)

// Pager is one open database file. The zero value is not usable; Open
// constructs it. Not safe for concurrent mutation: the engine's write
// path is single-writer by design, and read snapshots arrive with the
// epoch machinery.
type Pager struct {
	f        vfs
	m        []byte // the read-only mapping, [0, MaxSize)
	pageSize int
	maxSize  int64
	fileSize int64 // current file length (covers committed pages)

	meta file.Meta // the last durable commit's meta

	checksums bool

	highWater node.PageID // first unallocated page id
	frozen    node.PageID // savepoint frontier: batch pages below it shadow, not mutate
	dirty     map[node.PageID][]byte
	slab      [][]byte                 // dirty buffers of the open batch
	runs      map[node.PageID][]byte   // whole-run buffers by first id (batch-local Run lookup)
	exempt    map[node.PageID]struct{} // overflow followers: no trailing page digest
	extHeads  []node.PageID            // overflow heads of the open batch
	retired   []node.PageID            // pages the batch unreferenced (future retired-page log)
	pool      [][]byte                 // recycled single-page buffers (contents undefined)

	pageVerified verifiedSet // trailing page digests checked this open
	runVerified  verifiedSet // extent run digests checked this open, by head id

	// snaps is the epoch list: every published snapshot, seq-ascending,
	// drained from the head as pins release. The tail is the newest
	// published state and is never drained — a pin can land on it at any
	// moment without failing revalidation, so only its successor's
	// publication makes it drainable. Owned by the write path's
	// goroutine; readers touch only the Snaps' atomics.
	snaps []*Snap

	// anchor is the seq of the newest meta slot whose data and slot
	// barriers both returned — the reclaim floor's durable term. Equal
	// to meta.Seq while every commit syncs; the anchored sync mode makes
	// it lag.
	anchor uint64
}

// poisonRecycled, set by the test harness, fills pool-hit buffers with
// 0xAA so a zero-assuming caller fails deterministically.
var poisonRecycled = false

// ErrPageDigest reports a page whose stored digest does not match its
// bytes: corruption between commit and read.
var ErrPageDigest = errors.New("pager: page digest mismatch")

// Open maps path and recovers the most recent durable commit. A fresh
// file is initialized with an empty database (root 0).
func Open(path string, opt Options) (*Pager, error) {
	if opt.PageSize == 0 {
		opt.PageSize = defaultPageSize
	}
	if opt.MaxSize == 0 {
		opt.MaxSize = defaultMaxSize
	}
	v := opt.vfs
	if v == nil {
		osv, err := openOSVFS(path)
		if err != nil {
			return nil, err
		}
		v = osv
	}
	size, err := v.Size()
	if err != nil {
		return nil, err
	}
	p := &Pager{
		f:         v,
		pageSize:  opt.PageSize,
		maxSize:   opt.MaxSize,
		fileSize:  size,
		checksums: opt.Checksums,
		dirty:     map[node.PageID][]byte{},
		runs:      map[node.PageID][]byte{},
		exempt:    map[node.PageID]struct{}{},
	}
	if size == 0 {
		if err := p.initFresh(); err != nil {
			return nil, err
		}
	} else if err := p.recover(); err != nil {
		return nil, err
	}
	if p.m, err = v.Map(p.maxSize); err != nil {
		return nil, err
	}
	p.frozen = p.highWater
	// The recovered (or freshly initialized) meta is durable by
	// construction: it is the anchor until a commit advances it.
	p.anchor = p.meta.Seq
	return p, nil
}

// initFresh writes the initial meta pair for an empty database and makes
// it durable before the first mapping is taken.
func (p *Pager) initFresh() error {
	m := file.Meta{
		Version:   file.FormatVersion,
		PageSize:  uint32(p.pageSize),
		Seq:       0,
		HighWater: metaPages,
		Root:      0,
	}
	if p.checksums {
		m.Flags |= file.FlagChecksums
	}
	if err := p.f.Truncate(int64(metaPages) * int64(p.pageSize)); err != nil {
		return err
	}
	buf := make([]byte, file.SlotSize)
	file.EncodeMeta(buf, m)
	// Both slots start identical: recovery finds seq 0 in either.
	if err := p.f.Pwrite(buf, 0); err != nil {
		return err
	}
	if err := p.f.Pwrite(buf, int64(p.pageSize)); err != nil {
		return err
	}
	if err := p.f.Sync(); err != nil {
		return err
	}
	p.meta = m
	p.fileSize = int64(metaPages) * int64(p.pageSize)
	p.highWater = node.PageID(m.HighWater)
	return nil
}

// recover selects the newest valid meta slot and adopts its state.
// Slot B lives at the file's page size — file state the caller may not
// know. Two cases keep a torn slot from ever letting foreign bytes
// outrank a valid one:
//
// A valid: B's offset is exactly A.PageSize — read only there, never
// probe. Probing past a torn B would reach offsets holding node pages
// (unforgeable: their type byte is never the magic's first byte) but
// also headerless overflow follower bytes, which are consumer content
// and could carry a fabricated slot that outranks A by seq.
//
// A invalid (torn while being replaced): probe the legal power-of-two
// offsets ascending, first valid slot wins, requiring the slot's own
// PageSize to equal its offset. Every offset below the true page size
// falls in meta page 0's zero tail (only SlotSize bytes are ever
// written at offset 0) and cannot decode valid, so an intact true B is
// reached before any forge-capable offset; the PageSize==offset check
// confines the residue to deliberate forgery in a both-slots-torn file
// — the corruption-detection posture, tightening further when digests
// land.
func (p *Pager) recover() error {
	a := make([]byte, file.SlotSize)
	if err := p.readAt(a, 0); err != nil {
		return err
	}
	b := make([]byte, file.SlotSize)
	sawOtherVersion := uint32(0)
	if ma, okA := file.DecodeMeta(a); okA &&
		ma.PageSize >= 4096 && ma.PageSize <= 65536 {
		if err := p.readAt(b, int64(ma.PageSize)); err != nil {
			return err
		}
	} else {
		for ps := int64(4096); ps <= 65536; ps <<= 1 {
			if err := p.readAt(b, ps); err != nil {
				return err
			}
			if m, ok := file.DecodeMeta(b); ok && int64(m.PageSize) == ps {
				break
			}
			// Version evidence must survive the clear: a fully-torn slot
			// A beside a future-version slot B should refuse by name,
			// not misdiagnose as torn.
			if isMeta, ver := file.ClassifyMeta(b); isMeta && ver != file.FormatVersion {
				sawOtherVersion = ver
			}
			clear(b)
		}
	}
	m, err := file.Recover(a, b)
	if err != nil {
		// No slot verifies under the current version. If a slot
		// CLASSIFIES as another version (magic + version fields alone —
		// its digest family is that version's, unknowable here), refuse
		// by name instead of misdiagnosing the file as torn
		// (REQ-format-version-gate). Refusal is the conclusion of failed
		// current-version recovery, never a pre-check: a slot torn in
		// its version bytes must not mask a valid sibling slot.
		for _, slot := range [][]byte{a, b} {
			if isMeta, ver := file.ClassifyMeta(slot); isMeta && ver != file.FormatVersion {
				return fmt.Errorf("pager: unrecognized format version %d", ver)
			}
		}
		if sawOtherVersion != 0 {
			return fmt.Errorf("pager: unrecognized format version %d", sawOtherVersion)
		}
		return err
	}
	// Deliberate: when a valid current-version slot exists, an
	// other-version sibling is silently ignored — mixed-version state is
	// crashed-upgrade territory, owned by the upgrade protocol when one
	// is specced; recovery here answers only for whole current-version
	// files.
	_ = sawOtherVersion
	if int(m.PageSize) != p.pageSize {
		if p.pageSize != defaultPageSize {
			return fmt.Errorf("pager: page size %d does not match the file's %d", p.pageSize, m.PageSize)
		}
		p.pageSize = int(m.PageSize)
	}
	p.meta = m
	p.highWater = node.PageID(m.HighWater)
	p.checksums = m.Flags&file.FlagChecksums != 0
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
	// vfs seam has no Pread — recovery happens before Map, so use a
	// short-lived map of the head.
	m, err := p.f.Map(off + int64(len(b)))
	if err != nil {
		return err
	}
	copy(b, m[off:])
	return p.f.Unmap(m)
}

// PageSize reports the database's page size.
func (p *Pager) PageSize() int { return p.pageSize }

// Meta returns the last durable commit's meta.
func (p *Pager) Meta() file.Meta { return p.meta }

// Root returns the last committed root page (0 = empty database).
func (p *Pager) Root() node.PageID { return node.PageID(p.meta.Root) }

// Checksums reports whether page digests are enabled for this file.
func (p *Pager) Checksums() bool { return p.checksums }

// VerifyPage checks a committed page's digest, once per committed page
// version per open — the provider owns the dedup; callers just call. A
// no-op when checksums are disabled or the page is in the open batch
// (its digest is written at commit, and commit marks it verified: the
// bytes hashed are the bytes written).
func (p *Pager) VerifyPage(id node.PageID) error {
	if !p.checksums || p.pageVerified.has(id) {
		return nil
	}
	if _, ok := p.dirty[id]; ok {
		return nil
	}
	b := p.Page(id)
	if b == nil {
		return fmt.Errorf("pager: verify of unreadable page %d", id)
	}
	if xxh3.Hash(b[:p.pageSize-8]) != le.Uint64(b[p.pageSize-8:]) {
		return fmt.Errorf("%w: page %d", ErrPageDigest, id)
	}
	p.pageVerified.set(id)
	return nil
}

// RunVerified reports whether head's extent run digest was already
// checked this open; MarkRunVerified records a successful check. The
// hashing itself lives with the extent reader (the run layout is the
// tree tier's); the provider only owns the once-per-version dedup.
func (p *Pager) RunVerified(head node.PageID) bool { return p.runVerified.has(head) }

// MarkRunVerified records a successful extent-run digest check.
func (p *Pager) MarkRunVerified(head node.PageID) { p.runVerified.set(head) }

// Page returns page id's bytes. Committed pages are borrowed slices of
// the mapping, valid until the pager closes (reclamation tightens this
// to snapshot lifetimes); pages allocated in the open write batch return
// their slab buffers, so the writer reads its own uncommitted pages.
// Out-of-range ids — beyond the allocation frontier, or the meta head —
// return nil: corrupt references yield an error path, never a fault.
func (p *Pager) Page(id node.PageID) []byte {
	if b, ok := p.dirty[id]; ok {
		return b
	}
	if id < metaPages || id >= p.highWater {
		return nil
	}
	off := int64(id) * int64(p.pageSize)
	if off+int64(p.pageSize) > p.fileSize {
		return nil
	}
	return p.m[off : off+int64(p.pageSize)]
}

// AllocRun allocates n physically consecutive pages and returns the
// first id with one contiguous writable buffer for the whole run. The
// buffer is slab memory until commit; the mapping serves it afterwards.
func (p *Pager) AllocRun(n int) (node.PageID, []byte) {
	id := p.highWater
	var buf []byte
	if n == 1 && len(p.pool) > 0 {
		// Recycled buffer, contents undefined — every page initializer
		// (Build, Shadow's copy) overwrites the full page.
		buf = p.pool[len(p.pool)-1]
		p.pool = p.pool[:len(p.pool)-1]
		if poisonRecycled {
			// Tests observe the contents-undefined contract instead of
			// meeting zeros by scheduling luck.
			for i := range buf {
				buf[i] = 0xAA
			}
		}
	} else {
		buf = make([]byte, n*p.pageSize)
	}
	for i := 0; i < n; i++ {
		p.dirty[id+node.PageID(i)] = buf[i*p.pageSize : (i+1)*p.pageSize]
		// A reallocated id is a new page version: its verified state
		// must not carry over (append-only today; load-bearing once
		// reclamation reuses ids).
		p.pageVerified.clear(id + node.PageID(i))
		p.runVerified.clear(id + node.PageID(i))
	}
	p.slab = append(p.slab, buf)
	p.runs[id] = buf
	p.highWater += node.PageID(n)
	return id, buf
}

// AllocPage allocates one page: a run of one.
func (p *Pager) AllocPage() (node.PageID, []byte) {
	id, buf := p.AllocRun(1)
	return id, buf
}

// AllocExtent allocates an overflow run for contentLen extent bytes: a
// head page plus enough followers, the followers exempted from trailing
// page digests — they are raw content end to end, which is what keeps a
// value of any size one contiguous byte range.
func (p *Pager) AllocExtent(contentLen uint64) (node.PageID, []byte, []byte) {
	pages := 1 + int((contentLen+uint64(p.pageSize)-1)/uint64(p.pageSize))
	id, buf := p.AllocRun(pages)
	for i := 1; i < pages; i++ {
		p.exempt[id+node.PageID(i)] = struct{}{}
	}
	p.extHeads = append(p.extHeads, id)
	return id, buf[:p.pageSize], buf[p.pageSize:]
}

// Run returns n consecutive pages starting at first as one contiguous
// borrowed slice. Batch-local runs resolve through their slab buffer
// (first may sit anywhere inside an allocated run); committed runs are
// mapping slices. nil when the run is not readable.
func (p *Pager) Run(first node.PageID, n int) []byte {
	if _, ok := p.dirty[first]; ok {
		// Linear in the batch's run count; an interval index replaces
		// this if extent-heavy batches ever surface it in a profile.
		for start, buf := range p.runs {
			if first >= start && int(first-start)+n <= len(buf)/p.pageSize {
				off := int(first-start) * p.pageSize
				return buf[off : off+n*p.pageSize]
			}
		}
		return nil
	}
	if first < metaPages || first+node.PageID(n) > p.highWater {
		return nil
	}
	off := int64(first) * int64(p.pageSize)
	end := off + int64(n)*int64(p.pageSize)
	if end > p.fileSize {
		return nil
	}
	return p.m[off:end]
}

// Writable returns page id's buffer when the page may be mutated in
// place: allocated in the open batch after the last savepoint.
// Committed pages and savepoint-frozen pages return nil — they are
// shadowed instead, which is what makes savepoint rollback purely
// structural (drop pages above the frontier; nothing below it changed).
func (p *Pager) Writable(id node.PageID) []byte {
	if id < p.frozen {
		return nil
	}
	return p.dirty[id]
}

// Retire hands over pages the new state no longer references. Until the
// retired-page log lands with reclamation this is an accumulator: the
// file is append-allocated and nothing is reused, so every committed
// state stays intact by construction.
func (p *Pager) Retire(ids ...node.PageID) {
	p.retired = append(p.retired, ids...)
}

// Retired exposes the open batch's retire accumulator (testing and,
// later, the reclamation feed).
func (p *Pager) Retired() []node.PageID { return p.retired }

// Savepoint marks a rollback point inside the open batch.
type Savepoint struct {
	hw      node.PageID
	slabLen int
	retLen  int
	extLen  int
	frozen  node.PageID
}

// Save opens a savepoint: pages allocated before it freeze (mutating
// them now shadows), so rolling back is dropping every page allocated
// after it.
func (p *Pager) Save() Savepoint {
	sp := Savepoint{hw: p.highWater, slabLen: len(p.slab), retLen: len(p.retired), extLen: len(p.extHeads), frozen: p.frozen}
	p.frozen = p.highWater
	return sp
}

// RollbackTo discards everything allocated after sp: dirty pages, runs,
// digest exemptions, and retire records. State below the savepoint is
// untouched — the freeze guaranteed no in-place mutation crossed it.
func (p *Pager) RollbackTo(sp Savepoint) {
	for id := sp.hw; id < p.highWater; id++ {
		delete(p.dirty, id)
		delete(p.exempt, id)
		delete(p.runs, id)
	}
	for _, b := range p.slab[sp.slabLen:] {
		if len(b) == p.pageSize {
			p.pool = append(p.pool, b)
		}
	}
	p.slab = p.slab[:sp.slabLen]
	p.retired = p.retired[:sp.retLen]
	p.extHeads = p.extHeads[:sp.extLen]
	p.highWater = sp.hw
	p.frozen = sp.frozen
}

// Shadow allocates a fresh page and copies id's current bytes into its
// writable buffer: the copy-on-write primitive — a mutation writes its
// result into freshly allocated pages and every committed state remains
// intact. The source may be a committed page or an open-batch page; the
// caller re-points its parent, and retiring the source belongs to the
// reclamation machinery. An unreadable source errors, never faults.
func (p *Pager) Shadow(id node.PageID) (node.PageID, []byte, error) {
	src := p.Page(id)
	if src == nil {
		return 0, nil, fmt.Errorf("pager: shadow of unreadable page %d", id)
	}
	nid, buf := p.AllocPage()
	copy(buf, src)
	return nid, buf, nil
}

// Commit makes the batch durable and publishes root as the new committed
// state: grow to the frontier, write pages, barrier, compose and write
// the alternating meta slot, barrier. On error the file may hold
// unreachable garbage past the old state but the old state itself is
// intact — recovery selects it — and the batch stays open: the caller
// may retry Commit (idempotent recomposition from the unchanged meta;
// digest stamping rewrites the same trailer bytes) or Abort back to the
// committed frontier. Digests are stamped in place into the batch
// buffers — outside the node layouts' content region — and the buffers
// are pager-owned again after Commit or Abort returns: the mapping
// serves committed pages, and reused buffers carry undefined contents.
func (p *Pager) Commit(root node.PageID) error {
	need := int64(p.highWater) * int64(p.pageSize)
	if need > p.maxSize {
		return fmt.Errorf("pager: allocation frontier %d exceeds MaxSize %d", need, p.maxSize)
	}
	if need > p.fileSize {
		// Space failures surface here, before any page write: commit
		// never fails mid-flight for space.
		if err := p.f.Truncate(need); err != nil {
			return err
		}
		p.fileSize = need
	}
	for id, b := range p.dirty {
		if p.checksums {
			if _, follower := p.exempt[id]; !follower {
				// The trailing 8 bytes are the page digest over
				// everything before them; the node layouts reserve them.
				// Overflow followers are exempt: their trailing bytes
				// are extent content.
				le.PutUint64(b[p.pageSize-8:], xxh3.Hash(b[:p.pageSize-8]))
			}
		}
		if err := p.f.Pwrite(b, int64(id)*int64(p.pageSize)); err != nil {
			return err
		}
	}
	if err := p.f.Sync(); err != nil {
		return err
	}
	// The meta slot is composed only after the data barrier: it never
	// names state that might not be durable.
	m := p.meta
	m.Seq++
	m.HighWater = uint64(p.highWater)
	m.Root = uint64(root)
	buf := make([]byte, file.SlotSize)
	file.EncodeMeta(buf, m)
	slotOff := int64(m.Seq%metaPages) * int64(p.pageSize)
	if err := p.f.Pwrite(buf, slotOff); err != nil {
		return err
	}
	if err := p.f.Sync(); err != nil {
		return err
	}
	p.meta = m
	// Both barriers returned: this commit's meta is the anchor — the
	// reclaim floor's durable term (the anchored sync mode will advance
	// this only at checkpoints).
	p.anchor = m.Seq
	if p.checksums {
		// The batch's pages were hashed from the very buffers just
		// written, and its extent runs were stamped at build: verified
		// by construction. Exempt followers get marked too — harmless
		// (nothing calls VerifyPage on a follower; the mark only rides
		// that invariant).
		for id := range p.dirty {
			p.pageVerified.set(id)
		}
		for _, h := range p.extHeads {
			p.runVerified.set(h)
		}
	}
	p.recycle()
	return nil
}

// recycle reclaims the batch's single-page buffers for reuse and drops
// the batch state.
func (p *Pager) recycle() {
	for _, b := range p.slab {
		if len(b) == p.pageSize {
			p.pool = append(p.pool, b)
		}
	}
	p.dirty = map[node.PageID][]byte{}
	p.runs = map[node.PageID][]byte{}
	p.exempt = map[node.PageID]struct{}{}
	p.extHeads = nil
	p.retired = nil
	p.slab = nil
	p.frozen = p.highWater
}

// Abort discards the open batch: allocation rolls back to the committed
// frontier and every slab buffer is dropped. Nothing durable changed.
func (p *Pager) Abort() {
	p.highWater = node.PageID(p.meta.HighWater)
	p.recycle()
}

// Close unmaps and closes the file. Open batches are discarded.
func (p *Pager) Close() error {
	if p.m != nil {
		if err := p.f.Unmap(p.m); err != nil {
			return err
		}
		p.m = nil
	}
	return p.f.Close()
}
