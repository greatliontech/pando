package tree

import (
	"bytes"
	"fmt"

	"github.com/greatliontech/pando/internal/node"
)

// ErrUnsorted reports a bulk-load source that yielded a key not strictly
// above its predecessor.
const ErrUnsorted Error = "pando: bulk-load input not strictly ascending"

// loadRun is the page count of one fresh-region run the loader draws
// pages from: large enough that a load's leaves land physically
// contiguous in long stretches and the per-run syscalls (fallocate,
// mprotect) amortize, small enough that the unused tail of the last
// run — retired at the end — stays negligible.
const loadRun = 32

// Load replaces the tree's contents with the sorted stream next yields
// — key/value pairs in strictly ascending key order, key and val valid
// only until the following call; ok=false ends the stream. The tree is
// built bottom-up: leaves are packed in stream order into fresh-region
// runs (through map-write windows where the platform offers them,
// slab buffers otherwise), each level's pages promote their boundary
// separators to the level above, and the root is set only when the
// stream ends — nothing about the build is reachable before then. Any
// prior contents are dropped first (retired by structural walk); a
// source error, an out-of-order key, or a structural failure poisons
// the tree, whose only continuation is the batch rollback.
//
// A loaded tree is byte-for-byte a valid tree of the declared layouts
// (buffered branches carry empty buffers), indistinguishable to readers
// from one built by puts of the same pairs except in page fill and
// physical placement.
func (t *Tree) Load(next func() (key, val []byte, ok bool, err error)) error {
	if err := t.writable(); err != nil {
		return err
	}
	if err := t.gate(); err != nil {
		return err
	}
	if t.root != 0 {
		if err := t.Drop(); err != nil {
			return err
		}
	}
	// Every cached position into the old state is meaningless; the
	// build below allocates only, so the cache and hint stay off until
	// the next descent.
	t.gen++
	t.clearHint()
	t.wcValid = false

	ld := loader{t: t}
	root, err := ld.run(next)
	if err != nil {
		return t.poison(err)
	}
	t.root = root
	t.dirty = true
	t.rootMaxEpoch = 2
	return nil
}

// loader is one bulk build: a page source over fresh-region runs and a
// stack of levels, level 0 the leaves.
type loader struct {
	t *Tree

	// The current run: pages handed out sequentially; the tail left
	// unused at the end is retired.
	runFirst node.UnitID
	runBuf   []byte
	runUsed  int

	levels []*loadLevel
	prev   []byte // last key seen (order check), copied
	sepBuf []byte // transient separator scratch copied into parent arena
	count  int    // keys consumed
}

// loadLevel is one level's build state. Level 0 accumulates entries;
// levels above accumulate separators. Each keeps one in-progress page:
// a page is provisional while every pending item still fits and final
// once an item does not — so pages are as full as the layout allows.
type loadLevel struct {
	pageID node.UnitID
	page   []byte
	target int // raw-byte threshold that triggers a build attempt
	// ratio is raw bytes per page byte observed on the last finalized
	// page (prefix compression makes it exceed 1); the next target
	// starts just above it so the first build attempt overflows and
	// pages are built once, not provisionally rebuilt.
	ratio float64

	arena    []byte
	arenaAlt []byte
	raw      int

	// Level 0. Keys and inline values are copied into arena; entries
	// reference it. A finalized page's remainder moves to arenaAlt and
	// swaps without reallocating.
	ents       []node.Entry
	entsAlt    []node.Entry
	lastKeyBuf []byte
	// The last entry of the previously finalized leaf and the first of
	// the current one, copied: they derive the separator between them.
	lastPrev node.Entry
	havePrev bool

	// Levels >= 1: seps[0] is the page's below-first child, its Key the
	// separator the page promotes to the parent (nil for the level's
	// first page); seps[1:] are the page's separators.
	seps    []node.Sep
	sepsAlt []node.Sep
}

func (ld *loader) run(next func() (key, val []byte, ok bool, err error)) (node.UnitID, error) {
	t := ld.t
	ld.prev = make([]byte, 0, 64)
	ld.levels = make([]*loadLevel, 0, 8)
	ld.levels = append(ld.levels, &loadLevel{
		target: t.cfg.PageSize,
		arena:  make([]byte, 0, 2*t.cfg.PageSize),
		ents:   make([]node.Entry, 0, max(16, t.cfg.PageSize/24)),
	})
	for {
		key, val, ok, err := next()
		if err != nil {
			return 0, err
		}
		if !ok {
			break
		}
		if ld.count > 0 && bytes.Compare(key, ld.prev) <= 0 {
			return 0, fmt.Errorf("%w: key %q after %q", ErrUnsorted, key, ld.prev)
		}
		ld.prev = append(ld.prev[:0], key...)
		ld.count++
		e, err := t.buildEntry(key, val)
		if err != nil {
			return 0, err
		}
		if err := ld.addEntry(e); err != nil {
			return 0, err
		}
	}
	root, err := ld.finish()
	if err != nil {
		return 0, err
	}
	ld.retireTail()
	return root, nil
}

// nextPage hands out the next page of the current run, opening a new
// run when the current one is exhausted.
func (ld *loader) nextPage() (node.UnitID, []byte, error) {
	if ld.runBuf == nil || ld.runUsed == loadRun {
		ld.retireTail()
		ps := ld.t.cfg.PageSize
		id, buf, ok := ld.t.w.AllocWindowFrames(loadRun, ld.t.runUnits)
		if !ok {
			id, buf = ld.t.w.AllocFrames(loadRun, ld.t.runUnits)
		}
		ld.t.countUnits(loadRun*ld.t.runUnits, kindBulk)
		if len(buf) != loadRun*ps {
			return 0, nil, fmt.Errorf("%w: run buffer %d bytes for %d pages", ErrCorrupt, len(buf), loadRun)
		}
		ld.runFirst, ld.runBuf, ld.runUsed = id, buf, 0
	}
	ps := ld.t.cfg.PageSize
	i := ld.runUsed
	ld.runUsed++
	return ld.runFirst + node.UnitID(i*ld.t.runUnits), ld.runBuf[i*ps : (i+1)*ps], nil
}

// retireTail hands the current run's unused pages to reclamation:
// allocated, never referenced. Conservation needs them listed.
func (ld *loader) retireTail() {
	if ld.runBuf == nil {
		return
	}
	for i := ld.runUsed; i < loadRun; i++ {
		ld.t.retireNode(ld.runFirst + node.UnitID(i*ld.t.runUnits))
	}
	ld.runBuf, ld.runUsed = nil, 0
}

// addEntry appends e (key and inline value copied) to level 0 and
// builds leaves as they fill.
func (ld *loader) addEntry(e node.Entry) error {
	l := ld.levels[0]
	c := node.Entry{KeyExt: e.KeyExt, ValExt: e.ValExt}
	ko := len(l.arena)
	l.arena = append(l.arena, e.Key...)
	c.Key = l.arena[ko:len(l.arena):len(l.arena)]
	if e.ValExt == nil {
		vo := len(l.arena)
		l.arena = append(l.arena, e.Val...)
		c.Val = l.arena[vo:len(l.arena):len(l.arena)]
	}
	l.ents = append(l.ents, c)
	l.raw += len(c.Key) + len(c.Val) + 16
	for l.raw >= l.target {
		if l.page == nil {
			id, page, err := ld.nextPage()
			if err != nil {
				return err
			}
			l.pageID, l.page = id, page
		}
		n := ld.t.leaf.Build(&ld.t.cfg, l.page, l.ents)
		if n == 0 {
			return fmt.Errorf("%w: entry does not fit an empty leaf", ErrCorrupt)
		}
		if n == len(l.ents) {
			// Everything fits: provisional. Grow the threshold so the
			// next attempt has a real chance of overflowing.
			l.target *= 2
			return nil
		}
		n, err := ld.trimLeafLogical(l, n)
		if err != nil {
			return err
		}
		if err := ld.finalizeLeaf(n); err != nil {
			return err
		}
	}
	return nil
}

// trimLeafLogical backs off a leaf cut inside a single logical key's
// version run to the last distinct-logical-key boundary whenever one
// exists on the page (REQ-format-separator-truncation), leaving n
// unchanged only when one logical key's versions fill the entire leaf.
func (ld *loader) trimLeafLogical(l *loadLevel, n int) (int, error) {
	w := ld.t.cfg.SuffixWidth
	if w <= 0 || n <= 1 || n >= len(l.ents) || !node.SameLogicalKey(l.ents[n-1].Key, l.ents[n].Key, w) {
		return n, nil
	}
	for k := n - 1; k >= 1; k-- {
		if !node.SameLogicalKey(l.ents[k-1].Key, l.ents[k].Key, w) {
			if ld.t.leaf.Build(&ld.t.cfg, l.page, l.ents[:k]) != k {
				return 0, fmt.Errorf("%w: leaf prefix %d of %d failed to rebuild", ErrCorrupt, k, n)
			}
			return k, nil
		}
	}
	return n, nil
}

// nextTarget derives a level's next build threshold from the raw bytes
// its last page consumed: slightly above the observed ratio, so the
// next first attempt overflows; never below one page.
func (l *loadLevel) nextTarget(pageSize, consumedRaw int) {
	l.ratio = float64(consumedRaw) / float64(pageSize)
	l.target = max(pageSize, int(l.ratio*float64(pageSize)*1.05)+64)
}

// finalizeLeaf closes level 0's page over its first n pending entries:
// promotes the leaf to level 1 and carries the remainder into the
// alternate arena and entry slice.
func (ld *loader) finalizeLeaf(n int) error {
	l := ld.levels[0]
	if err := ld.promote(0, l.ents[0], l.pageID); err != nil {
		return err
	}
	// The last entry's key must outlive the arena swap below (separator
	// derivation inspects only Key and KeyExt).
	last := l.ents[n-1]
	l.lastKeyBuf = append(l.lastKeyBuf[:0], last.Key...)
	if l.lastKeyBuf == nil {
		l.lastKeyBuf = []byte{}
	}
	last.Key = l.lastKeyBuf
	last.Val = nil
	l.lastPrev, l.havePrev = last, true
	consumed := l.raw
	rem := len(l.ents) - n
	rest := l.entsAlt[:0]
	if cap(rest) < rem {
		rest = make([]node.Entry, rem, max(rem, cap(l.ents)))
	} else {
		rest = rest[:rem]
	}
	copy(rest, l.ents[n:])
	arena := l.arenaAlt[:0]
	if cap(arena) == 0 {
		arena = make([]byte, 0, max(len(l.arena)/2+4096, ld.t.cfg.PageSize*2))
	}
	l.raw = 0
	for i := range rest {
		e := &rest[i]
		ko := len(arena)
		arena = append(arena, e.Key...)
		e.Key = arena[ko:len(arena):len(arena)]
		if e.ValExt == nil {
			vo := len(arena)
			arena = append(arena, e.Val...)
			e.Val = arena[vo:len(arena):len(arena)]
		}
		l.raw += len(e.Key) + len(e.Val) + 16
	}
	consumed -= l.raw
	clear(l.ents)
	l.ents, l.entsAlt = rest, l.ents[:0]
	l.arena, l.arenaAlt = arena, l.arena[:0]
	l.nextTarget(ld.t.cfg.PageSize, consumed)
	l.page, l.pageID = nil, 0
	return nil
}

// promote hands a finalized page at level lv to level lv+1 as a child.
// The child's separator is derived from the previous page's last key
// and this page's first — for leaves via the entry pair (shortest key
// strictly above the last, at most the first), for branches from the
// separator the page's below-first slot carried.
func (ld *loader) promote(lv int, first node.Entry, id node.UnitID) error {
	var sep node.Sep
	if lv == 0 {
		l := ld.levels[0]
		if l.havePrev {
			s, err := ld.t.separatorInto(ld.sepBuf[:0], l.lastPrev, first)
			if err != nil {
				return err
			}
			ld.sepBuf = s.Key[:0]
			sep = s
		}
	} else {
		sep = node.Sep{Key: first.Key, KeyExt: first.KeyExt}
	}
	sep.Ptr = id
	return ld.addSep(lv+1, sep)
}

// addSep appends a child separator to level lv (creating the level)
// and builds branch pages as they fill. The first separator of a
// level's first page carries a nil key: that child is the level's
// below-first pointer with no separator above it.
func (ld *loader) addSep(lv int, s node.Sep) error {
	for len(ld.levels) <= lv {
		ld.levels = append(ld.levels, &loadLevel{
			target: ld.t.cfg.PageSize,
			arena:  make([]byte, 0, 2*ld.t.cfg.PageSize),
			seps:   make([]node.Sep, 0, max(16, ld.t.cfg.PageSize/24)),
		})
	}
	l := ld.levels[lv]
	if s.Key != nil {
		if cap(l.arena) == 0 {
			l.arena = make([]byte, 0, ld.t.cfg.PageSize*2)
		}
		ko := len(l.arena)
		l.arena = append(l.arena, s.Key...)
		s.Key = l.arena[ko:len(l.arena):len(l.arena)]
	}
	l.seps = append(l.seps, s)
	l.raw += len(s.Key) + 24
	for l.raw >= l.target && len(l.seps) > 1 {
		n := ld.t.fitPackedBranch(l.seps[1:])
		if n == 0 {
			return fmt.Errorf("%w: separator does not fit an empty branch", ErrCorrupt)
		}
		if n == len(l.seps)-1 {
			l.target *= 2
			return nil
		}
		if err := ld.finalizeBranch(lv, n, false); err != nil {
			return err
		}
	}
	return nil
}

// finalizeBranch closes level lv's page holding seps[0] as ptr0 and
// seps[1:n+1] as separators; seps[n+1] heads the next page. A page is
// never closed leaving exactly one separator behind: it spares one
// instead — combined with every page fitting at least two separators
// (the inline threshold's guarantee), no level can end with a lone
// child, which is what lets finish treat that state as corruption.
func (ld *loader) finalizeBranch(lv, n int, alreadyBuilt bool) error {
	l := ld.levels[lv]
	spare := false
	if len(l.seps)-(n+1) == 1 && n > 1 {
		n--
		spare = true
	}
	if l.page == nil {
		id, page, err := ld.nextPage()
		if err != nil {
			return err
		}
		l.pageID, l.page = id, page
		alreadyBuilt = false
	}
	if spare {
		if ld.t.branch.Build(&ld.t.cfg, l.page, l.seps[1:n+1], l.seps[0].Ptr) != n {
			return fmt.Errorf("%w: branch subset failed to rebuild", ErrCorrupt)
		}
	} else if !alreadyBuilt {
		if ld.t.packBranch(l.page, l.seps[1:n+1], l.seps[0].Ptr) != n {
			return fmt.Errorf("%w: branch subset failed to build", ErrCorrupt)
		}
	}
	if err := ld.t.recomputeBranchBounds(l.pageID, l.page); err != nil {
		return err
	}
	head := l.seps[0]
	if err := ld.promote(lv, node.Entry{Key: head.Key, KeyExt: head.KeyExt}, l.pageID); err != nil {
		return err
	}
	consumed := l.raw
	rem := len(l.seps) - (n + 1)
	rest := l.sepsAlt[:0]
	if cap(rest) < rem {
		rest = make([]node.Sep, rem, max(rem, cap(l.seps)))
	} else {
		rest = rest[:rem]
	}
	copy(rest, l.seps[n+1:])
	arena := l.arenaAlt[:0]
	if cap(arena) == 0 {
		arena = make([]byte, 0, ld.t.cfg.PageSize*2)
	}
	l.raw = 0
	for i := range rest {
		s := &rest[i]
		if s.Key != nil {
			ko := len(arena)
			arena = append(arena, s.Key...)
			s.Key = arena[ko:len(arena):len(arena)]
		}
		l.raw += len(s.Key) + 24
	}
	consumed -= l.raw
	clear(l.seps)
	l.seps, l.sepsAlt = rest, l.seps[:0]
	l.arena, l.arenaAlt = arena, l.arena[:0]
	l.nextTarget(ld.t.cfg.PageSize, consumed)
	l.page, l.pageID = nil, 0
	return nil
}

// finish flushes every level bottom-up and returns the root: the sole
// page of the highest level. An empty stream yields root 0.
func (ld *loader) finish() (node.UnitID, error) {
	l0 := ld.levels[0]
	if len(l0.ents) == 0 && len(ld.levels) == 1 {
		return 0, nil
	}
	// Level 0: build the remaining entries into as many leaves as they
	// take.
	for len(l0.ents) > 0 {
		if l0.page == nil {
			id, page, err := ld.nextPage()
			if err != nil {
				return 0, err
			}
			l0.pageID, l0.page = id, page
		}
		n := ld.t.leaf.Build(&ld.t.cfg, l0.page, l0.ents)
		if n == 0 {
			return 0, fmt.Errorf("%w: entry does not fit an empty leaf", ErrCorrupt)
		}
		if n == len(l0.ents) && len(ld.levels) == 1 && !l0.havePrev {
			// A single leaf holds everything: it is the root.
			return l0.pageID, nil
		}
		if n < len(l0.ents) {
			var err error
			n, err = ld.trimLeafLogical(l0, n)
			if err != nil {
				return 0, err
			}
		}
		if err := ld.finalizeLeaf(n); err != nil {
			return 0, err
		}
	}
	// Levels above: each flushes its remainder — a full build of what
	// is pending returns the root at the top level and promotes one
	// separator otherwise; a level can never end with a lone child (see
	// the loud check below), so those are the only endings.
	for lv := 1; lv < len(ld.levels); lv++ {
		l := ld.levels[lv]
		for len(l.seps) > 1 {
			if l.page == nil {
				id, page, err := ld.nextPage()
				if err != nil {
					return 0, err
				}
				l.pageID, l.page = id, page
			}
			n := ld.t.packBranch(l.page, l.seps[1:], l.seps[0].Ptr)
			if n == 0 {
				return 0, fmt.Errorf("%w: separator does not fit an empty branch", ErrCorrupt)
			}
			if n == len(l.seps)-1 {
				if err := ld.t.recomputeBranchBounds(l.pageID, l.page); err != nil {
					return 0, err
				}
				if lv == len(ld.levels)-1 {
					return l.pageID, nil
				}
				if err := ld.promote(lv, node.Entry{Key: l.seps[0].Key, KeyExt: l.seps[0].KeyExt}, l.pageID); err != nil {
					return 0, err
				}
				l.seps = nil
				break
			}
			if err := ld.finalizeBranch(lv, n, true); err != nil {
				return 0, err
			}
		}
		// A level cannot end holding a lone child: every page fits two
		// worst-case separators (the inline threshold is derived to
		// guarantee it), so finalizeBranch's spare-one adjustment always
		// applies where a remainder of one could otherwise arise, and
		// the level loop's endings are the full-build returns above.
		// Falling through with residue is therefore corruption-grade —
		// loud, not silently handled.
		if len(l.seps) != 0 {
			return 0, fmt.Errorf("%w: bulk load level %d ended with %d separators", ErrCorrupt, lv, len(l.seps))
		}
	}
	return 0, fmt.Errorf("%w: bulk load finished without a root", ErrCorrupt)
}
