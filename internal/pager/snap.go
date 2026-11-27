package pager

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"sync/atomic"

	"github.com/zeebo/xxh3"

	"github.com/greatliontech/pando/internal/file"
	"github.com/greatliontech/pando/internal/node"
)

// Snap is an immutable read view of one committed state: the mapping,
// the commit's meta, and nothing shared with the write path — readers
// never observe the open batch and never touch mutable pager state, so
// snapshots are safe against a concurrently running writer. A reader
// holds a Snap pinned (Acquire/Release) for as long as it dereferences
// borrowed slices: the reclaim floor never passes a pinned seq, so the
// pages the pinned state references are never rewritten underneath it.
type Snap struct {
	m        []byte
	fileSize int64
	// live mirrors the pager's current file length: a release after
	// this snapshot was pinned can shrink the file below fileSize,
	// and a CORRUPT page reference into the shrunk gap must fail the
	// nil-guard rather than dereference the mapping past EOF. Every
	// page this snapshot legitimately references sits below the
	// shrunk size by the reclaim-floor argument, so the clamp never
	// rejects a valid read.
	live       *atomic.Int64
	highWater  node.UnitID
	meta       file.Meta
	checksums  bool
	cipher     *file.Cipher
	plainCache *plainCache
	// prefetch, when non-nil, advises an imminent read of a
	// multi-page run region (Options.Hints.Prefetch).
	prefetch func([]byte)

	// refs counts live pins across pinStripes cache-line-padded
	// stripes: one pin per read (the DNS shape) makes a single
	// counter a shared line at high QPS. Pinning follows
	// pin-then-revalidate: after Acquire, the reader re-loads the
	// newest published Snap and, if it moved, releases and retries on
	// the newer one — every stripe operation is sequentially
	// consistent and every floor scan reads every stripe, so the
	// total order REQ-reclaim-pin demands is preserved verbatim.
	_    [64]byte // pad: stripe 0 must not share a line with the hot fields above
	refs [pinStripes]pinStripe

	// The verified sets are the pager's, shared: the once-per-version
	// cadence spans every view of this open, and their internals are
	// safe for concurrent readers.
	pv, rv *verifiedSet
}

// pinStripes is the pin-counter stripe count; a power of two so the
// stripe pick is a mask.
const pinStripes = 16

type pinStripe struct {
	v atomic.Int64
	_ [56]byte // pad to a cache line: stripes must not share one
}

// Acquire pins the snapshot and returns the stripe the pin landed on;
// Release must receive the same stripe. A floor scan sums the stripes
// one at a time, so a release landing on a stripe the scan has not
// reached, for an acquire made after the scan read its stripe, can
// count the release without the acquire and undercount a pin still
// live on a third stripe; paired on one stripe, no stripe a scan
// reads is ever below zero. Safe for any goroutine.
func (s *Snap) Acquire() int {
	i := int(rand.Uint64() & (pinStripes - 1))
	s.refs[i].v.Add(1)
	return i
}

// Release drops a pin taken by Acquire, on the stripe it returned.
func (s *Snap) Release(stripe int) { s.refs[stripe].v.Add(-1) }

// Seq is the commit seq this snapshot pins.
func (s *Snap) Seq() uint64 { return s.meta.Seq }

// HighWater is the allocation frontier of the pinned state.
func (s *Snap) HighWater() node.UnitID { return s.highWater }

// Refs sums the live pin count over every stripe. Reading all stripes
// is what keeps a floor scan inside the pin total order.
func (s *Snap) Refs() int64 {
	var n int64
	for i := range s.refs {
		n += s.refs[i].v.Load()
	}
	return n
}

// Snapshot captures the current committed state as an immutable read
// view and enters it into the epoch list. Must be called from the write
// path's goroutine (it reads pager state); the returned Snap itself is
// safe for any goroutine.
func (p *Pager) Snapshot() *Snap { return p.SnapshotPublish(nil) }

// SnapshotPublish is Snapshot with an atomic publication step: store,
// when non-nil, runs inside the same critical section that enters the
// snap into the epoch list. Must be called from the write path's
// goroutine (it reads pager state). The store must be non-blocking
// and must not re-enter the pager or take allocMu: it runs under
// snapsMu (not reentrant; every floor scan and Stats call needs it),
// and the established lock order is allocMu before snapsMu — an
// atomic-pointer store is the intended shape. Entry and publication
// being one atomic step is what makes the drain's transient-pin
// argument complete: a
// drain from another goroutine (a Stats caller, the maintenance loop)
// either runs before entry — the predecessor is still the list's
// newest and survives — or after publication, when revalidation
// against the new snap catches any reader still holding the
// predecessor. Split in two, the predecessor is interior and unpinned
// inside the window, a concurrent drain drops it, and a validated pin
// can then settle on a dropped snap — invisible to every floor scan,
// the exact failure REQ-reclaim-pin exists to prevent.
func (p *Pager) newSnapForMeta(m file.Meta) *Snap {
	return &Snap{
		m:          p.m,
		fileSize:   int64(m.HighWater) * UnitSize,
		live:       &p.liveFileSize,
		highWater:  node.UnitID(m.HighWater),
		meta:       m,
		checksums:  p.checksums,
		cipher:     p.cipher,
		plainCache: p.plainCache,
		pv:         &p.pageVerified,
		rv:         &p.runVerified,
		prefetch:   p.prefetchFunc(),
	}
}

func (p *Pager) SnapshotPublish(store func(*Snap)) *Snap {
	if p.coord != nil {
		p.coord.readSyncMu.Lock()
		defer p.coord.readSyncMu.Unlock()
	}
	p.snapsMu.Lock()
	defer p.snapsMu.Unlock()
	if p.coord != nil && p.meta.Seq > p.coord.observedSeq {
		p.coord.observedSeq = p.meta.Seq
	}
	p.drainSnapsLocked()
	if n := len(p.snaps); n > 0 && p.snaps[n-1].meta.Seq == p.meta.Seq {
		s := p.snaps[n-1]
		if store != nil {
			store(s)
		}
		return s
	}
	s := p.newSnapForMeta(p.meta)
	p.snaps = append(p.snaps, s)
	if store != nil {
		store(s)
	}
	return s
}

// drainSnaps pops unpinned snapshots from the epoch list's head. The
// newest entry stays: revalidation succeeds against it, so a pin may
// land there at any moment — harmless for the floor (its seq is never
// below the anchor) but wrong to forget.
func (p *Pager) drainSnaps() {
	p.snapsMu.Lock()
	defer p.snapsMu.Unlock()
	p.drainSnapsLocked()
}

func (p *Pager) drainSnapsLocked() {
	// Every unpinned entry except the newest is dropped — interior
	// ones included. Under the validated-pin protocol
	// (REQ-reclaim-pin) a pin can only SETTLE on the newest published
	// state: an Acquire on any older entry fails revalidation and
	// retries, so a dropped entry can never be read through. (A
	// mid-protocol reader may transiently pin a dropped entry; its
	// revalidation then fails and the pin is released unread — the
	// same argument that lets this drain drop head entries. The
	// argument needs publication to be atomic with epoch-list entry:
	// SnapshotPublish runs the store in this same critical section,
	// so no drain can run between the two.) This is
	// what keeps the epoch list O(live pinned states + 1) instead of
	// O(commits) behind a long-lived pin.
	if len(p.snaps) < 2 {
		return
	}
	// In-place filter over the same backing array: the write index
	// never passes the read index, so no live entry is overwritten
	// before it is visited.
	kept := p.snaps[:0]
	last := len(p.snaps) - 1
	for i, sn := range p.snaps {
		if i == last || sn.Refs() > 0 {
			kept = append(kept, sn)
		}
	}
	for i := len(kept); i < len(p.snaps); i++ {
		p.snaps[i] = nil
	}
	p.snaps = kept
}

// PinStats reports the open-snapshot picture: live pins summed over
// the epoch list, the distinct pinned states, and the oldest pinned
// seq (0 when nothing is pinned). Safe off the write path.
func (p *Pager) PinStats() (pins uint64, states uint64, oldest uint64) {
	var extPins []ReaderPin
	if p.coord != nil {
		p.coord.ReapStaleReaders()
		extPins = p.coord.ActiveReaders(nil, 0)
	}
	p.snapsMu.Lock()
	var seenSeqs []uint64
	for _, sn := range p.snaps {
		if n := sn.Refs(); n > 0 {
			pins += uint64(n)
			states++
			if len(extPins) > 0 {
				seenSeqs = append(seenSeqs, sn.meta.Seq)
			}
			if oldest == 0 || sn.meta.Seq < oldest {
				oldest = sn.meta.Seq
			}
		}
	}
	p.snapsMu.Unlock()
	for _, ep := range extPins {
		if ep.Local {
			continue
		}
		pins++
		if !slices.Contains(seenSeqs, ep.Seq) {
			seenSeqs = append(seenSeqs, ep.Seq)
			states++
		}
		if oldest == 0 || ep.Seq < oldest {
			oldest = ep.Seq
		}
	}
	return pins, states, oldest
}

// LivePins reports whether any snapshot pin is live, exposed for
// maintenance scheduling: a defrag pack's re-entered runs carry
// conservative alloc seqs that EVERY pin at or below the commit seq
// blocks — head pins included, which the alloc-tracking flag
// (lagging pins only) misses at exactly the boundary that matters.
func (p *Pager) LivePins() bool {
	_, states, _ := p.PinStats()
	return states > 0
}

// anchorSeq reads the anchor under the same lock as every floor scan.
func (p *Pager) anchorSeq() uint64 {
	p.snapsMu.Lock()
	defer p.snapsMu.Unlock()
	return p.anchor
}

// reclaimGate reads the anchor and the live pinned seqs in ONE lock
// pass — the eligibility inputs for a batch's pulls. The committer
// memoizes it per batch (invalidated at compose): a pin acquired
// after the read lands on the newest published state, which no
// consumable entry's interval can contain, and a release missed by
// the memo only keeps an entry conservatively blocked one batch
// longer.
func (p *Pager) reclaimGate() (anchor uint64, pins []uint64) {
	var extPins []ReaderPin
	if p.coord != nil {
		extPins = p.coord.ActiveReaders(nil, p.meta.Seq)
	}
	p.snapsMu.Lock()
	p.drainSnapsLocked()
	anchor = p.anchor
	for _, sn := range p.snaps {
		if sn.Refs() > 0 {
			pins = append(pins, sn.meta.Seq)
		}
	}
	p.snapsMu.Unlock()
	for _, ep := range extPins {
		if !slices.Contains(pins, ep.Seq) {
			pins = append(pins, ep.Seq)
		}
	}
	return anchor, pins
}

// gate returns the batch's reclaim gate — the anchor and the pin set
// the listed-entry judges read: the FIFO chase, the targeted take,
// the defrag circuit — memoized on first use and reused for the rest
// of the batch; compose invalidates it (evalAllocTracking). Pins move
// at any time and nothing refreshes the memo when they do: staleness
// within a batch is safe, per reclaimGate — a new pin lands on the
// newest published state, which no consumable entry references, and
// a release seen late only defers a free.
func (p *Pager) gate() (anchor uint64, pins []uint64) {
	if !p.gateValid {
		p.gateAnchor, p.gatePins = p.reclaimGate()
		p.gateValid = true
	}
	return p.gateAnchor, p.gatePins
}

// ReclaimFloor is the largest seq whose retired pages are reusable:
// min(anchor, oldest pinned snapshot's seq). Reached from the write
// path directly and from parallel-apply workers via allocSpan's
// pullFree — the latter under allocMu, which serializes every reclaim
// pull while the committer goroutine is parked at the fan-out barrier.
func (p *Pager) ReclaimFloor() uint64 {
	var extPins []ReaderPin
	if p.coord != nil {
		extPins = p.coord.ActiveReaders(nil, p.meta.Seq)
	}
	p.snapsMu.Lock()
	p.drainSnapsLocked()
	floor := p.anchor
	if len(p.snaps) > 0 && p.snaps[0].meta.Seq < floor {
		floor = p.snaps[0].meta.Seq
	}
	p.snapsMu.Unlock()
	for _, ep := range extPins {
		if ep.Seq < floor {
			floor = ep.Seq
		}
	}
	return floor
}

// Root is the committed root this snapshot pins (0 = empty database).
func (s *Snap) Root() node.UnitID { return node.UnitID(s.meta.Root) }

// Meta returns the pinned commit's meta.
func (s *Snap) Meta() file.Meta { return s.meta }

// Unit returns unit id's raw unencrypted bytes from the pinned committed
// state (nil on encrypted snapshots; encrypted readers use Frame or Run).
func (s *Snap) Unit(id node.UnitID) []byte {
	if s.cipher != nil || id < metaUnits || id >= s.highWater {
		return nil
	}
	off := int64(id) * UnitSize
	if end := off + UnitSize; end > s.fileSize || end > s.live.Load() || end > int64(len(s.m)) {
		return nil
	}
	return s.m[off : off+UnitSize]
}

func (s *Snap) rawRun(first node.UnitID, n int) []byte {
	b := sliceCommitted(s.m, first, s.highWater, n, s.fileSize, s.live.Load())
	if b != nil && s.prefetch != nil && n >= prefetchMinPages {
		s.prefetch(b)
	}
	return b
}

// Readable reports whether n consecutive units starting at first lie
// inside the snapshot's readable committed bounds.
func (s *Snap) Readable(first node.UnitID, n int) bool {
	return sliceCommitted(s.m, first, s.highWater, n, s.fileSize, s.live.Load()) != nil
}

// Run returns n consecutive committed pages as one contiguous slice.
func (s *Snap) Run(first node.UnitID, n int) []byte {
	if s.cipher != nil {
		b, _ := s.Frame(first, n)
		return b
	}
	return s.rawRun(first, n)
}

// Frame returns the verified (and, when encrypted, decrypted) n-unit frame
// starting at first.
func (s *Snap) Frame(first node.UnitID, n int) ([]byte, error) {
	return readFrameCommitted(s.cipher, s.plainCache, s.checksums, s.pv, s.rawRun(first, n), first, n)
}

// ReadJudged copies and re-verifies (or directly decrypts and authenticates)
// frame first+n into dst, bypassing read and plaintext caches.
func (s *Snap) ReadJudged(dst []byte, first node.UnitID, n int) ([]byte, error) {
	return readJudgedCommitted(s.cipher, s.checksums, s.pv, dst, s.rawRun(first, n), first, n)
}

// ExtentBody returns the verified (and, when encrypted, decrypted) follower
// payload of overflow run head for length bytes.
func (s *Snap) ExtentBody(head node.UnitID, hb []byte, length uint64) ([]byte, error) {
	followers, err := extentFollowers(head, length)
	if err != nil {
		return nil, err
	}
	var raw []byte
	if length > 0 {
		raw = s.rawRun(head+1, followers)
	}
	return readExtentBodyCommitted(s.cipher, s.plainCache, raw, hb, head, followers, length)
}

// ExtentBodyJudged copies and re-verifies (or directly decrypts and
// authenticates) the follower payload of overflow run head into dst,
// bypassing read and plaintext caches.
func (s *Snap) ExtentBodyJudged(dst []byte, head node.UnitID, hb []byte, length uint64) ([]byte, error) {
	followers, err := extentFollowers(head, length)
	if err != nil {
		return nil, err
	}
	var raw []byte
	if length > 0 {
		raw = s.rawRun(head+1, followers)
	}
	return readExtentBodyJudgedCommitted(s.cipher, dst, raw, hb, head, followers, length)
}

// ScrubFrame re-verifies one committed n-unit frame's trailing digest or
// AEAD tag unconditionally — no dedup or plaintext cache consulted or updated
// (REQ-maint-scrub's caches-notwithstanding clause).
func (s *Snap) ScrubFrame(first node.UnitID, n int) error {
	if s.cipher != nil {
		raw := s.rawRun(first, n)
		if raw == nil {
			return errUnreadable("scrub", first, n)
		}
		if len(raw) <= node.MaxPageSize {
			sb := getScrubBuf()
			err := s.cipher.OpenFrame(sb.b[:len(raw)], raw, uint64(first), uint32(n))
			putScrubBuf(sb, len(raw))
			if err != nil {
				return fmt.Errorf("%w: frame %d", ErrPageDigest, first)
			}
			return nil
		}
		plain := make([]byte, len(raw))
		if err := s.cipher.OpenFrame(plain, raw, uint64(first), uint32(n)); err != nil {
			return fmt.Errorf("%w: frame %d", ErrPageDigest, first)
		}
		return nil
	}
	if !s.checksums {
		return nil
	}
	b := s.rawRun(first, n)
	if b == nil {
		return errUnreadable("scrub", first, n)
	}
	return digestOf(first, b)
}

// ScrubRun re-verifies an extent run's stored digests or AEAD tags
// unconditionally through the snapshot's mapping view, bypassing all caches.
func (s *Snap) ScrubRun(head node.UnitID, pages int) error {
	b := s.rawRun(head, pages)
	if b == nil {
		return errUnreadable("scrub", head, pages)
	}
	if s.cipher != nil {
		hb := getScrubBuf()
		defer putScrubBuf(hb, UnitSize)
		if err := s.cipher.OpenFrame(hb.b[:UnitSize], b[:UnitSize], uint64(head), 1); err != nil {
			return fmt.Errorf("%w: frame %d (overflow head)", ErrPageDigest, head)
		}
		if hb.b[0] != node.PageOverflowHead {
			return fmt.Errorf("%w: scrub of run %d: head type %#x is not an overflow head", node.ErrStructure, head, hb.b[0])
		}
		if !node.OverflowHeadReservedOK(hb.b[:UnitSize]) {
			return fmt.Errorf("%w: scrub of run %d: overflow head carries non-zero reserved bytes", node.ErrStructure, head)
		}
		content := node.ExtentLen(hb.b[:UnitSize])
		if want := node.ExtentRunUnits(content); want != pages {
			return fmt.Errorf("%w: run %d stores %d bytes (%d pages), entry implies %d pages", node.ErrStructure, head, content, want, pages)
		}
		followers := pages - 1
		if uint64(followers)*UnitSize < content {
			return fmt.Errorf("%w: run %d: length %d past its run of %d bytes", node.ErrStructure, head, content, followers*UnitSize)
		}
		if followers > 0 {
			bodyBytes := followers * UnitSize
			auth := hb.b[node.ExtentBodyAuthOff : node.ExtentBodyAuthOff+file.AEADOverhead]
			if bodyBytes <= node.MaxPageSize {
				fb := getScrubBuf()
				err := s.cipher.OpenOverflowBody(fb.b[:bodyBytes:bodyBytes+file.TagSize], b[UnitSize:], auth, uint64(head+1), uint32(followers))
				putScrubBuf(fb, bodyBytes+file.TagSize)
				if err != nil {
					return fmt.Errorf("run %d: %w", head, node.ErrExtentRunDigest)
				}
			} else {
				plain := make([]byte, bodyBytes, bodyBytes+file.TagSize)
				if err := s.cipher.OpenOverflowBody(plain, b[UnitSize:], auth, uint64(head+1), uint32(followers)); err != nil {
					return fmt.Errorf("run %d: %w", head, node.ErrExtentRunDigest)
				}
			}
		}
		return nil
	}
	if s.checksums {
		hb := b[:UnitSize]
		if xxh3.Hash(hb[:len(hb)-8]) != le.Uint64(hb[len(hb)-8:]) {
			return fmt.Errorf("%w: frame %d (overflow head)", ErrPageDigest, head)
		}
	}
	if b[0] != node.PageOverflowHead {
		return fmt.Errorf("%w: scrub of run %d: head type %#x is not an overflow head", node.ErrStructure, head, b[0])
	}
	if !node.OverflowHeadReservedOK(b[:UnitSize]) {
		return fmt.Errorf("%w: scrub of run %d: overflow head carries non-zero reserved bytes", node.ErrStructure, head)
	}
	content := node.ExtentLen(b)
	if want := node.ExtentRunUnits(content); want != pages {
		return fmt.Errorf("%w: run %d stores %d bytes (%d pages), entry implies %d pages", node.ErrStructure, head, content, want, pages)
	}
	if uint64(pages-1)*UnitSize < content {
		return fmt.Errorf("%w: run %d: length %d past its run of %d bytes", node.ErrStructure, head, content, (pages-1)*UnitSize)
	}
	if !s.checksums {
		return nil
	}
	data := b[UnitSize : UnitSize+content]
	if err := node.VerifyRunDigest(b[:UnitSize], data); err != nil {
		return fmt.Errorf("run %d: %w", head, err)
	}
	return nil
}

// Verify checks a committed n-unit frame's trailing digest or AEAD tag,
// once per committed frame version per open.
func (s *Snap) Verify(first node.UnitID, n int) error {
	if s.cipher != nil {
		_, err := s.Frame(first, n)
		return err
	}
	if !s.checksums || s.pv.has(first) {
		return nil
	}
	b := s.rawRun(first, n)
	if b == nil {
		return errUnreadable("verify", first, n)
	}
	if err := digestOf(first, b); err != nil {
		return err
	}
	s.pv.set(first)
	return nil
}

// RunVerified reports whether head's extent run digest was already
// checked this open.
func (s *Snap) RunVerified(head node.UnitID) bool { return s.rv.has(head) }

// MarkRunVerified records a successful extent-run digest check.
func (s *Snap) MarkRunVerified(head node.UnitID) { s.rv.set(head) }
