package tree

import (
	"bytes"
	"encoding/binary"
	"fmt"

	"github.com/zeebo/xxh3"

	"github.com/greatliontech/pando/internal/node"
)

var le = binary.LittleEndian

// The overflow head's layout is the node tier's (node.ExtentLenOff
// and its neighbours); this file writes and reads it through there.

// writeExtent allocates an overflow run and writes content into it,
// returning the head page id. The run digest is stamped here — extent
// bytes are immutable once written — while the head's trailing page
// digest is the pager's, stamped at commit like any node page.
func (t *Tree) writeExtent(content []byte) node.UnitID {
	head, hb, buf := t.w.AllocExtent(uint64(len(content)))
	// The run's page count has ONE home — the same derivation the
	// pager and maintenance use.
	t.countUnits(node.ExtentRunUnits(uint64(len(content))), kindOverflow)
	clear(hb) // recycled buffers carry undefined contents
	hb[0] = node.PageOverflowHead
	le.PutUint64(hb[node.ExtentLenOff:], uint64(len(content)))
	n := copy(buf, content)
	clear(buf[n:]) // deterministic files: no residue past the content
	if t.cfg.Checksums && !t.cfg.Encrypted {
		le.PutUint64(hb[node.ExtentRunDigestOff:], xxh3.Hash(buf[:len(content)]))
	}
	return head
}

// extent returns the extent bytes behind a head page: borrowed, one
// contiguous slice. length is the referencing entry's — a mismatch with
// the head's own is corruption, as is a foreign type byte or a failed
// run digest or AEAD tag.
func (t *Tree) extent(head node.UnitID, length uint64) ([]byte, error) {
	if t.hasReadEpoch && t.w != nil && t.readMaxEpoch < 2 {
		followers, ok := node.ExtentFollowers(length)
		if !ok {
			if t.w.MaxAllocEpoch(head, 1) > t.readMaxEpoch {
				return nil, t.verdict(head, errCommittedRefsWritable)
			}
			return nil, fmt.Errorf("%w: extent %d: a run of %d bytes is not readable", ErrCorrupt, head, length)
		}
		if t.w.MaxAllocEpoch(head, 1+followers) > t.readMaxEpoch {
			return nil, t.verdict(head, errCommittedRefsWritable)
		}
	}
	hb, err := t.headPage(head)
	if err != nil {
		return nil, err
	}
	if got := node.ExtentLen(hb); got != length {
		return nil, fmt.Errorf("%w: extent %d length %d, reference says %d", ErrCorrupt, head, got, length)
	}
	content, err := t.r.ExtentBody(head, hb, length)
	if err != nil {
		return nil, corruptRead(err)
	}
	if t.cfg.Checksums && !t.cfg.Encrypted && !t.r.RunVerified(head) {
		if err := node.VerifyRunDigest(hb, content); err != nil {
			return nil, fmt.Errorf("extent %d: %w", head, err)
		}
		t.r.MarkRunVerified(head)
	}
	return content, nil
}

// judgedExtent copies and re-verifies (or directly decrypts and
// authenticates) an extent run's head and follower payload into private
// buffers, bypassing per-version read and plaintext caches so relocation
// walks (CompactStep / DefragStep) never launder post-open storage rot.
func (t *Tree) judgedExtent(head node.UnitID, length uint64) ([]byte, error) {
	hb, err := t.judgedCopy(&t.extHeadBuf, head, 1)
	if err != nil {
		return nil, err
	}
	if node.TypeOf(hb) != node.PageOverflowHead {
		return nil, fmt.Errorf("%w: page %d type %#x, want %#x", ErrCorrupt, head, node.TypeOf(hb), node.PageOverflowHead)
	}
	if !node.OverflowHeadReservedOK(hb) {
		return nil, fmt.Errorf("%w: page %d overflow head carries non-zero reserved bytes", ErrCorrupt, head)
	}
	if got := node.ExtentLen(hb); got != length {
		return nil, fmt.Errorf("%w: extent %d length %d, reference says %d", ErrCorrupt, head, got, length)
	}
	data, err := t.r.ExtentBodyJudged(t.extBodyBuf[:0], head, hb, length)
	if err != nil {
		return nil, corruptRead(err)
	}
	if t.cfg.Checksums && !t.cfg.Encrypted {
		if err := node.VerifyRunDigest(hb, data); err != nil {
			return nil, fmt.Errorf("extent %d: %w", head, err)
		}
	}
	if cap(data) <= node.MaxPageSize {
		t.extBodyBuf = data[:0]
	}
	return data, nil
}

// keyTail returns an overflow key's bytes past the resident cut.
func (t *Tree) keyTail(ref node.KeyExtentRef) ([]byte, error) {
	tail, ok := t.keyExtContent(ref)
	if !ok {
		if t.hasReadEpoch && t.w != nil && t.readMaxEpoch < 2 && t.w.MaxAllocEpoch(ref.Page, 1) > t.readMaxEpoch {
			return nil, t.verdict(ref.Page, errCommittedRefsWritable)
		}
		return nil, fmt.Errorf("%w: key extent %d: length %d at or below the inline threshold", ErrCorrupt, ref.Page, ref.Len)
	}
	return t.extent(ref.Page, tail)
}

// keyExtContent is a key extent's content length — the key's bytes
// past the resident cut. A reference whose length is at or below the
// inline threshold names no tail: it is malformed, and the
// subtraction it would take wraps into a count no walk could finish.
func (t *Tree) keyExtContent(ref node.KeyExtentRef) (uint64, bool) {
	if uint64(ref.Len) <= uint64(t.inlineT) {
		return 0, false
	}
	return uint64(ref.Len) - uint64(t.inlineT), true
}

// park records a fault found where no error can be returned — a
// comparator's extent read, a retirement's run — for the operation
// to surface (checkTC) before its result is trusted; the first
// fault parked is the one reported.
func (t *Tree) park(err error) {
	if t.tcErr == nil {
		t.tcErr = err
	}
}

// tc is the TailCompare the tree injects into every node operation: it
// resolves comparisons that tie through an overflow key's resident
// bytes by reading the extent remainder. A comparator cannot return an
// error; a read failure parks in tcErr — checked by every operation
// before its result is trusted — and reports equality, the conservative
// stand-in.
func (t *Tree) tc(ref node.KeyExtentRef, keyTail []byte) int {
	ext, err := t.keyTail(ref)
	if err != nil {
		t.park(err)
		return 0
	}
	return bytes.Compare(ext, keyTail)
}

// retireExtent hands an unreferenced extent's whole run to Retire.
// freed carries the extent's byte length (for key extents, the bytes
// past the resident cut — what the head's Len field holds).
func (t *Tree) retireExtent(freed node.ExtentRef) {
	followers, ok := node.ExtentFollowers(freed.Len)
	n := 1 + followers
	if ok && t.hasRetireEpoch && t.w != nil && t.w.MaxAllocEpoch(freed.Page, n) > t.retireMaxEpoch {
		units := 0
		if t.skip != nil {
			units = t.countUnretiredCommittedUnits(freed.Page, n, t.dropSeen)
		}
		t.refuseRun(freed.Page, units, t.verdict(freed.Page, errCommittedRefsWritable))
		return
	}
	// The run is retired by a length two places agree on: the
	// reference's and the head's. A reference rotted after its
	// verification to a longer, still readable run would otherwise
	// retire units past the real run — another tree's live pages,
	// freed; a run past the readable extent is a count no retirement
	// could finish. Either is the structure's verdict, parked for the
	// operation to surface.
	if !ok || !t.r.Readable(freed.Page, n) {
		units := 0
		if ok {
			if t.skip != nil {
				units = t.countUnretiredCommittedUnits(freed.Page, n, t.dropSeen)
			} else {
				units = n
			}
		}
		t.refuseRun(freed.Page, units, fmt.Errorf("%w: extent %d: a run of %d bytes is not readable", ErrCorrupt, freed.Page, freed.Len))
		return
	}
	// On a checksummed or encrypted store every retiring path reads its
	// references from a judged copy of the frame (the shadow's digest or
	// AEAD tag, the drop walk's and the relocation's judged pages), so
	// the reference is vouched for; without either only the head's
	// agreement can vouch for it, at one head read per retired extent.
	if !t.cfg.Checksums && !t.cfg.Encrypted {
		hb, err := t.headPage(freed.Page)
		if err != nil {
			units := n
			if t.skip != nil {
				units = t.countUnretiredCommittedUnits(freed.Page, n, t.dropSeen)
			}
			t.refuseRun(freed.Page, units, err)
			return
		}
		if got := node.ExtentLen(hb); got != freed.Len {
			units := n
			if t.skip != nil {
				units = t.countUnretiredCommittedUnits(freed.Page, n, t.dropSeen)
			}
			t.refuseRun(freed.Page, units, fmt.Errorf("%w: extent %d length %d, the retiring reference says %d", ErrCorrupt, freed.Page, got, freed.Len))
			return
		}
	}
	t.retireRun(freed.Page, n)
}

// refuseRun is a retirement's refusal of a run: parked for the
// operation to surface, or — under a lenient drop — handed to its
// skip hook with the units the reference names, left to the sweep.
func (t *Tree) refuseRun(head node.UnitID, units int, err error) {
	if t.skip != nil {
		t.skip(head, units, err)
		return
	}
	t.park(err)
}

// retireFreed routes a mutation's unreferenced extents to Retire —
// extent conservation made structural: the node ops return what they
// unreference, and every path here hands it over.
func (t *Tree) retireFreed(freed []node.ExtentRef) {
	for _, f := range freed {
		t.retireExtent(f)
	}
}
