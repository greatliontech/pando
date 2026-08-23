package tree

import (
	"bytes"
	"encoding/binary"
	"fmt"

	"github.com/zeebo/xxh3"

	"github.com/greatliontech/pando/internal/node"
)

var le = binary.LittleEndian

// Overflow-extent head page layout (wire, pinned in the file-format
// spec's overflow requirements):
//
//	[0]     Type u8      0x06
//	[1:8]   reserved     zero
//	[8:16]  RunDigest u64  XXH3-64 over the extent bytes; zero when
//	                       checksums are disabled
//	[16:24] Len u64        the extent's byte length, cross-checked
//	                       against the referencing entry
//	rest    reserved to the trailing page digest
//
// The content lives entirely in the follower pages: the one-slice value
// contract requires the extent bytes contiguous, and the head's own
// trailing page digest would otherwise punch a hole through them. The
// head is a normal digest-carrying page; the followers carry nothing
// but content.
const (
	extRunDigestOff = 8
	extLenOff       = 16
)

// extFollowers is the follower-unit count for n extent bytes: extent
// runs are unit-granular for every tree (REQ-format-node-geometry).
func extFollowers(unitSize int, n uint64) int {
	return int((n + uint64(unitSize) - 1) / uint64(unitSize))
}

// writeExtent allocates an overflow run and writes content into it,
// returning the head page id. The run digest is stamped here — extent
// bytes are immutable once written — while the head's trailing page
// digest is the pager's, stamped at commit like any node page.
func (t *Tree) writeExtent(content []byte) node.UnitID {
	head, hb, buf := t.w.AllocExtent(uint64(len(content)))
	// The run's page count has ONE home — the same derivation the
	// pager and maintenance use.
	t.countUnits(node.ExtentRunUnits(t.unitSize, uint64(len(content))), kindOverflow)
	clear(hb) // recycled buffers carry undefined contents
	hb[0] = node.PageOverflowHead
	le.PutUint64(hb[extLenOff:], uint64(len(content)))
	n := copy(buf, content)
	clear(buf[n:]) // deterministic files: no residue past the content
	if t.cfg.Checksums {
		le.PutUint64(hb[extRunDigestOff:], xxh3.Hash(buf[:len(content)]))
	}
	return head
}

// extent returns the extent bytes behind a head page: borrowed, one
// contiguous slice. length is the referencing entry's — a mismatch with
// the head's own is corruption, as is a foreign type byte or a failed
// run digest. Run digests verify once per committed page version per
// open; the provider carries the dedup, the hashing happens here where
// the run layout lives.
func (t *Tree) extent(head node.UnitID, length uint64) ([]byte, error) {
	verify := t.cfg.Checksums && !t.r.RunVerified(head)
	hb, err := t.headPage(head)
	if err != nil {
		return nil, err
	}
	if got := le.Uint64(hb[extLenOff:]); got != length {
		return nil, fmt.Errorf("%w: extent %d length %d, reference says %d", ErrCorrupt, head, got, length)
	}
	content := t.r.Run(head+1, extFollowers(t.unitSize, length))
	if content == nil {
		return nil, fmt.Errorf("%w: extent %d run unreadable", ErrCorrupt, head)
	}
	content = content[:length]
	if verify {
		if xxh3.Hash(content) != le.Uint64(hb[extRunDigestOff:]) {
			return nil, fmt.Errorf("%w: extent %d run digest mismatch", ErrCorrupt, head)
		}
		t.r.MarkRunVerified(head)
	}
	return content, nil
}

// keyTail returns an overflow key's bytes past the resident cut.
func (t *Tree) keyTail(ref node.KeyExtentRef) ([]byte, error) {
	return t.extent(ref.Page, uint64(ref.Len)-uint64(t.inlineT))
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
		if t.tcErr == nil {
			t.tcErr = err
		}
		return 0
	}
	return bytes.Compare(ext, keyTail)
}

// retireExtent hands an unreferenced extent's whole run to Retire.
// freed carries the extent's byte length (for key extents, the bytes
// past the resident cut — what the head's Len field holds).
func (t *Tree) retireExtent(freed node.ExtentRef) {
	n := 1 + extFollowers(t.unitSize, freed.Len)
	for i := 0; i < n; i++ {
		t.w.Retire(freed.Page + node.UnitID(i))
	}
}

// retireFreed routes a mutation's unreferenced extents to Retire —
// extent conservation made structural: the node ops return what they
// unreference, and every path here hands it over.
func (t *Tree) retireFreed(freed []node.ExtentRef) {
	for _, f := range freed {
		t.retireExtent(f)
	}
}
