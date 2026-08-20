package tree

import (
	"fmt"

	"github.com/greatliontech/pando/internal/node"
)

// One structural enumeration serves the whole-footprint walks: the
// drop walk (visit to retire) and the reach walk (visit to mark —
// the sweep's reachability, the scrub's itinerary). The traversal
// shape — branch children via Ptr0 plus DecodeAll, separator key
// extents, leaf entry key/value extents, sidecar pages on buffered
// branches — is written once here; a walk that re-implemented it
// could silently diverge on one element class (a sidecar, a
// straddling run) and leak or miss pages. The relocation walk is the
// deliberate exception: it enumerates REFS through the node tier's
// header-only typed scan (ExtentRefs/SepExtentRefs — full DecodeAll
// per node per pass measured ~30% of steady-state CPU) and takes
// only CHILDREN from nodeRefs; divergence between the scan and the
// decode is pinned per layout by the refs-vs-decode differential
// (node.TestExtentRefsProperty), which is the guard this split
// stands on.

// visitFuncs receives a subtree's elements in deterministic DFS order:
// the node page, its sidecar (buffered branches), its extent refs in
// entry order, then children left to right. leave fires after a node's
// entire subtree — the drop walk's retire point; today's consumers are
// insensitive to that timing (retirement only accumulates in the
// batch), and post-order is chosen because a pre-order leave could
// never serve a consumer needing completed-subtree semantics — node is
// the pre-order hook. Nil callbacks are skipped.
type visitFuncs struct {
	node    func(id node.PageID)         // pre-order, every node page
	keyExt  func(ref *node.KeyExtentRef) // leaf entry and separator key extents
	valExt  func(ref node.ExtentRef)     // leaf entry value extents
	sidecar func(sid node.PageID)        // once per linking branch
	leave   func(id node.PageID)         // post-order, every node page
}

// visit walks the subtree at id, dispatching every element to f.
func (t *Tree) visit(id node.PageID, depth int, f *visitFuncs) error {
	if depth > maxDepth {
		return fmt.Errorf("%w: tree walk exceeded depth %d", ErrCorrupt, maxDepth)
	}
	b, isLeaf, err := t.nodePage(id)
	if err != nil {
		return err
	}
	if f.node != nil {
		f.node(id)
	}
	if isLeaf {
		t.nodeRefs(b, true, f.keyExt, f.valExt, nil)
		if f.leave != nil {
			f.leave(id)
		}
		return nil
	}
	if t.bb != nil && f.sidecar != nil {
		if sid, has := t.bb.Sidecar(&t.cfg, b); has {
			f.sidecar(sid)
		}
	}
	var kids []node.PageID
	t.nodeRefs(b, false, f.keyExt, f.valExt, func(kid node.PageID) {
		kids = append(kids, kid)
	})
	for _, kid := range kids {
		if err := t.visit(kid, depth+1, f); err != nil {
			return err
		}
	}
	if f.leave != nil {
		f.leave(id)
	}
	return nil
}

// nodeRefs enumerates one node page's extent refs and (for branches)
// children in a single decode pass. Nil callbacks are skipped; kid
// receives Ptr0 first, then each separator's pointer in order.
func (t *Tree) nodeRefs(b []byte, isLeaf bool, keyExt func(*node.KeyExtentRef), valExt func(node.ExtentRef), kid func(node.PageID)) {
	t.kb = t.kb[:0]
	if isLeaf {
		t.leaf.DecodeAll(&t.cfg, b, &t.kb, func(k, v []byte, ke *node.KeyExtentRef, ve *node.ExtentRef) {
			if ke != nil && keyExt != nil {
				keyExt(ke)
			}
			if ve != nil && valExt != nil {
				valExt(*ve)
			}
		})
		return
	}
	if kid != nil {
		kid(t.branch.Ptr0(&t.cfg, b))
	}
	t.branch.DecodeAll(&t.cfg, b, &t.kb, func(s node.Sep) {
		if s.KeyExt != nil && keyExt != nil {
			keyExt(s.KeyExt)
		}
		if kid != nil {
			kid(s.Ptr)
		}
	})
}
