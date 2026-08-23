package tree

import (
	"fmt"

	"github.com/greatliontech/pando/internal/node"
)

// One structural enumeration serves the whole-footprint walks: the
// drop walk (visit to retire), the reach walk (visit to mark — the
// sweep's reachability, the scrub's itinerary), and the relocation
// walk's descent. Every element class rides the node tier's
// header-only typed scans — ExtentRefs/SepExtentRefs for extent
// references, Children for branch descent — so no walk pays key
// reconstruction for structure, and no walk re-implements a traversal
// that could silently diverge on one element class (a sidecar, a
// straddling run) and leak or miss pages. The scans mirror the decode
// bodies; the per-layout refs-vs-decode and children-vs-decode
// differentials (node.TestExtentRefsProperty,
// node.TestChildrenProperty) are the guard the whole arrangement
// stands on.

// visitFuncs receives a subtree's elements in deterministic DFS order:
// the node page, its sidecar (buffered branches), its extent refs in
// entry order, then children left to right. leave fires after a node's
// entire subtree — the drop walk's retire point; today's consumers are
// insensitive to that timing (retirement only accumulates in the
// batch), and post-order is chosen because a pre-order leave could
// never serve a consumer needing completed-subtree semantics — node is
// the pre-order hook. Nil node/sidecar/leave callbacks are skipped;
// nil keyExt/valExt are replaced by no-ops at the walk root.
type visitFuncs struct {
	node    func(id node.UnitID)        // pre-order, every node page
	keyExt  func(ref node.KeyExtentRef) // leaf entry and separator key extents
	valExt  func(ref node.ExtentRef)    // leaf entry value extents
	sidecar func(sid node.UnitID)       // once per chain page, newest-first
	leave   func(id node.UnitID)        // post-order, every node page
}

// visit walks the subtree at id, dispatching every element to f. The
// nil-callback defaults install ONCE here — writing through the
// caller's *visitFuncs, which every caller builds fresh — so the
// recursion passes f's fields straight into the node-tier scans and
// a walk costs no per-node adapter allocations.
func (t *Tree) visit(id node.UnitID, depth int, f *visitFuncs) error {
	if f.keyExt == nil {
		f.keyExt = func(node.KeyExtentRef) {}
	}
	if f.valExt == nil {
		f.valExt = func(node.ExtentRef) {}
	}
	return t.visitRec(id, depth, f)
}

func (t *Tree) visitRec(id node.UnitID, depth int, f *visitFuncs) error {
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
		t.leaf.ExtentRefs(&t.cfg, b, f.keyExt, f.valExt)
		if f.leave != nil {
			f.leave(id)
		}
		return nil
	}
	if t.bb != nil && f.sidecar != nil {
		// The whole chain, newest-first: a walk that reported only the
		// head would hide chain pages from reachability, scrub, and
		// retirement — pointer-reachable durable structure must be
		// visited completely (REQ-core-reclaim-safety).
		sid, has := t.bb.Sidecar(&t.cfg, b)
		for walked := 0; has; walked++ {
			if walked > maxSidecarWalk {
				return fmt.Errorf("%w: sidecar chain exceeds %d pages", ErrCorrupt, maxSidecarWalk)
			}
			f.sidecar(sid)
			sb, err := t.sidecarPage(sid)
			if err != nil {
				return err
			}
			sid = node.SidecarNext(sb)
			has = sid != 0
		}
	}
	t.branch.SepExtentRefs(&t.cfg, b, f.keyExt)
	var kids []node.UnitID
	t.branch.Children(&t.cfg, b, func(kid node.UnitID) {
		kids = append(kids, kid)
	})
	for _, kid := range kids {
		if err := t.visitRec(kid, depth+1, f); err != nil {
			return err
		}
	}
	if f.leave != nil {
		f.leave(id)
	}
	return nil
}
