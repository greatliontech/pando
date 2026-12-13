package tree

import (
	"context"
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

// ErrRootRejected is a verifying walk's answer to a root its verdict
// rejected: nothing is reachable, the walk ends with it, wrapping the
// verdict's own error.
const (
	ErrRootRejected    Error            = "tree: root page rejected"
	errSubtreeBuffered node.StructError = "type 0x5 page: buffered child under quiescent parent"
)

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
	sidecar func(sid node.UnitID)       // once per chain page, newest-first: before the page is read, or under a judging walk after its frame is judged and accepted (a retiring walk never retires a rejected frame)
	leave   func(id node.UnitID)        // post-order, every node page
	// verdict judges every node page right after node and before
	// anything of the page is parsed: a non-nil error rejects it — the
	// page's extent refs, sidecar chain and children are never read
	// (rotten bytes index nowhere), nothing under it is reached, and
	// the walk continues with the next sibling; the root rejected ends
	// the walk with ErrRootRejected wrapping the verdict's error, since
	// nothing is reachable. It judges every sidecar page too, before
	// its link is read: a rejected one ends its chain.
	verdict func(id node.UnitID, b []byte) error
	// leafPage receives an accepted leaf's page bytes once its extent
	// references have parsed — a malformed leaf is reported and hands
	// out nothing — borrowed for the call.
	leafPage func(id node.UnitID, b []byte)
	// unreadable decides a non-root page whose read failed: true skips
	// the page and whatever it reached and the walk continues with the
	// next sibling — for a chain page, the chain ends there and the
	// walk goes on to the branch's children; false, or a nil hook,
	// fails the walk as the read did. The root's failure always fails
	// the walk — nothing is reachable.
	unreadable func(id node.UnitID, err error) bool
	// malformed, when set, decides a non-root page the walk accepted
	// but could not parse — its extent references, its sidecar link
	// or its child table — in place of unreadable: the page itself
	// was judged (a lenient drop retires it) while whatever the failed
	// parse named is left unreached (the rest of the page — a branch's
	// separators and children after a refused chain link — is walked
	// on). Nil: unreadable decides, as the scrub has it.
	malformed func(id node.UnitID, err error) bool
	// judge makes the walk one whose outcome retires pages: every node
	// frame — and every sidecar frame — is copied and judged before a
	// page name is read from it (judgedPage), and a frame the judge
	// rejects fails the walk with its verdict: the drop walk retires
	// everything or nothing.
	judge bool
	// validate runs full layout structural validation (Validate /
	// ValidateSidecar) on every accepted node and sidecar frame — the
	// scrub walk's structural check even when page checksums are off.
	validate bool
	// ctx, when non-nil and cancelable, aborts the walk promptly on
	// cancellation, returning ctx.Err() directly without wrapping it in
	// ErrRootRejected or ErrCorrupt or handing it to unreadable.
	ctx context.Context
}

func noopKeyExt(node.KeyExtentRef) {}
func noopValExt(node.ExtentRef)    {}

// visit walks the subtree at id, dispatching every element to f. The
// nil-callback defaults install ONCE here — writing through the
// caller's *visitFuncs, which every caller builds fresh — so the
// recursion passes f's fields straight into the node-tier scans and
// a walk costs no per-node adapter allocations.
func (t *Tree) visit(id node.UnitID, depth int, f *visitFuncs) error {
	return t.visitEpoch(id, depth, 2, f)
}

func (t *Tree) visitEpoch(id node.UnitID, depth int, parentEpoch uint8, f *visitFuncs) error {
	if f.ctx != nil && f.ctx.Done() == nil {
		f.ctx = nil
	}
	if f.keyExt == nil {
		f.keyExt = noopKeyExt
	}
	if f.valExt == nil {
		f.valExt = noopValExt
	}
	return t.visitRec(id, depth, f, false, parentEpoch)
}

// reportMalformed handles a page whose structure refused to parse — its
// extent references, its sidecar link or chain, its child table — after
// its verdict accepted the bytes: at the root the walk fails with the
// verdict naming the page; below, a walk with a malformed or unreadable
// hook is handed the page's id with the verdict and returns nil so the
// walk goes on with whatever of the page still parses (the scrub
// surfaces every fault it can reach); a walk without a hook fails with
// the verdict (the drop retires nothing, the sweep marks nothing).
func (t *Tree) reportMalformed(id node.UnitID, depth int, f *visitFuncs, reported *bool, err error) error {
	if *reported {
		return nil
	}
	*reported = true
	v := t.verdict(id, err)
	decide := f.malformed
	if decide == nil {
		decide = f.unreadable
	}
	if depth > 0 && decide != nil && decide(id, v) {
		return nil
	}
	return v
}

func (t *Tree) visitSidecarChain(owner, sid node.UnitID, judgedVerdict bool, parentEpoch uint8, f *visitFuncs) error {
	hooks := chainHooks{
		owner:       owner,
		judge:       f.judge || judgedVerdict,
		checkEpoch:  f.judge && t.w != nil,
		parentEpoch: parentEpoch,
		ctx:         f.ctx,
		unreadable:  f.unreadable,
		malformed:   f.malformed,
	}
	var sideErr error
	if f.judge {
		// A retiring walk sees a chain page only once its
		// frame is judged and accepted: a rejected page is
		// never retired, and the chain ends there.
		hooks.page = func(sid node.UnitID, sb []byte) bool {
			if f.verdict != nil && f.verdict(sid, sb) != nil {
				return false
			}
			if f.sidecar != nil {
				f.sidecar(sid)
			}
			return true
		}
	} else {
		hooks.visit = f.sidecar
		hooks.page = func(sid node.UnitID, sb []byte) bool {
			if f.verdict != nil && f.verdict(sid, sb) != nil {
				return false
			}
			if f.validate {
				if err := t.validateSidecar(sb); err != nil {
					v := t.verdict(sid, err)
					if f.unreadable != nil && f.unreadable(sid, v) {
						return false
					}
					sideErr = v
					return false
				}
			}
			return true
		}
	}
	if err := t.walkChain(sid, hooks); err != nil {
		return err
	}
	return sideErr
}

func (t *Tree) visitRec(id node.UnitID, depth int, f *visitFuncs, parentQuiescent bool, parentEpoch uint8) error {
	if f.ctx != nil {
		if err := f.ctx.Err(); err != nil {
			return err
		}
	}
	if depth > maxDepth {
		return fmt.Errorf("%w: tree walk exceeded depth %d", ErrCorrupt, maxDepth)
	}
	thisEpoch := uint8(2)
	if f.judge && t.w != nil {
		hopEp, err := t.stepFrameEpoch(id, parentEpoch)
		if err != nil {
			if depth > 0 && f.unreadable != nil && f.unreadable(id, err) {
				return nil
			}
			return err
		}
		thisEpoch = hopEp
	}
	var b []byte
	var isLeaf bool
	var err error
	// On encrypted stores, verifying walks (f.verdict != nil: Scrub,
	// SweepLeaked, CloneTo) read and authenticate directly from disk into
	// reusable scratch via judgedPage/judgedSidecar rather than populating
	// plainCache and decrypting every frame a second time.
	judgedVerdict := !f.judge && t.cfg.Encrypted && f.verdict != nil
	if f.judge || judgedVerdict {
		b, isLeaf, err = t.judgedPage(id, depth)
	} else {
		b, isLeaf, err = t.nodePage(id)
	}
	if err != nil {
		if depth > 0 && f.unreadable != nil && f.unreadable(id, err) {
			return nil
		}
		return err
	}
	if f.node != nil {
		f.node(id)
	}
	if f.verdict != nil {
		if err := f.verdict(id, b); err != nil {
			if depth == 0 {
				return fmt.Errorf("%w: page %d: %w", ErrRootRejected, id, err)
			}
			return nil
		}
	}
	reported := false
	if isLeaf {
		if f.validate {
			if err := t.leaf.Validate(&t.cfg, b); err != nil {
				if err := t.reportMalformed(id, depth, f, &reported, err); err != nil {
					return err
				}
				if f.leave != nil {
					f.leave(id)
				}
				return nil
			}
		}
		t.hasRetireEpoch, t.retireMaxEpoch = f.judge && t.w != nil && thisEpoch < 2, thisEpoch
		extErr := t.leaf.ExtentRefs(&t.cfg, b, f.keyExt, f.valExt)
		t.hasRetireEpoch = false
		if extErr != nil {
			if err := t.reportMalformed(id, depth, f, &reported, extErr); err != nil {
				return err
			}
		} else {
			if f.ctx != nil {
				if err := f.ctx.Err(); err != nil {
					return err
				}
			}
			if f.leafPage != nil {
				f.leafPage(id, b)
				if f.ctx != nil {
					if err := f.ctx.Err(); err != nil {
						return err
					}
				}
			}
		}
		if f.leave != nil {
			f.leave(id)
		}
		return nil
	}
	if f.validate {
		if err := t.validateBranch(b); err != nil {
			if err := t.reportMalformed(id, depth, f, &reported, err); err != nil {
				return err
			}
			if f.leave != nil {
				f.leave(id)
			}
			return nil
		}
		if t.bb != nil && parentQuiescent && node.SubtreeBuffered(b) {
			if err := t.reportMalformed(id, depth, f, &reported, errSubtreeBuffered); err != nil {
				return err
			}
		}
	}
	if t.bb != nil && (f.sidecar != nil || f.verdict != nil) {
		// The whole chain, newest-first: a walk that reported only the
		// head would hide chain pages from reachability, scrub, and
		// retirement — pointer-reachable durable structure must be
		// visited completely (REQ-core-reclaim-safety). A judging walk
		// reads a chain page's link only after its verdict accepted
		// the page: a rejected page ends the chain, nothing past it is
		// reached, and the walk goes on to the children, which the
		// accepted branch itself names.
		sid, has, err := t.bb.Sidecar(&t.cfg, b)
		if err != nil {
			if err := t.reportMalformed(id, depth, f, &reported, err); err != nil {
				return err
			}
			has = false
		}
		if has {
			if sid == 0 {
				if f.ctx != nil {
					if err := f.ctx.Err(); err != nil {
						return err
					}
				}
				// The flag set and no page named: the BRANCH's
				// structure is what rotted, and the report names
				// it — a fault at unit 0 names nothing.
				if err := t.reportMalformed(id, depth, f, &reported, errSidecarUnitZero()); err != nil {
					return err
				}
			} else if err := t.visitSidecarChain(id, sid, judgedVerdict, thisEpoch, f); err != nil {
				return err
			}
		}
	}
	t.hasRetireEpoch, t.retireMaxEpoch = f.judge && t.w != nil && thisEpoch < 2, thisEpoch
	sepErr := t.branch.SepExtentRefs(&t.cfg, b, f.keyExt)
	t.hasRetireEpoch = false
	if sepErr != nil {
		if err := t.reportMalformed(id, depth, f, &reported, sepErr); err != nil {
			return err
		}
	}
	if f.ctx != nil {
		if err := f.ctx.Err(); err != nil {
			return err
		}
	}
	for len(t.visitKids) <= depth {
		t.visitKids = append(t.visitKids, nil)
	}
	t.visitKids[depth] = t.visitKids[depth][:0]
	t.visitKidDepth = depth
	if err := t.branch.Children(&t.cfg, b, t.visitKidSink); err != nil {
		if err := t.reportMalformed(id, depth, f, &reported, err); err != nil {
			return err
		}
		// A child table that refuses names no child trustworthy.
		t.visitKids[depth] = t.visitKids[depth][:0]
	}
	kids := t.visitKids[depth]
	childParentQuiescent := t.bb != nil && !node.SubtreeBuffered(b)
	for _, kid := range kids {
		if err := t.visitRec(kid, depth+1, f, childParentQuiescent, thisEpoch); err != nil {
			return err
		}
	}
	if f.leave != nil {
		f.leave(id)
	}
	return nil
}

func (t *Tree) onVisitKid(kid node.UnitID) {
	d := t.visitKidDepth
	t.visitKids[d] = append(t.visitKids[d], kid)
}

// judgedSidecar is judgedPage for a chain page under a judging walk:
// the copy lives in the sidecar scratch, read for its link before the
// next chain page replaces it.
func (t *Tree) judgedSidecar(sid node.UnitID) ([]byte, error) {
	buf, err := t.judgedCopy(&t.sbuf, sid, t.runUnits)
	if err != nil {
		return nil, err
	}
	if node.TypeOf(buf) != node.PageBufferSidecar {
		return nil, fmt.Errorf("%w: page %d type %#x, want %#x", ErrCorrupt, sid, node.TypeOf(buf), node.PageBufferSidecar)
	}
	if !node.SidecarHeaderOK(buf) {
		return nil, fmt.Errorf("%w: page %d sidecar carries non-zero reserved header bytes", ErrCorrupt, sid)
	}
	return buf, nil
}
