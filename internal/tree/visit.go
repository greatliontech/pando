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
// references, AppendChildren for branch descent — so no walk pays key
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
	// leafErr is the fail-closed counterpart to leafPage: a non-nil error
	// aborts the walk immediately before doneSubtree fires on the leaf or
	// any ancestor.
	leafErr func(id node.UnitID, b []byte) error
	// runErr points to a fail-closed extent-run error slot populated by
	// keyExt/valExt callbacks; checked immediately after ExtentRefs and
	// SepExtentRefs before doneSubtree or child descent.
	runErr *error
	// failFast disables sibling continuation on non-root verdict, sidecar,
	// read, and parse failures so any error unwinds immediately without
	// invoking doneSubtree on partial subtrees.
	failFast bool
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
	// ValidateSidecarMessages) on every accepted node and sidecar frame — the
	// scrub walk's structural check even when page checksums are off.
	validate bool
	// ctx, when non-nil and cancelable, aborts the walk promptly on
	// cancellation, returning ctx.Err() directly without wrapping it in
	// ErrRootRejected or ErrCorrupt or handing it to unreadable.
	ctx context.Context
	// Optional multi-state reachability deduplication hooks (SweepLeaked):
	// doneSubtree records a subtree whose entire walk completed within
	// height <= maxDedupSubtreeHeight, and skipSubtree skips re-walking
	// that immutable COW subtree at depth <= maxDedupSubtreeHeight.
	skipSubtree func(id node.UnitID) bool
	doneSubtree func(id node.UnitID)
}

type frameTrackVerifiedReader interface {
	FrameTrackVerified(first node.UnitID, n int) ([]byte, bool, error)
}

const maxDedupSubtreeHeight = maxDepth / 2

func noopKeyExt(node.KeyExtentRef)          {}
func noopValExt(node.ExtentRef)             {}
func noopVerdict(node.UnitID, []byte) error { return nil }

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
	kidsTop := len(t.visitKids)
	jbufBase, sbufBase := t.jbufTop, t.sbufTop
	prevHasRE, prevMaxRE := t.hasRetireEpoch, t.retireMaxEpoch
	defer func() {
		t.visitKids = t.visitKids[:kidsTop]
		t.jbufTop, t.sbufTop = jbufBase, sbufBase
		t.hasRetireEpoch, t.retireMaxEpoch = prevHasRE, prevMaxRE
	}()
	_, err := t.visitRec(id, depth, jbufBase, f, false, parentEpoch)
	return err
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
	if !f.failFast && depth > 0 && decide != nil && decide(id, v) {
		return nil
	}
	return v
}

func (t *Tree) onVisitJudgedSidecar(sid node.UnitID, sb []byte) bool {
	f := t.visitSideFuncs
	if f.verdict != nil {
		if verr := f.verdict(sid, sb); verr != nil {
			if f.failFast {
				t.visitSideErr = verr
			}
			return false
		}
	}
	if f.sidecar != nil {
		f.sidecar(sid)
	}
	return true
}

func (t *Tree) onVisitReadSidecar(sid node.UnitID, sb []byte) bool {
	f := t.visitSideFuncs
	if f.verdict != nil {
		if verr := f.verdict(sid, sb); verr != nil {
			if f.ctx != nil {
				if cerr := f.ctx.Err(); cerr != nil {
					t.visitSideErr = cerr
					return false
				}
			}
			if f.failFast {
				t.visitSideErr = verr
			}
			return false
		}
	}
	if f.validate {
		if err := t.validateSidecar(sb); err != nil {
			v := t.verdict(sid, err)
			if !f.failFast && f.unreadable != nil && f.unreadable(sid, v) {
				return false
			}
			t.visitSideErr = v
			return false
		}
	}
	return true
}

func (t *Tree) visitSidecarChain(owner, sid node.UnitID, judgedVerdict, trackVerified bool, parentEpoch uint8, f *visitFuncs) error {
	hooks := chainHooks{
		owner:         owner,
		judge:         f.judge || judgedVerdict,
		trackVerified: trackVerified,
		checkEpoch:    f.judge && t.w != nil,
		parentEpoch:   parentEpoch,
		ctx:           f.ctx,
		unreadable:    f.unreadable,
		malformed:     f.malformed,
	}
	if !f.judge && f.verdict == nil && !f.validate {
		hooks.visit = f.sidecar
		return t.walkChain(sid, hooks)
	}
	if t.sinkOwner != t {
		t.initSinks()
	}
	prevF, prevErr := t.visitSideFuncs, t.visitSideErr
	t.visitSideFuncs, t.visitSideErr = f, nil
	defer func() {
		t.visitSideFuncs, t.visitSideErr = prevF, prevErr
	}()
	if f.judge {
		// A retiring walk sees a chain page only once its
		// frame is judged and accepted: a rejected page is
		// never retired, and the chain ends there.
		hooks.page = t.visitJudgeSideSink
	} else {
		hooks.visit = f.sidecar
		hooks.page = t.visitReadSideSink
	}
	if err := t.walkChain(sid, hooks); err != nil {
		return err
	}
	return t.visitSideErr
}

func (t *Tree) visitRec(id node.UnitID, depth, jSlot int, f *visitFuncs, parentQuiescent bool, parentEpoch uint8) (int, error) {
	if f.ctx != nil {
		if err := f.ctx.Err(); err != nil {
			return 0, err
		}
	}
	if depth > maxDepth {
		return 0, fmt.Errorf("%w: tree walk exceeded depth %d", ErrCorrupt, maxDepth)
	}
	if depth <= maxDedupSubtreeHeight && f.skipSubtree != nil && f.skipSubtree(id) {
		return maxDedupSubtreeHeight, nil
	}
	thisEpoch := uint8(2)
	if f.judge && t.w != nil {
		hopEp, err := t.stepFrameEpoch(id, parentEpoch)
		if err != nil {
			if !f.failFast && depth > 0 && f.unreadable != nil && f.unreadable(id, err) {
				return 0, nil
			}
			return 0, err
		}
		thisEpoch = hopEp
	}
	var b []byte
	var isLeaf bool
	var err error
	// On encrypted stores, verifying walks (f.verdict != nil: Scrub,
	// SweepLeaked, CloneTo) read and authenticate directly from disk into
	// reusable scratch via judgedPage/judgedSidecar rather than populating
	// plainCache and decrypting every frame a second time. On unencrypted
	// stores, trackVerified records whether nodePage/sidecarPage just
	// digest-verified a cold frame via Frame (before inspecting its type
	// byte) so f.verdict skips hashing that cold frame twice while still
	// re-verifying every previously cached frame unconditionally.
	judgedVerdict := !f.judge && t.cfg.Encrypted && f.verdict != nil
	trackVerified := !f.judge && !t.cfg.Encrypted && f.verdict != nil
	fresh := false
	if f.judge || judgedVerdict {
		t.jbufTop = jSlot + 1
		b, isLeaf, err = t.judgedPage(id, jSlot)
	} else if trackVerified {
		b, fresh, isLeaf, err = t.nodePageTrack(id)
	} else {
		b, isLeaf, err = t.nodePage(id)
	}
	if err != nil {
		if !f.failFast && depth > 0 && f.unreadable != nil && f.unreadable(id, err) {
			return 0, nil
		}
		return 0, err
	}
	if f.node != nil {
		f.node(id)
	}
	if f.verdict != nil {
		prevJV := t.justVerified
		t.justVerified = fresh
		verr := f.verdict(id, b)
		t.justVerified = prevJV
		if verr != nil {
			if f.ctx != nil {
				if cerr := f.ctx.Err(); cerr != nil {
					return 0, cerr
				}
			}
			if depth == 0 {
				return 0, fmt.Errorf("%w: page %d: %w", ErrRootRejected, id, verr)
			}
			if f.failFast {
				return 0, verr
			}
			return 0, nil
		}
	}
	reported := false
	if isLeaf {
		if f.validate {
			if err := t.leaf.Validate(&t.cfg, b); err != nil {
				if err := t.reportMalformed(id, depth, f, &reported, err); err != nil {
					return 0, err
				}
				if f.leave != nil {
					f.leave(id)
				}
				return 0, nil
			}
		}
		t.hasRetireEpoch, t.retireMaxEpoch = f.judge && t.w != nil && thisEpoch < 2, thisEpoch
		extErr := t.leaf.ExtentRefs(&t.cfg, b, f.keyExt, f.valExt)
		t.hasRetireEpoch = false
		if extErr != nil {
			if err := t.reportMalformed(id, depth, f, &reported, extErr); err != nil {
				return 0, err
			}
		} else {
			if f.runErr != nil && *f.runErr != nil {
				return 0, *f.runErr
			}
			if f.ctx != nil {
				if err := f.ctx.Err(); err != nil {
					return 0, err
				}
			}
			if f.leafErr != nil {
				if err := f.leafErr(id, b); err != nil {
					return 0, err
				}
			}
			if f.leafPage != nil {
				f.leafPage(id, b)
			}
			if f.ctx != nil && (f.leafErr != nil || f.leafPage != nil) {
				if err := f.ctx.Err(); err != nil {
					return 0, err
				}
			}
		}
		if f.leave != nil {
			f.leave(id)
		}
		if !reported && f.doneSubtree != nil {
			f.doneSubtree(id)
		}
		return 0, nil
	}
	if f.validate {
		if err := t.validateBranch(b); err != nil {
			if err := t.reportMalformed(id, depth, f, &reported, err); err != nil {
				return 0, err
			}
			if f.leave != nil {
				f.leave(id)
			}
			return 0, nil
		}
		if t.bb != nil && parentQuiescent && node.SubtreeBuffered(b) {
			if err := t.reportMalformed(id, depth, f, &reported, errSubtreeBuffered); err != nil {
				return 0, err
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
				return 0, err
			}
			has = false
		}
		if has {
			if sid == 0 {
				if f.ctx != nil {
					if err := f.ctx.Err(); err != nil {
						return 0, err
					}
				}
				// The flag set and no page named: the BRANCH's
				// structure is what rotted, and the report names
				// it — a fault at unit 0 names nothing.
				if err := t.reportMalformed(id, depth, f, &reported, errSidecarUnitZero()); err != nil {
					return 0, err
				}
			} else if err := t.visitSidecarChain(id, sid, judgedVerdict, trackVerified, thisEpoch, f); err != nil {
				return 0, err
			}
		}
	}
	t.hasRetireEpoch, t.retireMaxEpoch = f.judge && t.w != nil && thisEpoch < 2, thisEpoch
	sepErr := t.branch.SepExtentRefs(&t.cfg, b, f.keyExt)
	t.hasRetireEpoch = false
	if sepErr != nil {
		if err := t.reportMalformed(id, depth, f, &reported, sepErr); err != nil {
			return 0, err
		}
	}
	if f.runErr != nil && *f.runErr != nil {
		return 0, *f.runErr
	}
	if f.ctx != nil {
		if err := f.ctx.Err(); err != nil {
			return 0, err
		}
	}
	kidsBase := len(t.visitKids)
	t.visitKids, err = t.branch.AppendChildren(&t.cfg, b, t.visitKids)
	if err != nil {
		// A child table that refuses names no child trustworthy.
		t.visitKids = t.visitKids[:kidsBase]
		if err := t.reportMalformed(id, depth, f, &reported, err); err != nil {
			return 0, err
		}
	}
	kidsEnd := len(t.visitKids)
	childParentQuiescent := t.bb != nil && !node.SubtreeBuffered(b)
	height := 0
	for i := kidsBase; i < kidsEnd; i++ {
		kid := t.visitKids[i]
		ch, err := t.visitRec(kid, depth+1, jSlot+1, f, childParentQuiescent, thisEpoch)
		if err != nil {
			t.visitKids = t.visitKids[:kidsBase]
			return 0, err
		}
		if ch+1 > height {
			height = ch + 1
		}
	}
	t.visitKids = t.visitKids[:kidsBase]
	if f.judge || judgedVerdict {
		t.jbufTop = jSlot + 1
	}
	if f.leave != nil {
		f.leave(id)
	}
	if !reported && height <= maxDedupSubtreeHeight && f.doneSubtree != nil {
		f.doneSubtree(id)
	}
	return height, nil
}

// judgedSidecar is judgedPage for a chain page under a judging walk:
// the copy lives in the sidecar scratch, read for its link before the
// next chain page replaces it.
func (t *Tree) judgedSidecar(sid node.UnitID) ([]byte, error) {
	return t.judgedSidecarInto(&t.sbuf, sid)
}

func (t *Tree) judgedSidecarAt(sid node.UnitID, slot int) ([]byte, error) {
	for len(t.sbufs) <= slot {
		t.sbufs = append(t.sbufs, nil)
	}
	return t.judgedSidecarInto(&t.sbufs[slot], sid)
}

func (t *Tree) judgedSidecarInto(scratch *[]byte, sid node.UnitID) ([]byte, error) {
	buf, err := t.judgedCopy(scratch, sid, t.runUnits)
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
