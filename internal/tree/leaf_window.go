package tree

import (
	"github.com/greatliontech/pando/internal/node"
)

// wEnt is one decoded leaf entry, shared by both cursors: the key as
// a span into the owning cursor's arena (one buffer per decode —
// per-entry clones cost the merge scan 3x on the box), the value
// borrowed from the page or carried as an extent reference. Value
// semantics on the reference on purpose: taking a pointer into a
// stack-local entry forces every entry to escape — one heap
// allocation per decoded entry, measured at a third of the merge
// scan's allocations.
//
// The two decode sinks that fill it (Cursor.decodeGrpN and
// mergeCursor.decodeLeafGroup) are deliberate twins rather than one
// function: every extraction shape tried (window struct, free
// function over slice pointers, locals with write-back) measured
// +3-7% on the plain cursor's seek floor — closure captures and
// slice-header indirection the method forms avoid. Drift between the
// twins' SINGLE-GROUP bodies is pinned by TestLeafDecodePathsAgree;
// the plain cursor's multi-group accumulation (the adaptive window)
// has no merge-side counterpart and is outside that relation.
type wEnt struct {
	ko, kl int
	val    []byte
	ve     node.ExtentRef
	hasVE  bool
}
