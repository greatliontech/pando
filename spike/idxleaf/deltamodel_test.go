package idxleaf

import (
	"math"
	"testing"

	"github.com/greatliontech/pando/internal/node"
)

// TestLeafDeltaModel is the leaf-delta-consolidation direction's
// model stage, and its VERDICT — RETIRED. (Leaf-ATTACHED durable
// delta runs; distinct from msgrun.go's retired delta-ENCODED
// message-run codec, which was a wire encoding, not an amortizer.)
//
// The direction's kill criterion was two-clause: at a consolidation
// length Λ whose modeled index-scan p50 stays within 25% of the
// depth-8 chain arm's measured 131us (r2, comparebench/results/
// JOINT.md), modeled index physical bytes must undercut the depth-8
// chain baseline by >= 25% (ratio <= 0.75), or the direction
// retires — the bar is 25%, not 0%, because chains already
// amortize: a SECOND mechanism must win decisively on the same
// axis to justify existing. The byte clause fails at EVERY Λ
// (below), and the
// byte-optimal end of the dial (Λ→∞) is also the read-worst end —
// so the two-clause conjunction is unsatisfiable and the read side
// needs no model of its own.
//
// The load-bearing premise is copy-on-write discipline itself
// (REQ-core-cow): a committed page is never mutated in place, so
// appending the (k+1)-th delta to a leaf's durable run COWs the
// run's current page — one FULL page write per update regardless of
// delta-record size; the dial tunes only the consolidation share.
// Batch-local Writable appends exist but are worthless on the
// scattered shape (~1 delta per leaf per batch), and a Bw-tree
// mapping table that would dodge the re-point is closed both ways:
// in-memory, it is side state at open, barred by
// REQ-core-recovery's entailment (docs/specs/storage-strategies.md
// seam checklist); durable and COWed, it merely relocates the COW —
// the append still pays a committed-page rewrite somewhere. The
// model is
// FLATTERING to deltas twice over, so the verdict is a lower bound
// on the true ratio: (1) it omits the delta arm's forced leaf COW —
// Shadow returns a NEW page id, so each append re-points the run
// head, COWing the leaf and its ancestor path on top of the run
// page; (2) the chain denominator is a model that OVERESTIMATES the
// measured d8 arm (r2 leg: 412,212 index pages x 4096B over ~960k
// index ops ~= 1759 B/op — the anchor below pins the model against
// it).
//
// The escapes, priced honestly: (a) sub-page delta pages presuppose
// small-page geometry, which chains are equally entitled to — P
// cancels at equal geometry, so geometry gives deltas no RELATIVE
// edge (the same cancellation geometry_test.go's projection
// documents for chain depth); (b) packing many leaves' deltas into
// shared append pages plus a batched pointer structure is
// sorted-run maintenance — the log-structured shape, assigned
// wholesale to that direction by REQ-strat-structure-replace.
func TestLeafDeltaModel(t *testing.T) {
	const n = 50_000
	// The chain baseline's page state: the geometry harness's 4K
	// measurement (hash arm, 24B covering values, segregated leaves
	// — the corpus the chains were tuned on).
	arm := Arms[0]
	ents := arm.Gen(n, 24, 0xDECAF)
	nents := make([]node.Entry, len(ents))
	for i, e := range ents {
		nents[i] = node.Entry{Key: e.Key, Val: e.Val}
	}
	cfg := geomCfg(4096)
	pages := packPages(t, node.LeafSegregated{}, &cfg, nents)
	C := float64(n) / float64(len(pages))
	keys := firstKeys(t, node.LeafSegregated{}, &cfg, pages)
	seps := make([]node.Sep, len(keys))
	for i, k := range keys {
		seps[i] = node.Sep{Key: k, Ptr: node.UnitID(i + 2)}
	}
	msg := node.Msg{Op: 0x01, Key: ents[0].Key, Val: ents[0].Val}
	Wl, _, Fb := bufferWindow(t, &cfg, seps, msg)
	const P = 4096.0
	// The measured d8 chain cost per index op, derived from the r2
	// leg (r2-m1-pando-tf09-hi-d8.txt): 412,212 index pages x 4096B
	// over ~960k index ops (50k first writes x 2 slots + 430k
	// repeats x 2 slots x 0.5 churn x 2 ops). Includes maintenance
	// relocation copies, so the true chain cost is lower still.
	const measuredChainPerOp = 1759.0
	// Chain model per entry, the same drain-model form the geometry
	// projection uses (leaf term over the 58% share), swept over
	// tree sizes — h is integer-quantized, and the verdict must hold
	// at the DELTA-FRIENDLIEST quantization (the largest chain
	// estimate, hence the smallest ratio).
	r := row{C: C, Fb: Fb, Wl: Wl}
	t.Logf("page state: C=%.1f Fb=%.0f Wl=%.0f (4K, hash/val24, segregated)", C, Fb, Wl)
	minRatioAt := func(lambda float64) (minRatio, chainMax float64) {
		minRatio, chainMax = math.Inf(1), 0
		for _, treeN := range []float64{100_000, 1_000_000, 10_000_000} {
			chain := drainLeafTerm(r, P, treeN) / 0.58
			// The chain-side guard, and the ONLY one: the verdict
			// Fatalf below is unreachable from the denominator (even
			// at this band's top corner the min ratio stays > 0.75),
			// so this band alone pins the chain model — at-or-above
			// the measured d8 cost (a model dipping below the real
			// engine is broken) and within 2.25x of it (the
			// legitimate swept maximum is 2.22x; a dropped depth or
			// share constant lands above).
			if chain < measuredChainPerOp || chain > 2.25*measuredChainPerOp {
				t.Fatalf("chain model %.0f B/entry outside [measured %.0f, 2.25x] — inputs moved, re-derive the verdict", chain, measuredChainPerOp)
			}
			deltaPerUpdate := P * (1 + 1/lambda)
			ratio := deltaPerUpdate / chain
			minRatio = math.Min(minRatio, ratio)
			chainMax = math.Max(chainMax, chain)
		}
		return minRatio, chainMax
	}
	verdictMin := math.Inf(1)
	for _, lambda := range []float64{2, 4, 8, 16, 64, 256} {
		minRatio, chainMax := minRatioAt(lambda)
		verdictMin = math.Min(verdictMin, minRatio)
		t.Logf("delta Λ=%.0f: %.0f B/update, delta-friendliest ratio vs chain model %.2f (chain model max %.0f; measured %.0f; kill bar needs <= 0.75)",
			lambda, P*(1+1/lambda), minRatio, chainMax, measuredChainPerOp)
	}
	// The verdict anchor: RETIRED holds iff even the
	// delta-friendliest cell misses the kill bar.
	if verdictMin <= 0.75 {
		t.Fatalf("delta model beats the kill bar (best ratio %.2f) — the recorded RETIRED verdict is stale, re-derive it", verdictMin)
	}
}
