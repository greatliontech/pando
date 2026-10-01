package idxleaf

import (
	"math"
	"testing"

	"github.com/greatliontech/pando/internal/node"
)

// The page-geometry arms: logical page sizes below the engine's
// physical domain ([4096, 65536]) model sub-page slotting — several
// logical nodes per physical page — and per-tree small pages alike;
// the codecs are size-agnostic byte algebra, so the spike measures
// the geometry effect directly and the adoption mechanism (true
// small pages vs slotting) stays a later design choice. 4096 is the
// control (today's geometry). 8192/16384 are IN the engine's
// supported domain: their projections are checked against real
// engine runs at the same sizes (the upward direction the engine
// can measure today).
var pageSizes = []int{1024, 2048, 4096, 8192, 16384}

// geomCfg is the spike's node config at one logical page size.
// InlineT is pinned small enough that every corpus entry stays
// inline at every size (index entries are tens of bytes).
// GroupTarget stays at the engine default 16, which is
// near-degenerate at 1K (~1.5 groups/page on the val24 arms) — the
// group tier is an adoption-time tuning axis this spike does not
// sweep.
func geomCfg(ps int) node.Config {
	return node.Config{PageSize: ps, GroupTarget: 16, SuffixWidth: SuffixWidth, InlineT: 64, Checksums: true}
}

// firstKeys returns each page's first resident key — the separator
// stream a parent level indexes the leaves with. Full keys: suffix
// truncation is not modeled, which OVERSTATES small pages' relative
// fanout (denser trees need longer distinguishing prefixes, so the
// small-page arm would gain less from truncation than the control) —
// a bias in the small-page arm's favor, named where the projection
// margins are thin.
func firstKeys(t *testing.T, leaf leafCodec, cfg *node.Config, pages [][]byte) [][]byte {
	t.Helper()
	keys := make([][]byte, 0, len(pages))
	for _, p := range pages {
		var kb []byte
		first := true
		leaf.DecodeAll(cfg, p, &kb, func(k, _ []byte, _ *node.KeyExtentRef, _ *node.ExtentRef) {
			if first {
				keys = append(keys, append([]byte(nil), k...))
				first = false
			}
		})
	}
	if len(keys) != len(pages) {
		t.Fatalf("firstKeys: %d keys from %d pages", len(keys), len(pages))
	}
	return keys
}

// branchFanout packs the separator stream into segregated branch
// pages and returns separators per page, oracle-checked: the stream
// must be strictly ascending (a defect that truncates or reorders
// separator keys would silently inflate the fanout number), and
// every page must report exactly the count Build consumed.
func branchFanout(t *testing.T, cfg *node.Config, seps []node.Sep) float64 {
	t.Helper()
	for i := 1; i < len(seps); i++ {
		if string(seps[i-1].Key) >= string(seps[i].Key) {
			t.Fatalf("separator stream not strictly ascending at %d", i)
		}
	}
	br := node.BranchSegregated{}
	total, pages := 0, 0
	defer func() {
		// Exhaustion guard: with the whole separator stream inside
		// ONE branch page, seps/pages reports the corpus size, not
		// the page's fanout — a fabricated number that once fed the
		// model silently. The corpus must overfill the level.
		// (t.Failed() keeps a prior Fatalf's message from being
		// shadowed by this deferred one.)
		if !t.Failed() && pages < 2 {
			t.Fatalf("separator level fits %d branch page(s) — corpus too small for this geometry, raise n", pages)
		}
	}()
	for i := 0; i < len(seps); {
		page := make([]byte, cfg.PageSize)
		k := br.Build(cfg, page, seps[i:], node.UnitID(1))
		if k <= 0 {
			t.Fatalf("separator %d does not fit an empty branch page", i)
		}
		if got := br.SepCount(cfg, page); got != k {
			t.Fatalf("branch page reports %d seps, Build consumed %d", got, k)
		}
		total += k
		pages++
		i += k
	}
	if total != len(seps) {
		t.Fatalf("branch packing conserved %d of %d seps", total, len(seps))
	}
	return float64(len(seps)) / float64(pages)
}

// bufferWindow measures the buffered-branch message-window capacity
// at one geometry: messages of the arm's shape appended to a
// HALF-separator-loaded buffered page (the mid-split state a live
// interior page spends most of its life near — a separator-maximal
// page has no window at all and is exactly what the engine's split
// avoids) and to a single-separator one (the optimistic bracket).
func bufferWindow(t *testing.T, cfg *node.Config, seps []node.Sep, msg node.Msg) (loaded, empty, fanout float64) {
	t.Helper()
	bb := node.BranchBuffered{}
	count := func(page []byte) float64 {
		n := 0
		for {
			ok, err := bb.AppendMessage(cfg, page, msg)
			if err != nil {
				t.Fatal(err)
			}
			if !ok {
				break
			}
			n++
		}
		return float64(n)
	}
	full := make([]byte, cfg.PageSize)
	kMax := bb.Build(cfg, full, seps, node.UnitID(1))
	if kMax <= 0 {
		t.Fatal("no separator fits a buffered page")
	}
	half := make([]byte, cfg.PageSize)
	kHalf := max(1, kMax/2)
	if k := bb.Build(cfg, half, seps[:kHalf], node.UnitID(1)); k != kHalf {
		t.Fatalf("half-load build consumed %d of %d", k, kHalf)
	}
	bare := make([]byte, cfg.PageSize)
	if k := bb.Build(cfg, bare, seps[:1], node.UnitID(1)); k != 1 {
		t.Fatal("single-separator buffered page build failed")
	}
	// The returned fanout is read off the SAME page the loaded window
	// is measured on — the single source that makes a cross-state
	// model (fanout from one page state, window from another; round
	// 1's defect) unrepresentable here rather than merely asserted.
	fanout = float64(bb.SepCount(cfg, half))
	return count(half), count(bare), fanout
}

// row carries one geometry's measured quantities: leaf capacity C,
// segregated branch fanout Fseg (density column only), and the
// half-loaded buffered page state the projection consumes — fanout
// Fb with windows Wl (half-load) and We (single-separator bracket).
type row struct {
	C, Fseg, Fb, Wl, We float64
}

// TestGeometryModel is the page-geometry spike's measurement tier:
// per leaf layout x geometry x corpus arm x value size it measures
// leaf density (decode-identity oracle via packPages), branch
// fanout, and the buffered message window, then logs the drain-model
// projection against the 4096 control — the columns the
// kill-criterion disposition reads from. Harness-sanity oracles
// guard the measurements; two anchor assertions additionally pin the
// verdict cells (the 2K scattered win and the 2K clustered non-win)
// so model edits cannot silently move a decision that sits points
// from the bar. The empirical numbers go to the commit message.
func TestGeometryModel(t *testing.T) {
	// The corpus must overfill every geometry's separator level (the
	// branchFanout guard enforces it). The upward arms need
	// QUADRATICALLY more entries: leaves = n/C with C ∝ P, and the
	// level splits only when leaves exceed the fanout F ∝ P — so
	// n must grow ∝ P² to keep the separator level multi-page.
	// The per-size corpora are therefore different realizations of
	// one distribution (same seed, different n); densities differ
	// sub-percent across realizations.
	nFor := func(ps int) int {
		if ps > 4096 {
			k := ps / 4096
			return 50_000 * k * k
		}
		return 50_000
	}
	// Tree-size sweep: h is integer-quantized (ceil log_F L), so one
	// hardcoded size can sit in a quantization band that flatters or
	// punishes an arm; the sweep shows the band structure and the
	// reported verdict number is the WORST (highest) blended ratio
	// across sizes.
	treeSizes := []float64{100_000, 1_000_000, 10_000_000}
	for _, la := range controls {
		for _, arm := range Arms {
			for _, vs := range ValSizes {
				rows := map[int]row{}
				for _, ps := range pageSizes {
					n := nFor(ps)
					ents := arm.Gen(n, vs, 0xDECAF)
					nents := make([]node.Entry, len(ents))
					for i, e := range ents {
						nents[i] = node.Entry{Key: e.Key, Val: e.Val}
					}
					msg := node.Msg{Op: 0x01, Key: ents[0].Key, Val: ents[0].Val}
					cfg := geomCfg(ps)
					pages := packPages(t, la.leaf, &cfg, nents)
					C := float64(n) / float64(len(pages))
					keys := firstKeys(t, la.leaf, &cfg, pages)
					seps := make([]node.Sep, len(keys))
					for i, k := range keys {
						seps[i] = node.Sep{Key: k, Ptr: node.UnitID(i + 2)}
					}
					Fseg := branchFanout(t, &cfg, seps)
					Wl, We, Fb := bufferWindow(t, &cfg, seps, msg)
					if C < 4 || Fb < 2 || Wl < 1 {
						t.Fatalf("ps=%d %s/%s/val%d degenerate: C=%.1f Fb=%.1f Wl=%.0f", ps, la.name, arm.Name, vs, C, Fb, Wl)
					}
					rows[ps] = row{C: C, Fseg: Fseg, Fb: Fb, Wl: Wl, We: We}
					t.Logf("geom ps=%d leaf=%s arm=%s val=%d: C=%.1f entries/leaf, Fseg=%.1f, Fb=%.0f (half-load buffered), W=%.0f..%.0f msgs",
						ps, la.name, arm.Name, vs, C, Fseg, Fb, Wl, We)
				}
				// The drain-model projection vs the 4096 control, all
				// quantities from ONE page state — the half-loaded
				// buffered interior (fanout Fb, window Wl; the We
				// column re-runs the optimistic window bracket):
				// per-entry leaf-drain bytes scale as h*P*Fb/W (chain
				// depth multiplies both geometries' windows equally
				// and CANCELS in the ratio — the comparison is
				// geometry at equal amortization); the buffer/sidecar
				// component (the measured ~42% share the leaf term
				// omits) scales as h*P. Blend with the measured 58/42
				// split. The blend weights, the ~42% share, and the
				// h formula are model choices — the anchor assertions
				// below band the primary cell so a transposition or
				// wrong-bracket edit cannot silently move a verdict
				// that sits points from the bar.
				worstAt := map[int]float64{}
				for _, ps := range []int{1024, 2048, 8192, 16384} {
					r, base := rows[ps], rows[4096]
					worst := 0.0
					for _, treeN := range treeSizes {
						blended, leafRatio, bufRatio := project(r, base, float64(ps), treeN, false)
						weBracket, _, _ := project(r, base, float64(ps), treeN, true)
						worst = math.Max(worst, blended)
						t.Logf("proj ps=%d leaf=%s arm=%s val=%d treeN=%.0e: leafRatio=%.2f bufRatio=%.2f blended=%.2f (win %.0f%%) [We-bracket %.2f]",
							ps, la.name, arm.Name, vs, treeN, leafRatio, bufRatio, blended, (1-blended)*100, weBracket)
					}
					worstAt[ps] = worst
					spanPages := base.C / r.C
					t.Logf("proj ps=%d leaf=%s arm=%s val=%d: WORST blended=%.2f (win %.0f%%), spanPageRatio=%.2f",
						ps, la.name, arm.Name, vs, worst, (1-worst)*100, spanPages)
				}
				if la.name == "segregated" && arm.Name == "clustered" && vs == 24 {
					// Second anchor: the non-win cell. Pins the
					// "clustered val24 is flat at 2K" verdict and
					// gives the blend weights an anchor with teeth
					// (leafRatio and bufRatio diverge here, so a
					// weight transposition moves this cell where the
					// primary cell is insensitive to it).
					if w := worstAt[2048]; w < 0.93 || w > 1.08 {
						t.Fatalf("non-win cell moved: 2K clustered/val24 worst blended %.2f outside [0.93, 1.08]", w)
					}
				}
				if la.name == "segregated" && arm.Name == "hash" && vs == 24 {
					// Anchor assertions on the verdict cell: the band
					// is wide enough for measurement drift, tight
					// enough that a blend transposition, a wrong
					// window bracket, or an h-formula edit trips it;
					// the monotonicity relation (1K strictly better
					// bytes than 2K — P dominates the model there)
					// catches sign/ratio inversions.
					// The upper bound IS the decision boundary (win
					// >= 20% ⇔ blended <= 0.80): a drift past it must
					// fail the test and force a re-disposition, never
					// pass inside a band wider than the bar.
					if w := worstAt[2048]; w < 0.45 || w > 0.80 {
						t.Fatalf("verdict cell moved: 2K hash/val24 worst blended %.2f outside [0.45, 0.80]", w)
					}
					if worstAt[1024] >= worstAt[2048] {
						t.Fatalf("monotonicity broken: 1K worst blended %.2f not below 2K's %.2f", worstAt[1024], worstAt[2048])
					}
				}
			}
		}
	}
}

// drainTerm is the drain model's absolute leaf-drain bytes per
// entry: h·P·Fb/((1+d)·W) at the landed chain depth d=8, with
// h = ceil(log_Fb(treeN/C)). The ONE home for the form — the
// geometry projection consumes it as a ratio (where depth cancels)
// and the delta model as an absolute cost, so the two cannot drift
// on conventions.
func drainTerm(C, Fb, W, P, treeN float64) float64 {
	h := math.Ceil(math.Log(treeN/C) / math.Log(Fb))
	return h * P * Fb / (9 * W)
}

// drainLeafTerm is drainTerm from a measured row's half-load state.
func drainLeafTerm(r row, P, treeN float64) float64 {
	return drainTerm(r.C, r.Fb, r.Wl, P, treeN)
}

// project computes the drain-model blended byte ratio of geometry r
// (page size P) against the 4096 control, at tree size treeN, from
// the half-loaded buffered page state (fanout Fb, window Wl; we=true
// re-runs the optimistic single-separator window bracket). Chain
// depth multiplies both windows equally and cancels in the ratio; h
// is ceil(log_Fb(leaves)) per geometry.
func project(r, base row, P, treeN float64, we bool) (blended, leafRatio, bufRatio float64) {
	w := func(x row) float64 {
		if we {
			return x.We
		}
		return x.Wl
	}
	h := func(x row) float64 {
		return math.Ceil(math.Log(treeN/x.C) / math.Log(x.Fb))
	}
	leafRatio = drainTerm(r.C, r.Fb, w(r), P, treeN) / drainTerm(base.C, base.Fb, w(base), 4096, treeN)
	bufRatio = (h(r) * P) / (h(base) * 4096)
	blended = 0.58*leafRatio + 0.42*bufRatio
	return blended, leafRatio, bufRatio
}

// BenchmarkSpanDecode prices the read-tax per-page component: decode
// a 500-entry span at each geometry — the page-boundary overhead a
// collapse scan pays more often on small pages. Within-run ratios
// only (cross-run absolutes are not comparable); decision numbers
// come from the quiet box.
func BenchmarkSpanDecode(b *testing.B) {
	const n = 50_000
	arm := Arms[0] // hash: the adversarial scatter the index residual lives on
	ents := arm.Gen(n, 24, 0xDECAF)
	nents := make([]node.Entry, len(ents))
	for i, e := range ents {
		nents[i] = node.Entry{Key: e.Key, Val: e.Val}
	}
	for _, ps := range pageSizes {
		cfg := geomCfg(ps)
		pages := packPages(b, node.LeafSegregated{}, &cfg, nents)
		perPage := float64(n) / float64(len(pages))
		span := int(math.Ceil(500 / perPage)) // pages per 500-entry span
		b.Run(map[int]string{1024: "1K", 2048: "2K", 4096: "4K"}[ps], func(b *testing.B) {
			var kb []byte
			sink, entries := 0, 0
			for i := 0; b.Loop(); i++ {
				start := (i * 7) % (len(pages) - span)
				for _, p := range pages[start : start+span] {
					(node.LeafSegregated{}).DecodeAll(&cfg, p, &kb, func(k, v []byte, _ *node.KeyExtentRef, _ *node.ExtentRef) {
						sink += len(k)
						entries++
					})
				}
			}
			_ = sink
			// Spans at different geometries round to different entry
			// counts; ns/entry is the comparable column, ns/op is not.
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(entries), "ns/entry")
		})
	}
}
