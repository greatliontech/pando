package tree

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/greatliontech/pando/internal/node"
)

// TestSplitPivotBuildsUnderShuffledPuts: every insertion order of a
// valid key set is a valid write sequence, so no order may fail a
// split. The differential loader's ivl-segb/heavykeys/6000 oracle,
// sorted and then shuffled with a fixed seed, once drove a split to
// choose a pivot whose right half did not build (put 2070 of 5989).
func TestSplitPivotBuildsUnderShuffledPuts(t *testing.T) {
	var lc layoutCase
	for _, c := range loadLayouts() {
		if c.name == "ivl-segb" {
			lc = c
		}
	}
	var sh opShape
	for _, s := range loadShapes() {
		if s.name == "heavykeys" {
			sh = s
		}
	}
	if lc.name == "" || sh.name == "" {
		t.Fatal("layout or shape not found")
	}
	const n = 6000
	rng := rand.New(rand.NewPCG(uint64(n), 7))
	cfg := sh.cfg()
	oracle := map[string]string{}
	for i := 0; i < n; i++ {
		oracle[string(sh.key(rng, i))] = string(sh.val(rng, i))
	}
	keys := make([]string, 0, len(oracle))
	for k := range oracle {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	order := rand.New(rand.NewPCG(343, 343))
	order.Shuffle(len(keys), func(i, j int) { keys[i], keys[j] = keys[j], keys[i] })
	mp := newMemPager()
	tr := NewWriter(cfg, lc.leaf, lc.branch, 0, mp, nil)
	for i, k := range keys {
		if err := tr.Put([]byte(k), []byte(oracle[k])); err != nil {
			t.Fatalf("put %d of %d: %v", i, len(keys), err)
		}
	}
	checkAgainst(t, tr, oracle, rng)
}

// TestLeafPivotFindsAnyFeasible: the pivot chooser returns a k whose
// right half builds whenever any such k exists, the one nearest the
// balanced pivot (fuller left on a tie) — or the largest at the
// right edge — and reports none only when none exists. The oracle
// builds every candidate. Entry sets are block-structured (runs of
// keys sharing a long segment, boundaries sharing only the page-wide
// prefix) so suffix fit is non-monotone in the pivot on many draws.
func TestLeafPivotFindsAnyFeasible(t *testing.T) {
	rng := rand.New(rand.NewPCG(5, 17))
	seen := struct{ feasible, none, below, above, keyExt int }{}
	for iter := 0; iter < 3000; iter++ {
		cfg := node.Config{
			PageSize:    []int{4096, 8192}[rng.IntN(2)],
			GroupTarget: []int{4, 8, 16}[rng.IntN(3)],
			SuffixWidth: []int{0, 8}[rng.IntN(2)],
		}
		var layout Leaf = node.LeafInterleaved{}
		if rng.IntN(2) == 0 {
			layout = node.LeafSegregated{}
		}
		tr := &Tree{cfg: cfg, leaf: layout}
		prefix := bytes.Repeat([]byte{'p'}, 50+rng.IntN(250))
		// A third of the sets carry overflow keys: each fills a large
		// share of the page, so they stay rare within a set.
		overflowSet := rng.IntN(3) == 0
		n := 8 + rng.IntN(120)
		ents := make([]node.Entry, 0, n)
		for block := 0; len(ents) < n; block++ {
			seg := bytes.Repeat([]byte{byte('a' + block%26)}, 20+rng.IntN(380))
			size := 1 + rng.IntN(40)
			for i := 0; i < size && len(ents) < n; i++ {
				key := slices.Concat(prefix, seg, []byte(fmt.Sprintf("%02x%02x", block, i)))
				val := bytes.Repeat([]byte{'v'}, 1+rng.IntN(50))
				e := node.Entry{Key: key, Val: val}
				// Overflow forms, now and then: an overflow key — past
				// the inline threshold, T bytes resident — forces a
				// restart and closes its group (the cadence reset the
				// suffix-fit argument must survive) and fills a large
				// share of the page; a value extent is a fixed-size
				// reference in the page. The tail extends the key past
				// its unique suffix, so the set stays sorted.
				if overflowSet && rng.IntN(25) == 0 {
					if t := node.DeriveInlineT(&cfg); len(key) <= t {
						key = append(key, bytes.Repeat([]byte{'z'}, t-len(key)+1+rng.IntN(64))...)
						e.Key = key
					}
					e.KeyExt = &node.KeyExtentRef{Page: 7, Len: uint32(len(key))}
					seen.keyExt++
				}
				if rng.IntN(12) == 0 {
					e.Val, e.ValExt = nil, &node.ExtentRef{Page: 9, Len: 5000}
				}
				ents = append(ents, e)
			}
		}
		stage := make([]byte, cfg.PageSize)
		lcps := node.AdjacentLCPs(nil, ents)
		kmax := min(layout.Build(&cfg, stage, ents), n-1)
		if kmax < 1 {
			continue
		}
		var feasible []int
		for k := 0; k <= kmax; k++ {
			// The dry run must agree with the build on every suffix,
			// with and without the precomputed prefix lengths.
			built := layout.Build(&cfg, stage, ents[k:])
			if fit := layout.Fit(&cfg, ents[k:], lcps[k:]); fit != built {
				t.Fatalf("iter %d: Fit(ents[%d:]) = %d, Build = %d", iter, k, fit, built)
			}
			if fit := layout.Fit(&cfg, ents[k:], nil); fit != built {
				t.Fatalf("iter %d: Fit(ents[%d:], nil) = %d, Build = %d", iter, k, fit, built)
			}
			if k >= 1 && built == n-k {
				feasible = append(feasible, k)
			}
		}
		for _, rightEdge := range []bool{false, true} {
			k, ok, err := tr.leafPivot(&cfg, ents, lcps, kmax, rightEdge)
			if err != nil {
				t.Fatalf("iter %d: leafPivot err: %v", iter, err)
			}
			if len(feasible) == 0 {
				if ok {
					t.Fatalf("iter %d: chose %d with no feasible pivot", iter, k)
				}
				seen.none++
				continue
			}
			if !ok || !slices.Contains(feasible, k) {
				t.Fatalf("iter %d: chose %d ok=%v, feasible %v", iter, k, ok, feasible)
			}
			if layout.Build(&cfg, stage, ents[:k]) != k {
				t.Fatalf("iter %d: left half %d does not build", iter, k)
			}
			pool := feasible
			if cfg.SuffixWidth > 0 {
				var distinct []int
				for _, f := range feasible {
					if !node.SameLogicalKey(ents[f-1].Key, ents[f].Key, cfg.SuffixWidth) {
						distinct = append(distinct, f)
					}
				}
				if len(distinct) > 0 {
					pool = distinct
				}
			}
			want := pool[len(pool)-1]
			if !rightEdge {
				kb := tr.balancedPivot(ents, 1, kmax)
				want = pool[0]
				for _, f := range pool {
					if abs(f-kb) < abs(want-kb) || (abs(f-kb) == abs(want-kb) && f > want) {
						want = f
					}
				}
				switch {
				case want < kb:
					seen.below++
				case want > kb:
					seen.above++
				}
			}
			if k != want {
				t.Fatalf("iter %d (rightEdge %v): chose %d, want %d of pool %v (feasible %v)", iter, rightEdge, k, want, pool, feasible)
			}
			seen.feasible++
		}
	}
	// The draws must exercise every branch of the scan, or the property
	// pins nothing: a nearest pivot below the balanced one, one above,
	// and sets with no feasible pivot at all.
	if seen.below == 0 || seen.above == 0 || seen.none == 0 || seen.keyExt == 0 {
		t.Fatalf("draws exercised below=%d above=%d none=%d keyExt=%d (feasible %d)", seen.below, seen.above, seen.none, seen.keyExt, seen.feasible)
	}
}

func abs(x int) int {
	if x < 0 {
		return -x
	}
	return x
}

// TestSegregatedBranchAt64KNode: a tree whose branch layout is the
// segregated or buffered one, at the largest node size the geometry
// admits, takes long keys in random order and reads every one back.
// Two key shapes reach the heap bound by both writers: one long shared
// prefix, where branch pages grown by splicing from a single separator
// carry no page prefix and full keys; and sixteen first-byte groups
// over a long body, where built pages spanning groups have no shared
// prefix and separators that cannot shorten past the body.
func TestSegregatedBranchAt64KNode(t *testing.T) {
	body := strings.Repeat("k", 1500)
	shapes := []struct {
		name string
		key  func(rng *rand.Rand) string
	}{
		{"prefix", func(rng *rand.Rand) string { return body + fmt.Sprintf("/%08d", rng.IntN(1<<24)) }},
		{"groups", func(rng *rand.Rand) string {
			return string(rune('a'+rng.IntN(16))) + body + fmt.Sprintf("/%08d", rng.IntN(1<<24))
		}},
	}
	for _, sh := range shapes {
		for _, lc := range []layoutCase{
			{"ivl-segb", node.LeafInterleaved{}, node.BranchSegregated{}},
			{"seg-segb", node.LeafSegregated{}, node.BranchSegregated{}},
			{"ivl-buffered", node.LeafInterleaved{}, node.BranchBuffered{}},
		} {
			t.Run(sh.name+"/"+lc.name, func(t *testing.T) {
				cfg := node.Config{PageSize: 65536, GroupTarget: 16}
				tr := NewWriter(cfg, lc.leaf, lc.branch, 0, newMemPager(), nil)
				rng := rand.New(rand.NewPCG(1, 1))
				oracle := map[string]string{}
				for i := 0; i < 20000; i++ {
					k := sh.key(rng)
					if err := tr.Put([]byte(k), []byte("v")); err != nil {
						t.Fatalf("put %d: %v", i, err)
					}
					oracle[k] = "v"
				}
				checkOracle(t, tr, oracle, rng) // buffered trees answer through Get and a merged scan
			})
		}
	}
}

// TestTreeDerivesThresholdFromItsLayouts: a tree's inline threshold
// derives from the layouts it runs, whatever the config it was handed
// names (REQ-format-inline-threshold): at a 64 KiB node a plain-branch
// tree keeps the threshold its own page types admit, a segregated- or
// buffered-branch tree pays its heap bound, and a config naming other
// layouts (or none) cannot skew either.
func TestTreeDerivesThresholdFromItsLayouts(t *testing.T) {
	derive := func(l Leaf, b Branch) int {
		return node.DeriveInlineT(&node.Config{PageSize: 65536, GroupTarget: 16, LeafType: l.Type(), BranchType: b.Type()})
	}
	for _, lc := range []layoutCase{
		{"ivl-plain", node.LeafInterleaved{}, node.BranchPlain{}},
		{"seg-plain", node.LeafSegregated{}, node.BranchPlain{}},
		{"ivl-segb", node.LeafInterleaved{}, node.BranchSegregated{}},
		{"ivl-buffered", node.LeafInterleaved{}, node.BranchBuffered{}},
	} {
		for _, named := range []node.Config{
			{PageSize: 65536, GroupTarget: 16},
			{PageSize: 65536, GroupTarget: 16, LeafType: node.PageLeafSegregated, BranchType: node.PageBranchSegBase},
			{PageSize: 65536, GroupTarget: 16, LeafType: node.PageLeafInterleaved, BranchType: node.PageBranchPlain},
		} {
			tr := NewReader(named, lc.leaf, lc.branch, 0, newMemPager())
			if want := derive(lc.leaf, lc.branch); tr.inlineT != want {
				t.Fatalf("%s under config naming %#x/%#x: T=%d, its layouts derive %d", lc.name, named.LeafType, named.BranchType, tr.inlineT, want)
			}
		}
	}
	if p, s := derive(node.LeafInterleaved{}, node.BranchPlain{}), derive(node.LeafInterleaved{}, node.BranchSegregated{}); p <= s {
		t.Fatalf("64 KiB: plain-branch T=%d not above the segregated branch's %d", p, s)
	}
}

// TestWeightedMedianPinsBothPivots: the one halving walk behind the
// leaf and branch pivots — the first prefix whose weight reaches half
// the total, none for fewer than two items or when the last item
// outweighs the rest — and each
// pivot's convention over it: the leaf pivot is the left half's count,
// the separator pivot the promoted median's index, both clamped.
func TestWeightedMedianPinsBothPivots(t *testing.T) {
	for _, c := range []struct {
		ws   []int
		want int
	}{
		{[]int{1, 1, 1, 1}, 1},   // 2 of 4 at index 1
		{[]int{1, 1, 1}, 1},      // 2 of 3 reaches half at index 1
		{[]int{5, 1, 1, 1}, 0},   // the first item alone is half
		{[]int{1, 1}, 0},         // two items: the first holds half
		{[]int{1, 2}, -1},        // two items: the second outweighs the first
		{[]int{1, 1, 1, 10}, -1}, // the last outweighs the rest
		{[]int{7}, -1},           // one item: no prefix short of the whole
		{nil, -1},
	} {
		if i := weightedMedian(c.ws); i != c.want {
			t.Fatalf("weightedMedian(%v) = %d want %d", c.ws, i, c.want)
		}
	}
	tr := &Tree{}
	ents := []node.Entry{{Key: []byte("a"), Val: make([]byte, 100)}, {Key: []byte("b")}, {Key: []byte("c")}, {Key: []byte("d")}}
	if k := tr.balancedPivot(ents, 1, 3); k != 1 {
		t.Fatalf("leaf pivot over a heavy first entry: %d, want 1 (the left half's count)", k)
	}
	if k := tr.balancedPivot(ents, 2, 3); k != 2 {
		t.Fatalf("leaf pivot clamped to kmin: %d, want 2", k)
	}
	even := []node.Entry{{Key: []byte("a")}, {Key: []byte("b")}, {Key: []byte("c")}, {Key: []byte("d")}}
	if k := tr.balancedPivot(even, 1, 3); k != 2 {
		t.Fatalf("leaf pivot over equal weights: %d, want 2 (two entries left, the median's index plus one)", k)
	}
	heavyLast := []node.Entry{{Key: []byte("a")}, {Key: []byte("b")}, {Key: []byte("c"), Val: make([]byte, 100)}}
	if k := tr.balancedPivot(heavyLast, 1, 2); k != 2 {
		t.Fatalf("leaf pivot with the last entry outweighing the rest: %d, want kmax 2", k)
	}
	seps := []node.Sep{{Key: []byte("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")}, {Key: []byte("b")}, {Key: []byte("c")}, {Key: []byte("d")}}
	if m := tr.balancedSepPivot(seps, 0, 3); m != 0 {
		t.Fatalf("separator pivot over a heavy first separator: %d, want 0 (the median's index)", m)
	}
	sepHeavyLast := []node.Sep{{Key: []byte("a")}, {Key: []byte("b")}, {Key: []byte("cccccccccccccccccccccccccccccccccccccccc")}}
	if m := tr.balancedSepPivot(sepHeavyLast, 0, 2); m != 2 {
		t.Fatalf("separator pivot with the last outweighing the rest: %d, want mmax 2", m)
	}
}

// TestPivotScratchAllocatesOnce: a tree's first split sizes its weight
// scratch once; the pivots allocate nothing after that, and the first
// pivot on a fresh tree allocates at most once.
func TestPivotScratchAllocatesOnce(t *testing.T) {
	ents := make([]node.Entry, 200)
	for i := range ents {
		ents[i] = node.Entry{Key: []byte(fmt.Sprintf("k%03d", i)), Val: []byte("v")}
	}
	// AllocsPerRun warms up with one unmeasured call, so the fresh
	// tree is made inside the measured function: its own allocation
	// plus at most one for the scratch.
	if n := testing.AllocsPerRun(5, func() { (&Tree{}).balancedPivot(ents, 1, 199) }); n > 2 {
		t.Fatalf("a fresh tree's first pivot allocated %v times (the tree included), want at most 2", n)
	}
	tr := &Tree{}
	tr.balancedPivot(ents, 1, 199)
	if n := testing.AllocsPerRun(20, func() { tr.balancedPivot(ents, 1, 199) }); n != 0 {
		t.Fatalf("a warm tree's pivot allocated %v times, want 0", n)
	}
	seps := make([]node.Sep, 200)
	for i := range seps {
		seps[i] = node.Sep{Key: []byte(fmt.Sprintf("s%03d", i)), Ptr: node.UnitID(i + 1)}
	}
	if n := testing.AllocsPerRun(5, func() { (&Tree{}).balancedSepPivot(seps, 0, 198) }); n > 2 {
		t.Fatalf("a fresh tree's first separator pivot allocated %v times (the tree included), want at most 2", n)
	}
	if n := testing.AllocsPerRun(20, func() { tr.balancedSepPivot(seps, 0, 198) }); n != 0 {
		t.Fatalf("a warm tree's separator pivot allocated %v times, want 0", n)
	}
}

// TestBranchSplitSurvivesAPrefixBreak pins the branch split on the
// write that breaks a page's shared prefix: thousands of keys under
// one long prefix, then keys under another — above or below it,
// ascending or descending, short or past the inline threshold. The
// incoming separator shares nothing with the page's, so every stored
// suffix grows back to its full key when the page's prefix falls to
// nothing — the builder must still report the largest front fill
// (the prefix-sharing separators under their own prefix), the
// balanced pivot must be clamped up to the smallest whose right side
// fits, and no in-spec write may fail as corrupt.
func TestBranchSplitSurvivesAPrefixBreak(t *testing.T) {
	shapes := []struct {
		name string
		keys func() []string
	}{
		{"higher-ascending", func() []string {
			return append(prefixedKeys(strings.Repeat("A", 60), 30000, false), breakKeys("B", 2000, false)...)
		}},
		{"lower-ascending", func() []string {
			return append(prefixedKeys(strings.Repeat("B", 60), 30000, false), breakKeys("A", 2000, false)...)
		}},
		{"lower-descending", func() []string {
			return append(prefixedKeys(strings.Repeat("B", 60), 30000, true), breakKeys("A", 2000, true)...)
		}},
		{"overflow-prefix", func() []string {
			return append(prefixedKeys(strings.Repeat("A", 400), 20000, false), breakKeys("B", 2000, false)...)
		}},
		{"overflow-prefix-lower", func() []string {
			return append(prefixedKeys(strings.Repeat("B", 400), 20000, false), breakKeys("A", 2000, false)...)
		}},
	}
	for _, lc := range []layoutCase{
		{"ivl-plain", node.LeafInterleaved{}, node.BranchPlain{}},
		{"ivl-segb", node.LeafInterleaved{}, node.BranchSegregated{}},
		{"ivl-buffered", node.LeafInterleaved{}, node.BranchBuffered{}},
	} {
		for _, sh := range shapes {
			t.Run(lc.name+"/"+sh.name, func(t *testing.T) {
				cfg := node.Config{PageSize: 4096, GroupTarget: 16}
				m := newMemPager()
				tr := NewWriter(cfg, lc.leaf, lc.branch, 0, m, nil)
				keys := sh.keys()
				for i, k := range keys {
					if err := tr.Put([]byte(k), []byte("v")); err != nil {
						t.Fatalf("put %d (%q): %v", i, k, err)
					}
				}
				// The cursor, not the structural walk: a buffered branch's
				// undelivered messages are the tree's content too, and only
				// the cursor merges them.
				c := tr.Cursor()
				count := 0
				for ok := c.First(); ok; ok = c.Next() {
					count++
				}
				if err := c.Err(); err != nil || count != len(keys) {
					t.Fatalf("cursor found %d keys (err %v), put %d", count, err, len(keys))
				}
				for i := 0; i < len(keys); i += 97 {
					if _, ok, err := tr.Get([]byte(keys[i])); !ok || err != nil {
						t.Fatalf("get %q: ok=%v err=%v", keys[i], ok, err)
					}
				}
			})
		}
	}
}

// prefixedKeys are n keys under prefix with a hex counter, ascending
// or descending in insertion order.
func prefixedKeys(prefix string, n int, desc bool) []string {
	keys := make([]string, n)
	for i := range keys {
		j := i
		if desc {
			j = n - 1 - i
		}
		keys[i] = fmt.Sprintf("%s%06x", prefix, j)
	}
	return keys
}

// breakKeys are n 64-byte keys under a one-byte prefix sharing nothing
// with a prefixed run, ascending or descending.
func breakKeys(lead string, n int, desc bool) []string {
	keys := make([]string, n)
	for i := range keys {
		j := i
		if desc {
			j = n - 1 - i
		}
		keys[i] = fmt.Sprintf("%s%063d", lead, j)
	}
	return keys
}

// TestSeparatorTruncationAvoidsVersionSuffixes verifies
// REQ-format-separator-truncation across normal Puts (scattered,
// right-edge append, and overflow-key versions) and fallback when one
// logical key's version run fills an entire leaf.
func TestSeparatorTruncationAvoidsVersionSuffixes(t *testing.T) {
	const w = 13
	suffix := func(v int) string {
		var b [w]byte
		for i := w - 1; i >= 0; i-- {
			b[i] = byte(v)
			v >>= 8
		}
		return string(b[:])
	}
	checkNoSuffixInBranches := func(t *testing.T, tr *Tree, logicalPrefixLen int) {
		t.Helper()
		var walk func(id node.UnitID)
		walk = func(id node.UnitID) {
			b := tr.r.Run(id, tr.runUnits)
			if node.TypeOf(b) == tr.leaf.Type() {
				return
			}
			var kb []byte
			if err := tr.branch.DecodeAll(&tr.cfg, b, &kb, func(s node.Sep) {
				sepLen := len(s.Key)
				if s.KeyExt != nil {
					sepLen = int(s.KeyExt.Len)
				}
				if sepLen > logicalPrefixLen {
					t.Fatalf("branch separator len %d > logical prefix len %d (%x): suffix bytes leaked into branch", sepLen, logicalPrefixLen, s.Key)
				}
			}); err != nil {
				t.Fatal(err)
			}
			if err := tr.branch.Children(&tr.cfg, b, walk); err != nil {
				t.Fatal(err)
			}
		}
		walk(tr.Root())
	}

	t.Run("inline-scattered-and-append", func(t *testing.T) {
		cfg := node.Config{PageSize: 4096, GroupTarget: 8, SuffixWidth: w, Checksums: true}
		for _, order := range []string{"append", "scattered"} {
			t.Run(order, func(t *testing.T) {
				mp := newMemPager()
				tr := NewWriter(cfg, node.LeafSegregated{}, node.BranchSegregated{}, 0, mp, nil)
				const nLogical = 80
				const nVers = 6
				type kv struct{ k, v []byte }
				var items []kv
				for lk := 0; lk < nLogical; lk++ {
					p := fmt.Sprintf("/db/1/c/2/d/%08d", lk) // 20-byte logical prefix
					for v := 0; v < nVers; v++ {
						items = append(items, kv{k: []byte(p + suffix(v)), v: bytes.Repeat([]byte("V"), 48)})
					}
				}
				if order == "scattered" {
					rng := rand.New(rand.NewPCG(19, 73))
					rng.Shuffle(len(items), func(i, j int) { items[i], items[j] = items[j], items[i] })
				}
				for _, it := range items {
					if err := tr.Put(it.k, it.v); err != nil {
						t.Fatal(err)
					}
				}
				checkNoSuffixInBranches(t, tr, 20)
			})
		}
	})

	t.Run("overflow-logical-keys", func(t *testing.T) {
		cfg := node.Config{PageSize: 4096, GroupTarget: 4, SuffixWidth: w, InlineT: 64, Checksums: true}
		mp := newMemPager()
		tr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchPlain{}, 0, mp, nil)
		stem := strings.Repeat("P", 90) // > InlineT=64, divergence past InlineT
		for lk := 0; lk < 16; lk++ {
			p := fmt.Sprintf("%s/%04d", stem, lk) // 95-byte logical prefix
			for v := 0; v < 3; v++ {
				if err := tr.Put([]byte(p+suffix(v)), []byte("val")); err != nil {
					t.Fatal(err)
				}
			}
		}
		checkNoSuffixInBranches(t, tr, 95)
	})

	t.Run("dense-group-escalates-before-intra-logical-fallback", func(t *testing.T) {
		// In-place inserts grow a restart group up to GroupCap (16 when
		// GroupTarget == 4). With 6 versions of A and 9 versions of B
		// sharing an 1199-byte prefix, the sole distinct-logical-key
		// boundary k == 6 fails Fit at GroupTarget == 4 (9 entries need 3
		// full-key restarts) while intra-logical-key splits k == 7..8 pass
		// Fit at GroupTarget == 4. splitLeaf must escalate GroupTarget up
		// to GroupCap in distinctLogical mode before falling back.
		for _, appendOrder := range []bool{true, false} {
			name := "right-edge"
			if !appendOrder {
				name = "interior"
			}
			t.Run(name, func(t *testing.T) {
				cfg := node.Config{PageSize: 4096, GroupTarget: 4, SuffixWidth: w, Checksums: true}
				mp := newMemPager()
				tr := NewWriter(cfg, node.LeafSegregated{}, node.BranchSegregated{}, 0, mp, nil)
				pref := strings.Repeat("P", 900)
				val := bytes.Repeat([]byte("V"), 190)
				if !appendOrder {
					// Seed a higher leaf first so the target leaf is not rightmost.
					for v := 0; v < 12; v++ {
						if err := tr.Put([]byte(pref+"Z"+suffix(v)), val); err != nil {
							t.Fatal(err)
						}
					}
				}
				tr.splitEscalations = 0
				// Seed Group 0 with A(0) and B(9) while cnt < GroupTarget(4),
				// splice A(1..4) and B(0..8) mid-group to reach 15 entries in
				// Group 0, then append B(10) to force splitLeaf at n == 16.
				if err := tr.Put([]byte(pref+"A"+suffix(0)), val); err != nil {
					t.Fatal(err)
				}
				if err := tr.Put([]byte(pref+"B"+suffix(9)), val); err != nil {
					t.Fatal(err)
				}
				for v := 1; v < 5; v++ {
					if err := tr.Put([]byte(pref+"A"+suffix(v)), val); err != nil {
						t.Fatal(err)
					}
				}
				for v := 0; v < 9; v++ {
					if err := tr.Put([]byte(pref+"B"+suffix(v)), val); err != nil {
						t.Fatal(err)
					}
				}
				if err := tr.Put([]byte(pref+"B"+suffix(10)), val); err != nil {
					t.Fatal(err)
				}
				if tr.splitEscalations == 0 {
					t.Fatalf("expected splitLeaf to escalate GroupTarget for distinct-logical-key split")
				}
				checkNoSuffixInBranches(t, tr, 901)
			})
		}
	})

	t.Run("single-logical-key-fills-leaf-fallback", func(t *testing.T) {
		cfg := node.Config{PageSize: 4096, GroupTarget: 8, SuffixWidth: w, Checksums: true}
		mp := newMemPager()
		tr := NewWriter(cfg, node.LeafSegregated{}, node.BranchSegregated{}, 0, mp, nil)
		for v := 0; v < 120; v++ {
			if err := tr.Put([]byte("same-logical-key"+suffix(v)), bytes.Repeat([]byte("X"), 64)); err != nil {
				t.Fatalf("fallback split refused at version %d: %v", v, err)
			}
		}
		c := tr.Cursor()
		n := 0
		for ok := c.First(); ok; ok = c.Next() {
			n++
		}
		if n != 120 || c.Err() != nil {
			t.Fatalf("read back %d entries, err %v", n, c.Err())
		}
	})
}
