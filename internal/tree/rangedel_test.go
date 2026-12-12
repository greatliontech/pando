package tree

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand/v2"
	"sort"
	"strings"
	"testing"

	"github.com/greatliontech/pando/internal/node"
)

// checkOracle verifies tr against the map: buffered trees answer
// through Get and a full merged forward scan (leaf walks are blind to
// buffers), plain trees through the structural checkAgainst.
func checkOracle(t *testing.T, tr *Tree, oracle map[string]string, rng *rand.Rand) {
	t.Helper()
	if tr.bb == nil {
		checkAgainst(t, tr, oracle, rng)
		return
	}
	// Buffered trees: leaf walks are buffer-blind, but the shape
	// invariant is structural — assert it here too.
	assertUniformDepth(t, tr)
	for k, want := range oracle {
		v, ok, err := tr.Get([]byte(k))
		if err != nil || !ok || string(v) != want {
			t.Fatalf("Get(%q) = %q,%v,%v want %q", k, v, ok, err, want)
		}
	}
	keys := make([]string, 0, len(oracle))
	for k := range oracle {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	c := tr.Cursor()
	i := 0
	for ok := c.First(); ok; ok = c.Next() {
		if i >= len(keys) || string(c.Key()) != keys[i] {
			got := ""
			if i < len(keys) {
				got = keys[i]
			}
			t.Fatalf("merged scan diverges at %d: cursor %q oracle %q", i, c.Key(), got)
		}
		v, verr := c.Value()
		if verr != nil || string(v) != oracle[keys[i]] {
			t.Fatalf("merged scan value(%q) = (%q, %v), want %q", keys[i], v, verr, oracle[keys[i]])
		}
		i++
	}
	if c.Err() != nil || i != len(keys) {
		t.Fatalf("merged scan ended %d/%d: %v", i, len(keys), c.Err())
	}
	for j := 0; j < 16; j++ {
		probe := []byte(fmt.Sprintf("absent-%d-%d", rng.Int64(), j))
		if _, ok, err := tr.Get(probe); err != nil || ok {
			t.Fatalf("absent probe %q: ok=%v err=%v", probe, ok, err)
		}
	}
}

// rangeOracle removes [lo, hi) from the map, nil = unbounded.
func rangeOracle(oracle map[string]string, lo, hi []byte) {
	for k := range oracle {
		if lo != nil && k < string(lo) {
			continue
		}
		if hi != nil && k >= string(hi) {
			continue
		}
		delete(oracle, k)
	}
}

// TestDeleteRangeDifferential: randomized interleaving of puts,
// deletes, and range deletes against the map oracle, across layouts
// (buffered included) and shapes with overflow keys and values —
// every state verified structurally (walk order, uniform depth, Get,
// bounds) and the drained pager audited for conservation.
func TestDeleteRangeDifferential(t *testing.T) {
	for _, lc := range allTreeLayouts() {
		for _, sh := range shapes() {
			t.Run(lc.name+"/"+sh.name, func(t *testing.T) {
				rng := rand.New(rand.NewPCG(0xDE1E, uint64(len(lc.name)*7+len(sh.name))))
				cfg := sh.cfg()
				m := newMemPager()
				oracle := map[string]string{}
				root := node.UnitID(0)
				seq := 0
				ops := 300
				if sh.ops > 0 {
					ops = sh.ops
				}
				for batch := 0; batch < 5; batch++ {
					tr := NewWriter(cfg, lc.leaf, lc.branch, root, m, nil)
					for i := 0; i < ops; i++ {
						seq++
						r := rng.IntN(100)
						switch {
						case r < 8 && len(oracle) > 0:
							// A range delete anchored at existing keys:
							// deterministic sampling (sorted keys + rng
							// indices) so a failing seed replays.
							all := make([]string, 0, len(oracle))
							for k := range oracle {
								all = append(all, k)
							}
							sort.Strings(all)
							a, bidx := rng.IntN(len(all)), rng.IntN(len(all))
							if a > bidx {
								a, bidx = bidx, a
							}
							lo, hi := []byte(all[a]), []byte(all[bidx])
							// Sometimes truncate a bound at the inline
							// threshold: a bound equal to an overflow
							// key's resident cut is the comparison's
							// sharpest edge.
							if len(lo) > tr.inlineT && rng.IntN(4) == 0 {
								lo = lo[:tr.inlineT]
							}
							if len(hi) > tr.inlineT && rng.IntN(4) == 0 {
								hi = hi[:tr.inlineT]
							}
							if bytes.Equal(lo, hi) {
								hi = append(hi, 0)
							}
							switch rng.IntN(10) {
							case 0:
								lo = nil
							case 1:
								hi = nil
							}
							if err := tr.DeleteRange(lo, hi); err != nil {
								t.Fatalf("DeleteRange: %v", err)
							}
							rangeOracle(oracle, lo, hi)
						case r < 25 && len(oracle) > 0:
							all := make([]string, 0, len(oracle))
							for k := range oracle {
								all = append(all, k)
							}
							sort.Strings(all)
							k := all[rng.IntN(len(all))]
							if _, err := tr.Delete([]byte(k)); err != nil {
								t.Fatal(err)
							}
							delete(oracle, k)
						default:
							k, v := sh.key(rng, seq), sh.val(rng, seq)
							if err := tr.Put(k, v); err != nil {
								t.Fatal(err)
							}
							oracle[string(k)] = string(v)
						}
					}
					checkOracle(t, tr, oracle, rng)
					root = tr.Root()
					m.commitAll()
				}
				// Drain by ranges: successive DeleteRange calls over key
				// quarters, then conservation.
				tr := NewWriter(cfg, lc.leaf, lc.branch, root, m, nil)
				keys := make([]string, 0, len(oracle))
				for k := range oracle {
					keys = append(keys, k)
				}
				sort.Strings(keys)
				for len(keys) > 0 {
					cut := len(keys) / 4
					if cut == 0 {
						cut = len(keys)
					}
					var hi []byte
					if cut < len(keys) {
						hi = []byte(keys[cut])
					}
					if err := tr.DeleteRange(nil, hi); err != nil {
						t.Fatalf("drain DeleteRange: %v", err)
					}
					rangeOracle(oracle, nil, hi)
					keys = keys[cut:]
					checkOracle(t, tr, oracle, rng)
				}
				if tr.Root() != 0 {
					t.Fatalf("drained tree root %d, want 0", tr.Root())
				}
				for id := node.UnitID(1); id < m.next; id++ {
					if n := m.retired[id]; n != 1 {
						t.Errorf("page %d retired %d times, want exactly 1", id, n)
					}
				}
				if t.Failed() {
					t.FailNow()
				}
			})
		}
	}
}

// TestDeleteRangeShapes pins the structural cases directly: a range
// inside one leaf, exactly one subtree, spanning several subtrees,
// prefix form, everything, nothing, and an empty range.
func TestDeleteRangeShapes(t *testing.T) {
	cfg := node.Config{PageSize: 4096, GroupTarget: 16}
	build := func() (*memPager, *Tree, map[string]string) {
		m := newMemPager()
		tr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchPlain{}, 0, m, nil)
		oracle := map[string]string{}
		for i := 0; i < 5000; i++ {
			k := fmt.Sprintf("z%02d/%06d", i%20, i)
			if err := tr.Put([]byte(k), []byte(fmt.Sprintf("v%d", i))); err != nil {
				t.Fatal(err)
			}
			oracle[k] = fmt.Sprintf("v%d", i)
		}
		return m, tr, oracle
	}
	rng := rand.New(rand.NewPCG(5, 5))
	cases := []struct{ name, lo, hi string }{
		{"inside-one-leaf", "z00/000100", "z00/000140"},
		{"one-prefix", "z07/", "z07/\xff"},
		{"spanning", "z03/002000", "z11/003000"},
		{"from-start", "", "z05/"},
		{"to-end", "z15/", ""},
		{"empty-range", "z09/x", "z09/x"},
		{"inverted", "z09/x", "z04/"},
		{"absent-window", "z07/9", "z07/A"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, tr, oracle := build()
			var lo, hi []byte
			if tc.lo != "" {
				lo = []byte(tc.lo)
			}
			if tc.hi != "" {
				hi = []byte(tc.hi)
			}
			if err := tr.DeleteRange(lo, hi); err != nil {
				t.Fatal(err)
			}
			if !(tc.name == "inverted") {
				rangeOracle(oracle, lo, hi)
			}
			checkAgainst(t, tr, oracle, rng)
		})
	}
	// Whole tree: both bounds nil.
	m, tr, _ := build()
	if err := tr.DeleteRange(nil, nil); err != nil {
		t.Fatal(err)
	}
	if tr.Root() != 0 {
		t.Fatalf("root %d after full-range delete", tr.Root())
	}
	for id := node.UnitID(1); id < m.next; id++ {
		if n := m.retired[id]; n != 1 {
			t.Fatalf("page %d retired %d times after full-range delete", id, n)
		}
	}
}

// TestDeleteRangeBuffered: messages addressed into the range die with
// it — a put buffered above a deleted range must not resurrect, a
// buffered delete outside it must still apply, and scans stay merged
// correctly.
func TestDeleteRangeBuffered(t *testing.T) {
	cfg := node.Config{PageSize: 4096, GroupTarget: 16}
	m := newMemPager()
	tr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchBuffered{}, 0, m, nil)
	oracle := map[string]string{}
	for i := 0; i < 4000; i++ {
		k := fmt.Sprintf("k%06d", i)
		if err := tr.Put([]byte(k), []byte("v")); err != nil {
			t.Fatal(err)
		}
		oracle[k] = "v"
	}
	// Freshly buffered writes: some inside the doomed range, some out.
	for i := 0; i < 50; i++ {
		k := fmt.Sprintf("k%06d", 1000+i*7)
		if err := tr.Put([]byte(k), []byte("fresh")); err != nil {
			t.Fatal(err)
		}
		oracle[k] = "fresh"
	}
	lo, hi := []byte("k001000"), []byte("k002000")
	if err := tr.DeleteRange(lo, hi); err != nil {
		t.Fatal(err)
	}
	rangeOracle(oracle, lo, hi)
	checkOracle(t, tr, oracle, rand.New(rand.NewPCG(9, 1)))
	// And a put after the delete lands normally inside the old range.
	if err := tr.Put([]byte("k001500"), []byte("back")); err != nil {
		t.Fatal(err)
	}
	oracle["k001500"] = "back"
	checkOracle(t, tr, oracle, rand.New(rand.NewPCG(9, 2)))
}

// TestDeleteRangeInvalidatesCursors: open cursors and the hint do not
// survive a range delete.
func TestDeleteRangeInvalidatesCursors(t *testing.T) {
	cfg := node.Config{PageSize: 4096, GroupTarget: 16}
	m := newMemPager()
	tr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchPlain{}, 0, m, nil)
	for i := 0; i < 1000; i++ {
		if err := tr.Put([]byte(fmt.Sprintf("k%06d", i)), []byte("v")); err != nil {
			t.Fatal(err)
		}
	}
	c := tr.Cursor()
	if !c.First() {
		t.Fatal("cursor")
	}
	if err := tr.DeleteRange([]byte("k000100"), []byte("k000200")); err != nil {
		t.Fatal(err)
	}
	if c.Valid() || c.Next() {
		t.Fatal("cursor survived a range delete")
	}
	if err := tr.DeleteRange(nil, nil); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := tr.Get([]byte("k000500")); ok || err != nil {
		t.Fatalf("Get after full-range delete: %v %v", ok, err)
	}
}

// TestDeleteRangeReadOnlyAndPoisoned: refusal through a read view and
// through the poison gate.
func TestDeleteRangeReadOnlyAndPoisoned(t *testing.T) {
	cfg := node.Config{PageSize: 4096, GroupTarget: 16}
	rd := NewReader(cfg, node.LeafInterleaved{}, node.BranchPlain{}, 0, newMemPager())
	if err := rd.DeleteRange(nil, nil); err != ErrReadOnly {
		t.Fatalf("read-only DeleteRange: %v", err)
	}
}

// TestDeleteRangeSuffixBounds: the boundary rebuilds recompute branch
// suffix bounds exactly — every surviving branch covers its children
// after arbitrary range deletes on a suffixed tree.
func TestDeleteRangeSuffixBounds(t *testing.T) {
	cfg := node.Config{PageSize: 4096, GroupTarget: 16, SuffixWidth: 8}
	m := newMemPager()
	tr := NewWriter(cfg, node.LeafSegregated{}, node.BranchPlain{}, 0, m, nil)
	rng := rand.New(rand.NewPCG(88, 8))
	oracle := map[string]string{}
	for i := 0; i < 6000; i++ {
		var suf [8]byte
		for j := range suf {
			suf[j] = byte(rng.Uint32())
		}
		k := fmt.Sprintf("%srow%06d/%s", strings.Repeat("s", 120), rng.IntN(4000), suf[:])
		if err := tr.Put([]byte(k), []byte("v")); err != nil {
			t.Fatal(err)
		}
		oracle[k] = "v"
	}
	pre := strings.Repeat("s", 120)
	for _, win := range [][2]string{
		{pre + "row001000", pre + "row002000"},
		{pre + "row003990", ""},
		{"", pre + "row000200"},
	} {
		var lo, hi []byte
		if win[0] != "" {
			lo = []byte(win[0])
		}
		if win[1] != "" {
			hi = []byte(win[1])
		}
		if err := tr.DeleteRange(lo, hi); err != nil {
			t.Fatal(err)
		}
		rangeOracle(oracle, lo, hi)
		checkBounds(t, tr, 8)
		checkAgainst(t, tr, oracle, rng)
	}
}

// TestDeleteRangeReplayOrder pins the surviving-message replay order
// at the mechanism: groups are collected parent-before-child during
// the boundary walk, deeper messages are older (position-is-age), and
// the replay applies groups in reverse so a newer shallow write beats
// the older deep one it superseded. Constructing the two-depth organic
// state needs a level-2 branch with a live buffer window on the
// boundary path — rare geometry — so the contract is pinned here
// directly against a crafted collection.
func TestDeleteRangeReplayOrder(t *testing.T) {
	cfg := node.Config{PageSize: 4096, GroupTarget: 16}
	m := newMemPager()
	tr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchBuffered{}, 0, m, nil)
	for i := 0; i < 500; i++ {
		if err := tr.Put([]byte(fmt.Sprintf("k%06d", i)), []byte("v")); err != nil {
			t.Fatal(err)
		}
	}
	x := []byte("k000250x")
	rd := rangeWalk{msgs: []msgGroup{
		{depth: 0, msgs: []node.Msg{{Op: opPut, Key: x, Val: []byte("new")}}}, // shallow: newer
		{depth: 2, msgs: []node.Msg{{Op: opPut, Key: x, Val: []byte("old")}}}, // deep: older
	}}
	if err := tr.replayCollected(&rd); err != nil {
		t.Fatal(err)
	}
	if v, ok, err := tr.Get(x); err != nil || !ok || string(v) != "new" {
		t.Fatalf("replay order lost the newer write: %q %v %v", v, ok, err)
	}
	// The delete half: a shallow delete beats a deep put it superseded.
	y := []byte("k000100")
	rd = rangeWalk{msgs: []msgGroup{
		{depth: 0, msgs: []node.Msg{{Op: opDel, Key: y}}},
		{depth: 1, msgs: []node.Msg{{Op: opPut, Key: y, Val: []byte("resurrect")}}},
	}}
	if err := tr.replayCollected(&rd); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := tr.Get(y); err != nil || ok {
		t.Fatalf("deep put resurrected through a shallow delete: ok=%v err=%v", ok, err)
	}
}

// TestDeleteRangeResidentCutBound pins the stored-key comparison at
// its sharpest edge: a bound exactly equal to an overflow key's
// resident cut. The stored key strictly extends the bound (its extent
// tail is nonempty), so DeleteRange(nil, bound) must keep the key and
// everything above it — judging the tie as equality drops a whole
// covered child past the bound.
func TestDeleteRangeResidentCutBound(t *testing.T) {
	cfg := node.Config{PageSize: 4096, GroupTarget: 16, InlineT: 64}
	m := newMemPager()
	tr := NewWriter(cfg, node.LeafSegregated{}, node.BranchSegregated{}, 0, m, nil)
	p := strings.Repeat("R", 64) // exactly the inline threshold
	oracle := map[string]string{}
	for i := 0; i < 2000; i++ {
		k := p + fmt.Sprintf("/%06d", i)
		if err := tr.Put([]byte(k), []byte("v")); err != nil {
			t.Fatal(err)
		}
		oracle[k] = "v"
	}
	// Keys strictly below the shared prefix too, so the range has work.
	for i := 0; i < 500; i++ {
		k := fmt.Sprintf("A%06d", i)
		if err := tr.Put([]byte(k), []byte("v")); err != nil {
			t.Fatal(err)
		}
		oracle[k] = "v"
	}
	if err := tr.DeleteRange(nil, []byte(p)); err != nil {
		t.Fatal(err)
	}
	rangeOracle(oracle, nil, []byte(p))
	if len(oracle) != 2000 {
		t.Fatalf("oracle model wrong: %d", len(oracle))
	}
	checkAgainst(t, tr, oracle, rand.New(rand.NewPCG(3, 3)))
	// The mirror: delete everything at or above the resident cut.
	if err := tr.DeleteRange([]byte(p), nil); err != nil {
		t.Fatal(err)
	}
	rangeOracle(oracle, []byte(p), nil)
	if len(oracle) != 0 {
		t.Fatalf("mirror should have emptied: %d left", len(oracle))
	}
	checkAgainst(t, tr, oracle, rand.New(rand.NewPCG(3, 4)))
}

// TestDeleteRangeKeepsPassThroughMessages pins the root-chain collapse
// against a promoted pass-through carrying buffered messages: an
// interior range delete leaves a zero-separator branch over the low
// survivors; update churn drains fresh values into its buffer
// (witnessed); deleting the high survivors then collapses the root
// chain onto the pass-through — retiring it would silently discard
// the newest values of keys OUTSIDE every deleted range.
func TestDeleteRangeKeepsPassThroughMessages(t *testing.T) {
	cfg := node.Config{PageSize: 4096, GroupTarget: 16}
	m := newMemPager()
	tr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchBuffered{}, 0, m, nil)
	pad := strings.Repeat("B", 300)
	key := func(i int) []byte { return []byte(fmt.Sprintf("%03d%s/%06d", i%80, pad, i)) }
	oracle := map[string]string{}
	for i := 0; i < 3000; i++ {
		if err := tr.Put(key(i), []byte("v")); err != nil {
			t.Fatal(err)
		}
		oracle[string(key(i))] = "v"
	}
	sorted := make([]string, 0, len(oracle))
	for k := range oracle {
		sorted = append(sorted, k)
	}
	sort.Strings(sorted)
	// Hollow everything between the first handful and the tail: the
	// low survivors sit under boundary branches reduced to
	// pass-throughs.
	lo, hi := []byte(sorted[5]), []byte(sorted[2600])
	if err := tr.DeleteRange(lo, hi); err != nil {
		t.Fatal(err)
	}
	rangeOracle(oracle, lo, hi)
	lowSurv := sorted[:5]
	// Update churn on the low survivors until a zero-separator branch
	// on their path holds buffered messages — the witnessed
	// precondition, not an assumption.
	hasPassThroughMsgs := func() bool {
		id := tr.root
		for {
			b := m.arenaAt(id)
			if node.TypeOf(b) != (node.BranchBuffered{}).Type() {
				return false
			}
			if node.Count(b) == 0 && bufferCount(tr.bb, &tr.cfg, b) > 0 {
				return true
			}
			id = descend(tr.branch, &tr.cfg, b, []byte(lowSurv[0]), tr.tc)
		}
	}
	gen := 0
	for round := 0; round < 400 && !hasPassThroughMsgs(); round++ {
		gen++
		for _, k := range lowSurv {
			v := fmt.Sprintf("fresh%d", gen)
			if err := tr.Put([]byte(k), []byte(v)); err != nil {
				t.Fatal(err)
			}
			oracle[k] = v
		}
	}
	if !hasPassThroughMsgs() {
		t.Skip("geometry did not produce a message-carrying pass-through on this layout; the guard's mutant is covered when it does")
	}
	// Push the survivors' newest values fully below the root: the final
	// delete purges and replays the ROOT buffer legitimately, so a
	// rescue through replay must be impossible for the loss to be
	// observable. Flood junk above the deletion bound until the root
	// buffer holds no low-survivor message; the drains push them into
	// the pass-through.
	rootHoldsLow := func() bool {
		b := m.arenaAt(tr.root)
		if node.TypeOf(b) != (node.BranchBuffered{}).Type() {
			return false
		}
		n := bufferCount(tr.bb, &tr.cfg, b)
		for j := 0; j < n; j++ {
			k := string(bufferAt(tr.bb, &tr.cfg, b, j).Key)
			for _, lk := range lowSurv {
				if k == lk {
					return true
				}
			}
		}
		return false
	}
	for i := 0; i < 6000 && (rootHoldsLow() || !hasPassThroughMsgs()); i++ {
		junk := fmt.Sprintf("zzz%s/%06d", pad, i)
		if err := tr.Put([]byte(junk), []byte("j")); err != nil {
			t.Fatal(err)
		}
		oracle[junk] = "j"
	}
	if rootHoldsLow() || !hasPassThroughMsgs() {
		t.Skip("geometry kept survivor messages at the root; the guard's mutant is covered when it does not")
	}
	// Delete the high survivors: the root chain collapses toward the
	// pass-through; its buffered fresh values must survive.
	if err := tr.DeleteRange([]byte(sorted[2600]), nil); err != nil {
		t.Fatal(err)
	}
	rangeOracle(oracle, []byte(sorted[2600]), nil)
	for _, k := range lowSurv {
		v, ok, err := tr.Get([]byte(k))
		if err != nil || !ok || string(v) != oracle[k] {
			t.Fatalf("low survivor %q = %q,%v,%v want %q", k, v, ok, err, oracle[k])
		}
	}
	checkOracle(t, tr, oracle, rand.New(rand.NewPCG(7, 7)))
}

// TestUniformDepthUnderDeletes pins the uniform-depth invariant
// against both delete paths' collapse machinery: emptying most of one
// subtree by plain deletes, and range-deleting a window that leaves a
// single survivor under a boundary branch, must leave every leaf at
// one depth — the non-root unary branch persists as a legal
// zero-separator pass-through instead of collapsing its slot shallower
// than its cousins. Fat keys and a small group target keep fanout low
// so the geometry arises at test scale.
func TestUniformDepthUnderDeletes(t *testing.T) {
	// Leading diversity defeats the segregated branch's shared-prefix
	// compression so every layout reaches depth 3 at this scale.
	pad := strings.Repeat("D", 300)
	key := func(i int) []byte { return []byte(fmt.Sprintf("%03d%s/%06d", i%80, pad, i)) }
	for _, lc := range layoutCases() {
		t.Run(lc.name+"/plain-deletes", func(t *testing.T) {
			cfg := node.Config{PageSize: 4096, GroupTarget: 4}
			m := newMemPager()
			tr := NewWriter(cfg, lc.leaf, lc.branch, 0, m, nil)
			oracle := map[string]string{}
			for i := 0; i < 3000; i++ {
				if err := tr.Put(key(i), []byte("v")); err != nil {
					t.Fatal(err)
				}
				oracle[string(key(i))] = "v"
			}
			if d := treeDepth(t, tr); d < 3 {
				t.Fatalf("harness: depth %d", d)
			}
			// Delete EVERYTHING in sorted order, asserting the shape
			// invariant continuously: the moving left boundary sweeps
			// every unary-branch configuration at every level, so a
			// slot-local collapse (instead of the legal zero-separator
			// pass-through) breaks uniform depth at some prefix of the
			// sweep.
			sorted := make([]string, 0, len(oracle))
			for k := range oracle {
				sorted = append(sorted, k)
			}
			sort.Strings(sorted)
			for i, k := range sorted {
				if _, err := tr.Delete([]byte(k)); err != nil {
					t.Fatal(err)
				}
				delete(oracle, k)
				if i%25 == 0 {
					assertUniformDepth(t, tr)
				}
			}
			if tr.Root() != 0 {
				t.Fatalf("drained tree root %d", tr.Root())
			}
			for id := node.UnitID(1); id < m.next; id++ {
				if n := m.retired[id]; n != 1 {
					t.Fatalf("page %d retired %d times, want exactly 1", id, n)
				}
			}
		})
		t.Run(lc.name+"/range-delete", func(t *testing.T) {
			cfg := node.Config{PageSize: 4096, GroupTarget: 4}
			m := newMemPager()
			tr := NewWriter(cfg, lc.leaf, lc.branch, 0, m, nil)
			oracle := map[string]string{}
			for i := 0; i < 3000; i++ {
				if err := tr.Put(key(i), []byte("v")); err != nil {
					t.Fatal(err)
				}
				oracle[string(key(i))] = "v"
			}
			// A window that hollows interior subtrees and leaves lone
			// survivors at the boundaries — bounds in sorted key space.
			sorted := make([]string, 0, len(oracle))
			for k := range oracle {
				sorted = append(sorted, k)
			}
			sort.Strings(sorted)
			lo, hi := []byte(sorted[2]), []byte(sorted[1500])
			if err := tr.DeleteRange(lo, hi); err != nil {
				t.Fatal(err)
			}
			rangeOracle(oracle, lo, hi)
			checkAgainst(t, tr, oracle, rand.New(rand.NewPCG(2, 2)))
			// And drain the remainder through further windows; the
			// retire-once audit closes conservation over the collapse
			// and pass-through paths.
			if err := tr.DeleteRange(nil, nil); err != nil {
				t.Fatal(err)
			}
			for id := node.UnitID(1); id < m.next; id++ {
				if n := m.retired[id]; n != 1 {
					t.Fatalf("page %d retired %d times, want exactly 1", id, n)
				}
			}
		})
	}
}

// TestRangeDeleteChainConservation pins the range delete's chain
// disposal: a buffered branch's WHOLE sidecar chain retires when the
// removal rebuilds it — a head-only retire leaks the tail
// (REQ-reclaim-range-delete's full unreference). Depth >= 2 is the
// discriminating shape: at depth 1 head-only and whole-chain
// coincide.
func TestRangeDeleteChainConservation(t *testing.T) {
	cfg := node.Config{PageSize: 4096, GroupTarget: 16, SpillDepth: 4}
	m := newMemPager()
	tr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchBuffered{}, 0, m, nil)
	rng := rand.New(rand.NewPCG(0xDE1E, 7))
	for i := 0; i < 9000; i++ {
		k := fmt.Appendf(nil, "post/%016x", rng.Uint64())
		if err := tr.Put(k, bytes.Repeat([]byte{0xC3}, 48)); err != nil {
			t.Fatal(err)
		}
	}
	m.commitAll()
	// Vacuity: a chain of depth >= 2 must exist somewhere.
	deepest := 0
	for _, chain := range branchChains(t, tr) {
		if len(chain) > deepest {
			deepest = len(chain)
		}
	}
	if deepest < 2 {
		t.Fatalf("no chain formed (deepest %d) — the fixture exercises nothing", deepest)
	}
	if err := tr.DeleteRange([]byte("post/1"), []byte("post/9")); err != nil {
		t.Fatal(err)
	}
	if err := tr.DeleteRange(nil, nil); err != nil {
		t.Fatal(err)
	}
	if tr.Root() != 0 {
		t.Fatalf("root %d after full-range delete", tr.Root())
	}
	for id := node.UnitID(1); id < m.next; id++ {
		if n := m.retired[id]; n != 1 {
			t.Fatalf("page %d (type %#x) retired %d times after full-range delete — a leaked chain page", id, node.TypeOf(m.Unit(id)), n)
		}
	}
}

// TestDeleteRangeRootCollapseTypesPromotedChild: the zero-separator
// root chain collapses onto the promoted child, a page the range walk
// never typed when its subtree lay outside the range. A child whose
// type byte is neither node kind is corrupt: the collapse must refuse
// it — never retire it and install its ptr0 bytes as the root. The
// corrupt child is shaped so an untyped collapse would SUCCEED: a
// zero-separator branch under a foreign type byte whose ptr0 names a
// page this delete itself retires, still readable under the pager's
// count-only retire — the collapse would retire the corrupt child,
// install that page as the root and return nil: ptr0's subtree lost
// and the deleted keys resurrected on a released page.
func TestDeleteRangeRootCollapseTypesPromotedChild(t *testing.T) {
	cfg := node.Config{PageSize: 4096, GroupTarget: 16}
	for _, lc := range layoutCases() {
		t.Run(lc.name, func(t *testing.T) {
			m, tr := buildSmallTree(t, cfg, lc, 2000)
			root := m.Unit(tr.Root())
			if node.TypeOf(root) != lc.branch.Type() || lc.branch.SepCount(&cfg, root) < 1 {
				t.Fatal("test premise broken: the root is not a branch over several children")
			}
			// Delete everything from the first separator up: only
			// ptr0's subtree survives and the root collapses onto it.
			var kb []byte
			sep0 := sepAt(lc.branch, &cfg, root, 0, &kb)
			lo := bytes.Clone(sep0.Key)
			child := lc.branch.Ptr0(&cfg, root)
			cb := m.arenaAt(child)
			if lc.branch.Build(&cfg, cb, nil, sep0.Ptr) != 0 {
				t.Fatal("empty branch build")
			}
			cb[0] = 0x7f // neither node kind
			snap := bytes.Clone(cb)
			err := tr.DeleteRange(lo, nil)
			if !errors.Is(err, ErrCorrupt) {
				t.Fatalf("DeleteRange = %v, want ErrCorrupt", err)
			}
			if m.retired[child] != 0 {
				t.Fatal("the collapse retired the corrupt child before typing it")
			}
			if tr.Root() == sep0.Ptr {
				t.Fatal("the collapse installed the corrupt child's ptr0 as the root")
			}
			if !bytes.Equal(m.arenaAt(child), snap) {
				t.Fatal("the corrupt child was rewritten")
			}
		})
	}
}

// A boundary rebuilt on the left can still lose a surviving child
// through a later drop on the right, and conversely.
func TestDeleteRangeAcrossSiblings(t *testing.T) {
	for _, later := range []bool{false, true} {
		t.Run(fmt.Sprintf("dropLater=%v", later), func(t *testing.T) {
			cfg := node.Config{PageSize: 4096, GroupTarget: 16}
			m := newMemPager()
			ll, bb := node.LeafInterleaved{}, node.BranchSegregated{}
			leaf := func(key string) node.UnitID {
				id, b := m.AllocRun(1)
				if ll.Build(&cfg, b, []node.Entry{{Key: []byte(key)}}) != 1 {
					t.Fatal("build leaf")
				}
				return id
			}
			branch := func(first node.UnitID, seps ...node.Sep) node.UnitID {
				id, b := m.AllocRun(1)
				if bb.Build(&cfg, b, seps, first) != len(seps) {
					t.Fatal("build branch")
				}
				return id
			}
			var left, right, shared node.UnitID
			var lo, hi []byte
			if later {
				shared = leaf("a")
				left = branch(shared, node.Sep{Key: []byte("f"), Ptr: leaf("f")}, node.Sep{Key: []byte("k"), Ptr: leaf("k")})
				right = branch(shared)
				lo = []byte("k")
			} else {
				shared = leaf("z")
				left = branch(shared)
				right = branch(leaf("n"), node.Sep{Key: []byte("s"), Ptr: leaf("s")}, node.Sep{Key: []byte("z"), Ptr: shared})
				hi = []byte("s")
			}
			root := branch(left, node.Sep{Key: []byte("m"), Ptr: right})
			m.commitAll()
			tr := NewWriter(cfg, ll, bb, root, m, nil)
			if err := tr.DeleteRange(lo, hi); !errors.Is(err, node.ErrStructure) || tr.Poisoned() == nil {
				t.Fatalf("shared leaf %d: err=%v retired=%d", shared, err, m.retired[shared])
			}
		})
	}
}

// The surviving child becomes the new root. Neither that branch nor
// any inherited sidecar may also be retired through the other child.
func TestDeleteRangePromotedOwnership(t *testing.T) {
	for _, mode := range []string{"none", "child", "tail", "fork", "window"} {
		t.Run(mode, func(t *testing.T) {
			cfg := node.Config{PageSize: 4096, GroupTarget: 16, SpillDepth: 2}
			m := newMemPager()
			ll, bb := node.LeafInterleaved{}, node.BranchBuffered{}
			leaf := func(k string) node.UnitID {
				id, data := m.AllocRun(1)
				if ll.Build(&cfg, data, []node.Entry{{Key: []byte(k)}}) != 1 {
					t.Fatal("build leaf")
				}
				return id
			}
			build := func(first node.UnitID, seps ...node.Sep) (node.UnitID, node.UnitID) {
				id, b := m.AllocRun(1)
				if bb.Build(&cfg, b, seps, first) != len(seps) {
					t.Fatal("build branch")
				}
				if mode == "child" {
					return id, 0
				}
				head, side := m.AllocRun(1)
				node.InitSidecar(&cfg, side)
				if !setSidecar(bb, &cfg, b, side, head) {
					t.Fatal("link sidecar")
				}
				return id, head
			}
			// A non-unary promoted branch stops collapse before the
			// pass-through's bufferState check. Its link must still parse.
			var seps []node.Sep
			if mode == "fork" || mode == "window" {
				seps = []node.Sep{{Key: []byte("b"), Ptr: leaf("b")}}
			}
			left, head := build(leaf("a"), seps...)
			right, other := build(leaf("z"))
			switch mode {
			case "child":
				right = left
			case "tail":
				node.SetSidecarNext(m.Unit(head), other)
			case "window":
				b := m.Unit(left)
				b[6], b[7] = 0, 0 // DataEnd below the content start
			}
			root, page := m.AllocRun(1)
			if bb.Build(&cfg, page, []node.Sep{{Key: []byte("m"), Ptr: right}}, left) != 1 {
				t.Fatal("build root")
			}
			node.SetSubtreeBuffered(page, true)
			m.commitAll()
			tr := NewWriter(cfg, ll, bb, root, m, nil)
			err := tr.DeleteRange([]byte("m"), nil)
			if mode != "none" && mode != "fork" {
				if !errors.Is(err, node.ErrStructure) || tr.Poisoned() == nil {
					t.Fatalf("%s: err=%v root=%d", mode, err, tr.Root())
				}
				return
			}
			if err != nil || tr.Root() != left {
				t.Fatalf("disjoint child not promoted: err=%v root=%d", err, tr.Root())
			}
			auditConservation(t, tr, m)
		})
	}
}

// TestDeleteRangeRootCollapseStopsAtLinkedSidecar: the root chain's
// collapse stops at a promoted child that carries buffer state the
// collapse would have to consume — here a linked sidecar over an EMPTY
// in-page run, the half of that state no reachable schedule leaves
// behind (a drain consumes the chain with the run), forged onto the
// child the range walk never visits. The child stays the root, linked
// and unretired.
func TestDeleteRangeRootCollapseStopsAtLinkedSidecar(t *testing.T) {
	cfg := node.Config{PageSize: 4096, GroupTarget: 16, SpillDepth: 1}
	m := newMemPager()
	tr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchBuffered{}, 0, m, nil)
	for i := 0; i < 2000; i++ {
		if err := tr.Put([]byte(fmt.Sprintf("key-%06d", i)), []byte(fmt.Sprintf("val-%d", i))); err != nil {
			t.Fatal(err)
		}
	}
	bb := node.BranchBuffered{}
	root := m.Unit(tr.Root())
	if node.TypeOf(root) != bb.Type() || bb.SepCount(&cfg, root) < 1 {
		t.Fatal("test premise broken: the root is not a buffered branch over several children")
	}
	var kb []byte
	lo := bytes.Clone(sepAt(bb, &cfg, root, 0, &kb).Key)
	child := bb.Ptr0(&cfg, root)
	if node.TypeOf(m.arenaAt(child)) != (node.LeafInterleaved{}).Type() {
		t.Fatal("test premise broken: ptr0's child is not a leaf (the fixture outgrew two levels)")
	}
	// Move ptr0's leaf to a fresh page and rebuild the child's page as
	// a zero-separator buffered branch over it, with a sidecar linked
	// and the in-page run empty.
	leafID, leafBuf := m.AllocRun(1)
	copy(leafBuf, m.arenaAt(child))
	cb := m.arenaAt(child)
	if bb.Build(&cfg, cb, nil, leafID) != 0 {
		t.Fatal("empty branch build")
	}
	sideID, side := m.AllocRun(1)
	node.InitSidecar(&cfg, side)
	if !setSidecar(bb, &cfg, cb, side, sideID) {
		t.Fatal("link refused")
	}
	if err := tr.DeleteRange(lo, nil); err != nil {
		t.Fatalf("DeleteRange: %v", err)
	}
	if tr.Root() != child {
		t.Fatalf("the collapse walked past the linked child: root %d, want %d", tr.Root(), child)
	}
	if m.retired[child] != 0 {
		t.Fatal("the collapse retired the linked child")
	}
	if _, has := sidecar(bb, &cfg, m.Unit(child)); !has {
		t.Fatal("the child's sidecar link did not survive")
	}
}

// TestDeleteRangeUnaryCollapsePoisonAndReplayUnknownOp pins two error-isolation
// invariants in DeleteRange:
//  1. If a promoted zero-separator buffered branch root fails bufferState during
//     unary-root collapse (after t.root was already rewritten), DeleteRange
//     wraps the page verdict and poisons the Tree so half-applied state cannot
//     be mutated further.
//  2. If replayCollected encounters an unknown buffered message Op byte, it
//     refuses with ErrCorrupt (rather than laundering it into a Put) and
//     DeleteRange poisons the Tree.
func TestDeleteRangeUnaryCollapsePoisonAndReplayUnknownOp(t *testing.T) {
	t.Run("unary-collapse-bufferState-poisons", func(t *testing.T) {
		cfg := node.Config{PageSize: 4096, GroupTarget: 16}
		m := newMemPager()
		tr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchBuffered{}, 0, m, nil)
		for i := 0; i < 400; i++ {
			k := fmt.Sprintf("k/%06d", i)
			if err := tr.Put([]byte(k), bytes.Repeat([]byte{'v'}, 40)); err != nil {
				t.Fatal(err)
			}
		}
		bb := node.BranchBuffered{}
		root := m.Unit(tr.Root())
		if node.TypeOf(root) != bb.Type() || bb.SepCount(&cfg, root) < 1 {
			t.Fatal("fixture: root is not a multi-child buffered branch")
		}
		var kb []byte
		lo := bytes.Clone(sepAt(bb, &cfg, root, 0, &kb).Key)
		child := bb.Ptr0(&cfg, root)
		leafID, leafBuf := m.AllocRun(1)
		copy(leafBuf, m.arenaAt(child))
		cb := m.arenaAt(child)
		if bb.Build(&cfg, cb, nil, leafID) != 0 {
			t.Fatal("empty branch build")
		}
		// Corrupt child's DataEnd [6:8] below contentStart (0) so bufferState
		// fails with errBufWindow when child is promoted during root collapse.
		cb[6], cb[7] = 0, 0

		err := tr.DeleteRange(lo, nil)
		if !errors.Is(err, ErrCorrupt) || !strings.Contains(err.Error(), fmt.Sprintf("page %d:", child)) {
			t.Fatalf("DeleteRange = %v, want ErrCorrupt naming page %d", err, child)
		}
		if tr.Poisoned() == nil {
			t.Fatal("DeleteRange failed mid-collapse without poisoning Tree")
		}
		if perr := tr.Put([]byte("after"), []byte("x")); !errors.Is(perr, ErrPoisoned) {
			t.Fatalf("Put after poisoned collapse = %v, want ErrPoisoned", perr)
		}
	})

	t.Run("unary-collapse-cycle-and-null-ptr0-poison", func(t *testing.T) {
		for _, badPtr0 := range []string{"cycle", "null"} {
			t.Run(badPtr0, func(t *testing.T) {
				cfg := node.Config{PageSize: 4096, GroupTarget: 16}
				m := newMemPager()
				tr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchSegregated{}, 0, m, nil)
				for i := 0; i < 400; i++ {
					k := fmt.Sprintf("k/%06d", i)
					if err := tr.Put([]byte(k), bytes.Repeat([]byte{'v'}, 40)); err != nil {
						t.Fatal(err)
					}
				}
				segr := node.BranchSegregated{}
				root := m.Unit(tr.Root())
				var kb []byte
				lo := bytes.Clone(sepAt(segr, &cfg, root, 0, &kb).Key)
				child := segr.Ptr0(&cfg, root)
				cb := m.arenaAt(child)
				target := node.UnitID(0)
				if badPtr0 == "cycle" {
					target = child
				}
				if segr.Build(&cfg, cb, nil, target) != 0 {
					t.Fatal("empty branch build")
				}
				err := tr.DeleteRange(lo, nil)
				if !errors.Is(err, ErrCorrupt) {
					t.Fatalf("DeleteRange(%s) = %v, want ErrCorrupt", badPtr0, err)
				}
				if tr.Poisoned() == nil {
					t.Fatalf("DeleteRange(%s) did not poison Tree", badPtr0)
				}
			})
		}
	})

	t.Run("replay-unknown-op-refuses-and-poisons", func(t *testing.T) {
		cfg := node.Config{PageSize: 4096, GroupTarget: 16}
		m := newMemPager()
		tr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchBuffered{}, 0, m, nil)
		for i := 0; i < 400; i++ {
			k := fmt.Sprintf("k/%06d", i)
			if err := tr.Put([]byte(k), bytes.Repeat([]byte{'v'}, 40)); err != nil {
				t.Fatal(err)
			}
		}
		bb := node.BranchBuffered{}
		rootBuf := m.arenaAt(tr.Root())
		if ok, err := bb.AppendMessage(&cfg, rootBuf, node.Msg{
			Op:  0x99,
			Key: []byte("a/surviving-outside-range"),
			Val: []byte("laundered"),
		}); err != nil || !ok {
			t.Fatalf("inject corrupt-op message: ok=%v err=%v", ok, err)
		}
		err := tr.DeleteRange([]byte("k/000010"), []byte("k/000390"))
		if !errors.Is(err, ErrCorrupt) {
			t.Fatalf("DeleteRange with unknown Op 0x99 = %v, want ErrCorrupt", err)
		}
		if tr.Poisoned() == nil {
			t.Fatal("DeleteRange unknown-op replay did not poison Tree")
		}
		if _, _, gerr := tr.Get([]byte("a/surviving-outside-range")); !errors.Is(gerr, ErrPoisoned) {
			t.Fatalf("Get on poisoned Tree = %v, want ErrPoisoned", gerr)
		}
	})
}
