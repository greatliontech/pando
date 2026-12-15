package tree

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"sort"
	"testing"

	"github.com/greatliontech/pando/internal/node"
)

// sortedOracle renders the oracle map as sorted key/value pairs.
func sortedOracle(oracle map[string]string) (keys []string) {
	for k := range oracle {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// cursorCheck runs the full cursor-vs-oracle equivalence: forward scan,
// backward scan, random seeks with local walks, and direction changes.
func cursorCheck(t testing.TB, tr *Tree, oracle map[string]string, rng *rand.Rand) {
	t.Helper()
	keys := sortedOracle(oracle)
	cur := tr.Cursor()

	// Forward: First/Next surfaces exactly the sorted contents.
	i := 0
	for ok := cur.First(); ok; ok = cur.Next() {
		if i >= len(keys) {
			t.Fatalf("forward scan overran at %q", cur.Key())
		}
		if string(cur.Key()) != keys[i] {
			t.Fatalf("forward scan at %d: %q, want %q", i, cur.Key(), keys[i])
		}
		v, err := cur.Value()
		if err != nil {
			t.Fatalf("Value(%q): %v", cur.Key(), err)
		}
		if string(v) != oracle[keys[i]] {
			t.Fatalf("value at %q: %d bytes, want %d", cur.Key(), len(v), len(oracle[keys[i]]))
		}
		i++
	}
	if err := cur.Err(); err != nil {
		t.Fatalf("forward scan failed: %v", err)
	}
	if i != len(keys) {
		t.Fatalf("forward scan surfaced %d of %d", i, len(keys))
	}

	// Backward.
	i = len(keys) - 1
	for ok := cur.Last(); ok; ok = cur.Prev() {
		if i < 0 {
			t.Fatalf("backward scan overran at %q", cur.Key())
		}
		if string(cur.Key()) != keys[i] {
			t.Fatalf("backward scan at %d: %q, want %q", i, cur.Key(), keys[i])
		}
		i--
	}
	if err := cur.Err(); err != nil {
		t.Fatalf("backward scan failed: %v", err)
	}
	if i != -1 {
		t.Fatalf("backward scan stopped at %d", i)
	}

	// Random seeks: exact keys, mutated probes, out-of-range probes.
	probes := make([]string, 0, 64)
	for j := 0; j < 48 && len(keys) > 0; j++ {
		k := keys[rng.IntN(len(keys))]
		switch j % 3 {
		case 0:
			probes = append(probes, k)
		case 1:
			probes = append(probes, k+"\x00")
		case 2:
			if len(k) > 1 {
				probes = append(probes, k[:len(k)-1])
			}
		}
	}
	probes = append(probes, "", "\xff\xff\xff\xff")
	for _, p := range probes {
		// Oracle lower bound.
		lb := sort.SearchStrings(keys, p)
		got := cur.SeekGE([]byte(p))
		if lb == len(keys) {
			if got {
				t.Fatalf("SeekGE(%q): positioned at %q, want exhausted", p, cur.Key())
			}
			if err := cur.Err(); err != nil {
				t.Fatalf("SeekGE(%q): %v", p, err)
			}
		} else {
			if !got || string(cur.Key()) != keys[lb] {
				t.Fatalf("SeekGE(%q): %q/%v, want %q", p, cur.Key(), got, keys[lb])
			}
			// A short walk both ways lands back where the oracle says.
			if lb+1 < len(keys) {
				if !cur.Next() || string(cur.Key()) != keys[lb+1] {
					t.Fatalf("SeekGE(%q)+Next: %q, want %q", p, cur.Key(), keys[lb+1])
				}
				if !cur.Prev() || string(cur.Key()) != keys[lb] {
					t.Fatalf("SeekGE(%q)+Next+Prev: %q, want %q", p, cur.Key(), keys[lb])
				}
			}
		}
		// Strict predecessor.
		got = cur.SeekLT([]byte(p))
		if lb == 0 {
			if got {
				t.Fatalf("SeekLT(%q): positioned at %q, want exhausted", p, cur.Key())
			}
			if err := cur.Err(); err != nil {
				t.Fatalf("SeekLT(%q): %v", p, err)
			}
		} else if !got || string(cur.Key()) != keys[lb-1] {
			t.Fatalf("SeekLT(%q): %q/%v, want %q", p, cur.Key(), got, keys[lb-1])
		}
	}
}

// TestCursorOracle runs the cursor equivalence over the same layout and
// workload matrix as the tree oracle, at a commit boundary and against
// batch-local state.
func TestCursorOracle(t *testing.T) {
	for _, lc := range layoutCases() {
		for _, sh := range shapes() {
			t.Run(lc.name+"/"+sh.name, func(t *testing.T) {
				rng := rand.New(rand.NewPCG(0xC0C0, uint64(len(lc.name)*7+len(sh.name))))
				cfg := sh.cfg()
				m := newMemPager()
				oracle := map[string]string{}
				tr := NewWriter(cfg, lc.leaf, lc.branch, 0, m, nil)
				for i := 0; i < 1200; i++ {
					k, v := sh.key(rng, i), sh.val(rng, i)
					if err := tr.Put(k, v); err != nil {
						t.Fatal(err)
					}
					oracle[string(k)] = string(v)
					if i%5 == 0 && len(oracle) > 3 {
						for dk := range oracle {
							if _, err := tr.Delete([]byte(dk)); err != nil {
								t.Fatal(err)
							}
							delete(oracle, dk)
							break
						}
					}
				}
				// Batch-local state first, then committed.
				cursorCheck(t, tr, oracle, rng)
				m.commitAll()
				rd := NewReader(cfg, lc.leaf, lc.branch, tr.Root(), m)
				cursorCheck(t, rd, oracle, rng)
			})
		}
	}
}

// TestCursorEmptyTree: every operation on an empty tree is exhausted,
// never an error.
func TestCursorEmptyTree(t *testing.T) {
	lc := layoutCases()[0]
	cfg := node.Config{PageSize: 4096, GroupTarget: 16}
	m := newMemPager()
	rd := NewReader(cfg, lc.leaf, lc.branch, 0, m)
	cur := rd.Cursor()
	if cur.First() || cur.Last() || cur.SeekGE([]byte("x")) || cur.SeekLT([]byte("x")) || cur.Next() || cur.Prev() {
		t.Fatal("operation on empty tree reported a position")
	}
	if cur.Err() != nil {
		t.Fatalf("empty tree is not an error: %v", cur.Err())
	}
	if cur.Key() != nil {
		t.Fatal("Key on unpositioned cursor")
	}
}

// TestCursorInvalidation: a mutation kills outstanding cursors with a
// distinguishable error; a fresh cursor works.
func TestCursorInvalidation(t *testing.T) {
	lc := layoutCases()[0]
	cfg := node.Config{PageSize: 4096, GroupTarget: 16}
	m, tr := buildSmallTree(t, cfg, lc, 500)
	_ = m
	cur := tr.Cursor()
	if !cur.First() {
		t.Fatal("First on populated tree")
	}
	if err := tr.Put([]byte("zzz"), []byte("v")); err != nil {
		t.Fatal(err)
	}
	if cur.Next() {
		t.Fatal("cursor survived a mutation")
	}
	if !errors.Is(cur.Err(), ErrCursorInvalidated) {
		t.Fatalf("got %v, want ErrCursorInvalidated", cur.Err())
	}
	cur2 := tr.Cursor()
	if !cur2.First() {
		t.Fatalf("fresh cursor after mutation: %v", cur2.Err())
	}
}

// TestCursorMaterializationChokePoint: a corrupt key extent must
// invalidate the cursor at positioning — never present a partial or
// phantom entry as valid.
func TestCursorMaterializationChokePoint(t *testing.T) {
	lc := layoutCases()[0]
	cfg := node.Config{PageSize: 4096, GroupTarget: 16, InlineT: 64, Checksums: true}
	m := newMemPager()
	tr := NewWriter(cfg, lc.leaf, lc.branch, 0, m, nil)
	bigKey := append(bytes.Repeat([]byte{'K'}, 200), []byte("-tail")...)
	if err := tr.Put(bigKey, []byte("v")); err != nil {
		t.Fatal(err)
	}
	if err := tr.Put([]byte("aaa"), []byte("v")); err != nil {
		t.Fatal(err)
	}
	var keyHead node.UnitID
	var kb []byte
	decodeAll(tr.leaf, &cfg, m.Unit(tr.Root()), &kb, func(k, v []byte, ke *node.KeyExtentRef, ve *node.ExtentRef) {
		if ke != nil {
			keyHead = ke.Page
		}
	})
	m.commitAll()
	m.arenaAt(keyHead)[0] = 0x7f
	rd := NewReader(cfg, lc.leaf, lc.branch, tr.Root(), m)
	cur := rd.Cursor()
	if cur.First() {
		// Positioning decodes the whole leaf; the corrupt extent must
		// have poisoned it.
		t.Fatalf("cursor positioned on a leaf with an unmaterializable key: %q", cur.Key())
	}
	if !errors.Is(cur.Err(), ErrCorrupt) {
		t.Fatalf("got %v, want ErrCorrupt", cur.Err())
	}
	if cur.Key() != nil {
		t.Fatal("failed cursor presents a key")
	}
}

// TestNextLogical is the version-collapse property test: over generated
// version runs interleaved with prefix-colliding neighbors, NextLogical
// from First yields exactly the distinct logical keys' first (smallest
// suffix = newest under inversion) entries. The length-equality half of
// the same-logical test is load-bearing: a longer key sharing a
// shorter's whole logical prefix must not be skipped as its version.
func TestNextLogical(t *testing.T) {
	const w = 12
	for _, lc := range layoutCases()[:2] {
		t.Run(lc.name, func(t *testing.T) {
			rng := rand.New(rand.NewPCG(0xF00D, 0xBEEF))
			// InlineT small enough that the overflow logical keys below
			// really overflow: their version runs exercise the header
			// walk's conservative restart landing (an overflow restart is
			// never trusted as a version; the decoded re-check decides).
			cfg := node.Config{PageSize: 4096, GroupTarget: 16, SuffixWidth: w, InlineT: 64}
			m := newMemPager()
			tr := NewWriter(cfg, lc.leaf, lc.branch, 0, m, nil)
			var all []string
			suffix := func(v uint64) []byte {
				s := make([]byte, w)
				for i := 0; i < 8; i++ {
					s[i] = byte(v >> (56 - 8*i))
				}
				return s
			}
			for i := 0; i < 120; i++ {
				logical := fmt.Sprintf("row/%05d", rng.IntN(400))
				versions := 1 + rng.IntN(6)
				for j := 0; j < versions; j++ {
					k := append([]byte(logical), suffix(rng.Uint64())...)
					if err := tr.Put(k, []byte("v")); err != nil {
						t.Fatal(err)
					}
					all = append(all, string(k))
				}
				if i%4 == 0 {
					// The trap: a longer logical key whose bytes extend the
					// shorter's logical prefix.
					k := append([]byte(logical+"X"), suffix(rng.Uint64())...)
					if err := tr.Put(k, []byte("v")); err != nil {
						t.Fatal(err)
					}
					all = append(all, string(k))
				}
				if i%7 == 0 {
					// Overflow logical keys: versions of a key past the
					// inline threshold — every version is an overflow
					// singleton restart.
					long := fmt.Sprintf("overflow/%03d/%s", rng.IntN(40), string(bytes.Repeat([]byte{'L'}, 80)))
					for j := 0; j < 1+rng.IntN(3); j++ {
						k := append([]byte(long), suffix(rng.Uint64())...)
						if err := tr.Put(k, []byte("v")); err != nil {
							t.Fatal(err)
						}
						all = append(all, string(k))
					}
				}
			}
			sort.Strings(all)
			all = dedup(all)
			// Oracle collapse: first entry of every logical group.
			var want []string
			for i, k := range all {
				if i == 0 || !node.SameLogicalKey([]byte(all[i-1]), []byte(k), w) {
					want = append(want, k)
				}
			}
			cur := tr.Cursor()
			var got []string
			for ok := cur.First(); ok; ok = cur.NextLogical() {
				got = append(got, string(cur.Key()))
			}
			if err := cur.Err(); err != nil {
				t.Fatal(err)
			}
			if len(got) != len(want) {
				t.Fatalf("collapse surfaced %d logical keys, want %d", len(got), len(want))
			}
			for i := range got {
				if got[i] != want[i] {
					t.Fatalf("logical key %d: %q, want %q", i, got[i], want[i])
				}
			}
		})
	}
}

func dedup(sorted []string) []string {
	out := sorted[:0]
	for i, s := range sorted {
		if i == 0 || sorted[i-1] != s {
			out = append(out, s)
		}
	}
	return out
}

// TestCursorDeepTransitions runs scans and boundary seeks on a tree
// deep enough (>= 3 levels) that leaf transitions cross parent-branch
// boundaries — the path where the transition descent's child choice
// (leftmost forward, rightmost backward) actually executes; shallow
// trees never invoke it.
func TestCursorDeepTransitions(t *testing.T) {
	lc := layoutCases()[0]
	cfg := node.Config{PageSize: 4096, GroupTarget: 16}
	m, tr := buildSmallTree(t, cfg, lc, 40_000)
	m.commitAll()
	rd := NewReader(cfg, lc.leaf, lc.branch, tr.Root(), m)
	// Require real depth so the test can't silently weaken.
	depth := 0
	for id := rd.root; ; depth++ {
		b := m.Unit(id)
		if node.TypeOf(b) == lc.leaf.Type() {
			break
		}
		id = lc.branch.Ptr0(&cfg, b)
	}
	if depth < 2 {
		t.Fatalf("fixture depth %d, need >= 2 branch levels for cross-parent transitions", depth)
	}
	cur := rd.Cursor()
	i := 0
	for ok := cur.First(); ok; ok = cur.Next() {
		want := fmt.Sprintf("key-%06d", i)
		if string(cur.Key()) != want {
			t.Fatalf("forward at %d: %q want %q", i, cur.Key(), want)
		}
		i++
	}
	if err := cur.Err(); err != nil || i != 40_000 {
		t.Fatalf("forward scan: %d entries, err %v", i, err)
	}
	i = 39_999
	for ok := cur.Last(); ok; ok = cur.Prev() {
		want := fmt.Sprintf("key-%06d", i)
		if string(cur.Key()) != want {
			t.Fatalf("backward at %d: %q want %q", i, cur.Key(), want)
		}
		i--
	}
	if err := cur.Err(); err != nil || i != -1 {
		t.Fatalf("backward scan stopped at %d, err %v", i, err)
	}
}

// TestNextLogicalSpansLeaves forces a version run across leaf
// boundaries and asserts it did span, so the collapse-over-transition
// path is pinned deterministically rather than probabilistically.
func TestNextLogicalSpansLeaves(t *testing.T) {
	const w = 12
	lc := layoutCases()[0]
	cfg := node.Config{PageSize: 4096, GroupTarget: 16, SuffixWidth: w}
	m := newMemPager()
	tr := NewWriter(cfg, lc.leaf, lc.branch, 0, m, nil)
	if err := tr.Put(hlcKey("aaa-before/", 1, w), []byte("v")); err != nil {
		t.Fatal(err)
	}
	// One logical key with far more versions than a leaf holds.
	const versions = 600
	for v := uint64(1); v <= versions; v++ {
		if err := tr.Put(hlcKey("big-run/", v, w), []byte("v")); err != nil {
			t.Fatal(err)
		}
	}
	if err := tr.Put(hlcKey("zzz-after/", 1, w), []byte("v")); err != nil {
		t.Fatal(err)
	}
	// The run must actually straddle leaves.
	leaves := 0
	var rec func(id node.UnitID)
	rec = func(id node.UnitID) {
		b := m.Unit(id)
		if node.TypeOf(b) == lc.leaf.Type() {
			leaves++
			return
		}
		rec(lc.branch.Ptr0(&cfg, b))
		var kb []byte
		decodeSeps(lc.branch, &cfg, b, &kb, func(s node.Sep) { rec(s.Ptr) })
	}
	rec(tr.Root())
	if leaves < 3 {
		t.Fatalf("fixture spans %d leaves, need >= 3 for a straddling run", leaves)
	}
	cur := tr.Cursor()
	if !cur.First() {
		t.Fatal(cur.Err())
	}
	if !bytes.HasPrefix(cur.Key(), []byte("aaa-before/")) {
		t.Fatalf("first key %q", cur.Key())
	}
	if !cur.NextLogical() || !bytes.HasPrefix(cur.Key(), []byte("big-run/")) {
		t.Fatalf("second logical key %q (err %v)", cur.Key(), cur.Err())
	}
	if !cur.NextLogical() || !bytes.HasPrefix(cur.Key(), []byte("zzz-after/")) {
		t.Fatalf("collapse across leaves landed at %q (err %v)", cur.Key(), cur.Err())
	}
	if cur.NextLogical() {
		t.Fatalf("expected exhaustion, at %q", cur.Key())
	}
	if cur.Err() != nil {
		t.Fatal(cur.Err())
	}
}

// TestCursorAccessorsGateOnMutation: after a mutation, the accessors —
// not just the positioning calls — refuse: a write transaction's leaf
// window is a slab buffer the mutation may have rewritten in place.
func TestCursorAccessorsGateOnMutation(t *testing.T) {
	lc := layoutCases()[0]
	cfg := node.Config{PageSize: 4096, GroupTarget: 16}
	_, tr := buildSmallTree(t, cfg, lc, 500)
	cur := tr.Cursor()
	if !cur.First() {
		t.Fatal(cur.Err())
	}
	if err := tr.Put(cur.Key(), []byte("rewrites the very leaf under the cursor")); err != nil {
		t.Fatal(err)
	}
	if cur.Valid() {
		t.Fatal("Valid() true after a mutation")
	}
	if k := cur.Key(); k != nil {
		t.Fatalf("Key() after mutation: %q", k)
	}
	if v, _ := cur.Value(); v != nil {
		t.Fatalf("Value() after mutation: %q", v)
	}
}

// TestCursorFailureIsSticky pins the failure half of Valid/Err: a
// cursor whose read failed stands on nothing, reports the failure
// through Err, and refuses every later positioning call — a seek
// into a healthy region included — until the caller opens a fresh
// cursor. A page's digest failure past the first leaf is the fault;
// the first leaf stays healthy so the walk fails mid-tree and the
// later seek has somewhere good to land.
func TestCursorFailureIsSticky(t *testing.T) {
	lc := layoutCases()[0]
	cfg := node.Config{PageSize: 4096, GroupTarget: 16, Checksums: true}
	m, tr := buildSmallTree(t, cfg, lc, 2000)
	m.commitAll()
	var leaves []node.UnitID
	if err := tr.Reach(func(id node.UnitID, _ int) {
		if node.TypeOf(m.Unit(id)) == lc.leaf.Type() {
			leaves = append(leaves, id)
		}
	}, func(node.UnitID, int) {}); err != nil {
		t.Fatal(err)
	}
	if len(leaves) < 2 {
		t.Fatalf("fixture: %d leaves, want several", len(leaves))
	}
	for _, id := range leaves[1:] {
		m.verifyErr[id] = fmt.Errorf("digest mismatch (injected)")
	}
	rd := NewReader(cfg, lc.leaf, lc.branch, tr.Root(), m)
	cur := rd.Cursor()
	if !cur.First() {
		t.Fatalf("First on the healthy leaf: %v", cur.Err())
	}
	first := append([]byte(nil), cur.Key()...)
	n := 1
	for cur.Next() {
		n++
	}
	if cur.Valid() {
		t.Fatal("a failed walk left the cursor standing on an entry")
	}
	if err := cur.Err(); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("walk into the rotten leaf: %d entries, err %v, want ErrCorrupt", n, err)
	}
	if n >= 2000 {
		t.Fatalf("the walk read %d entries past the rotten leaves", n)
	}
	if cur.SeekGE(first) || cur.First() || cur.Valid() {
		t.Fatal("a failed cursor positioned on a healthy page: the failure is not sticky")
	}
	if err := cur.Err(); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("Err after the later seeks = %v, want the sticky ErrCorrupt", err)
	}
	fresh := rd.Cursor()
	if !fresh.First() || !bytes.Equal(fresh.Key(), first) {
		t.Fatalf("a fresh cursor over the healthy leaf: %v", fresh.Err())
	}
}

// TestMergeCursorReverseFrontierAndLogicalStepping crosses sibling boundaries
// and a tombstoned gap with versions in leaves and branch buffers.
func TestMergeCursorReverseFrontierAndLogicalStepping(t *testing.T) {
	mp := newMemPager()
	cfg := node.Config{
		PageSize:     4096,
		SuffixWidth:  8,
		GroupTarget:  4,
		Checksums:    true,
		SpillDepth:   2,
		DrainFullest: true,
		BufferFence:  true,
	}
	cfg.InlineT = node.DeriveInlineT(&cfg)

	tr := NewWriter(cfg, node.LeafSegregated{}, node.BranchBuffered{}, 0, mp, nil)
	makeKey := func(logical int, ver uint64) []byte {
		b := fmt.Appendf(nil, "acct/%04d/", logical)
		var sfx [8]byte
		binary.BigEndian.PutUint64(sfx[:], ^ver)
		return append(b, sfx[:]...)
	}

	oracle := map[string][]byte{}
	type kv struct {
		k []byte
		v []byte
	}
	var base []kv
	for l := 0; l < 120; l++ {
		for _, ver := range []uint64{30, 20, 10} {
			k := makeKey(l, ver)
			v := fmt.Appendf(nil, "base-%04d-%d-%s", l, ver, bytes.Repeat([]byte{'p'}, 40))
			base = append(base, kv{k: k, v: v})
			oracle[string(k)] = v
		}
	}
	idx := 0
	if err := tr.Load(func() ([]byte, []byte, bool, error) {
		if idx >= len(base) {
			return nil, nil, false, nil
		}
		e := base[idx]
		idx++
		return e.k, e.v, true, nil
	}); err != nil {
		t.Fatalf("Load: %v", err)
	}

	for l := 0; l < 120; l += 2 {
		kNew := makeKey(l, 40)
		vNew := fmt.Appendf(nil, "buf-%04d-40", l)
		if err := tr.Put(kNew, vNew); err != nil {
			t.Fatal(err)
		}
		oracle[string(kNew)] = vNew

		kDel := makeKey(l, 20)
		if _, err := tr.Delete(kDel); err != nil {
			t.Fatal(err)
		}
		delete(oracle, string(kDel))
	}
	for l := 50; l < 68; l++ {
		for _, ver := range []uint64{40, 30, 20, 10} {
			k := makeKey(l, ver)
			if _, err := tr.Delete(k); err != nil {
				t.Fatal(err)
			}
			delete(oracle, string(k))
		}
	}

	wantKeys := slices.Sorted(func(yield func(string) bool) {
		for k := range oracle {
			if !yield(k) {
				return
			}
		}
	})

	c := tr.Cursor()
	defer c.ReleasePages()

	var rev []string
	for ok := c.Last(); ok; ok = c.Prev() {
		k := string(c.Key())
		v, err := c.Value()
		if err != nil {
			t.Fatalf("Value(%q): %v", k, err)
		}
		if !bytes.Equal(v, oracle[k]) {
			t.Fatalf("Value(%q) = %q, want %q", k, v, oracle[k])
		}
		rev = append(rev, k)
	}
	if err := c.Err(); err != nil {
		t.Fatalf("reverse Cursor.Err: %v", err)
	}
	slices.Reverse(rev)
	if !slices.Equal(rev, wantKeys) {
		t.Fatalf("reverse walk len=%d, want %d", len(rev), len(wantKeys))
	}

	probe := makeKey(67, 1)
	if !c.SeekLT(probe) {
		t.Fatal("SeekLT across tombstoned gap returned false")
	}
	wantIdx, _ := slices.BinarySearch(wantKeys, string(probe))
	wantIdx--
	for step := 0; step < 15 && wantIdx >= 0; step++ {
		if got := string(c.Key()); got != wantKeys[wantIdx] {
			t.Fatalf("SeekLT+Prev step %d = %q, want %q", step, got, wantKeys[wantIdx])
		}
		wantIdx--
		if wantIdx >= 0 && !c.Prev() {
			t.Fatalf("Prev ended early at step %d", step)
		}
	}

	var logicalSeen []string
	for ok := c.First(); ok; ok = c.NextLogical() {
		k := c.Key()
		logicalSeen = append(logicalSeen, string(k[:len(k)-8]))
	}
	if err := c.Err(); err != nil {
		t.Fatalf("NextLogical Err: %v", err)
	}
	const wantLogical = 120 - (68 - 50)
	if len(logicalSeen) != wantLogical {
		t.Fatalf("NextLogical count = %d, want %d", len(logicalSeen), wantLogical)
	}
}

// TestLeafDecodePathsAgree: the two decode sinks (Cursor.decodeGrpN
// and mergeCursor.decodeLeafGroup) are deliberate twins — a shared
// extraction measured +3-7% on the seek floor — so their equivalence
// is enforced here instead: every leaf page of a mixed-shape tree
// (inline keys, extent-backed keys, inline and extent values) decodes
// identically through both paths, group by group.
func TestLeafDecodePathsAgree(t *testing.T) {
	for _, lc := range layoutCases() {
		t.Run(lc.name, func(t *testing.T) {
			cfg := node.Config{PageSize: 4096, GroupTarget: 16, InlineT: 64}
			m := newMemPager()
			tr := NewWriter(cfg, lc.leaf, lc.branch, 0, m, nil)
			for i := 0; i < 800; i++ {
				var k, v string
				switch i % 4 {
				case 0:
					k = fmt.Sprintf("plain/%06d", i)
					v = fmt.Sprintf("v%d", i)
				case 1:
					k = fmt.Sprintf("bigv/%06d", i)
					v = string(make([]byte, 2500))
				case 2:
					k = fmt.Sprintf("bigk/%06d/", i) + string(bytes.Repeat([]byte{byte(i)}, 110))
					v = "kv"
				case 3:
					// Key extent AND value extent on one entry.
					k = "deep/" + string(bytes.Repeat([]byte{0x5A}, 90)) + fmt.Sprintf("/%06d", i)
					v = string(make([]byte, 2200))
				}
				if err := tr.Put([]byte(k), []byte(v)); err != nil {
					t.Fatal(err)
				}
			}
			m.commitAll()
			rd := NewWriter(cfg, lc.leaf, lc.branch, tr.Root(), m, nil)
			leaves := 0
			bothExtents := 0
			var walkErr error
			err := rd.Reach(func(id node.UnitID, units int) {
				b := rd.r.Run(id, units)
				if b == nil || node.TypeOf(b) != rd.leaf.Type() || walkErr != nil {
					return
				}
				leaves++
				nG := node.Groups(b)
				// Plain path.
				c := &Cursor{t: rd, gen: rd.gen}
				c.bindLeaf(id, b, 0)
				// Merge path.
				mc := &mergeCursor{t: rd, gen: rd.gen}
				mc.leafPage, mc.nGrps = b, nG
				for g := 0; g < nG; g++ {
					if !c.decodeGrpN(g, 1) {
						walkErr = c.err
						return
					}
					if !mc.decodeLeafGroup(g) {
						walkErr = mc.err
						return
					}
					if len(c.ents) != len(mc.ents) {
						walkErr = fmt.Errorf("leaf %d group %d: %d vs %d entries", id, g, len(c.ents), len(mc.ents))
						return
					}
					for i := range c.ents {
						if c.ents[i].hasVE && c.ents[i].kl > 64 {
							bothExtents++
						}
						if !bytes.Equal(c.key(i), mc.entKey(i)) {
							walkErr = fmt.Errorf("leaf %d group %d entry %d: key %q vs %q", id, g, i, c.key(i), mc.entKey(i))
							return
						}
						ce, me := c.ents[i], mc.ents[i]
						if ce.hasVE != me.hasVE || ce.ve != me.ve || !bytes.Equal(ce.val, me.val) {
							walkErr = fmt.Errorf("leaf %d group %d entry %d: value mismatch", id, g, i)
							return
						}
					}
				}
			}, func(node.UnitID, int) {})
			if err != nil {
				t.Fatal(err)
			}
			if walkErr != nil {
				t.Fatal(walkErr)
			}
			if leaves == 0 {
				t.Fatal("fixture produced no leaves")
			}
			// Vacuity check for case 3's claim: entries carrying BOTH a
			// key extent (kl past the inline threshold) and a value
			// extent must actually appear.
			if bothExtents == 0 {
				t.Fatal("fixture: no entry with both key and value extents")
			}
		})
	}
}
