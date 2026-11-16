package tree

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"testing"

	"github.com/greatliontech/pando/internal/node"
)

// hlcKey builds a versioned key: logical prefix plus a w-byte suffix.
func hlcKey(logical string, v uint64, w int) []byte {
	k := []byte(logical)
	s := make([]byte, w)
	for i := 0; i < 8 && i < w; i++ {
		s[i] = byte(v >> (56 - 8*i))
	}
	return append(k, s...)
}

// regionOf mirrors the spec's bound region: the suffix's leading
// min(W, 8) bytes, left-aligned and zero-padded to 8; ok is false for a
// key without a suffix.
func regionOf(key []byte, w int) (r [8]byte, ok bool) {
	if len(key) < w {
		return r, false
	}
	suffix := key[len(key)-w:]
	copy(r[:], suffix[:min(w, 8)])
	return r, true
}

// checkBounds walks the tree asserting the bounds-cover invariant:
// every entry's suffix region lies within its leaf's bounds, and every
// page's bounds lie within every ancestor branch's — the property that
// makes conservative pruning sound (a bounds miss proves absence).
func checkBounds(t *testing.T, tr *Tree, w int) {
	t.Helper()
	var rec func(id node.UnitID, depth int) (mn, mx [8]byte)
	rec = func(id node.UnitID, depth int) ([8]byte, [8]byte) {
		if depth > maxDepth {
			t.Fatal("depth")
		}
		b := tr.r.Run(id, tr.runUnits)
		if b == nil {
			t.Fatalf("unreadable page %d", id)
		}
		mn, mx := node.SuffixBounds(&tr.cfg, b)
		switch node.TypeOf(b) {
		case tr.leaf.Type():
			var kb []byte
			decodeAll(tr.leaf, &tr.cfg, b, &kb, func(k, v []byte, ke *node.KeyExtentRef, ve *node.ExtentRef) {
				full := bytes.Clone(k)
				if ke != nil {
					tail, err := tr.keyTail(*ke)
					if err != nil {
						t.Fatal(err)
					}
					full = append(full, tail...)
				}
				r, ok := regionOf(full, w)
				if !ok {
					return
				}
				if bytes.Compare(r[:], mn[:]) < 0 || bytes.Compare(r[:], mx[:]) > 0 {
					t.Fatalf("leaf %d: entry region %x outside bounds [%x, %x]", id, r, mn, mx)
				}
			})
		case tr.branch.Type():
			if tr.bb != nil {
				run, err := tr.bufferedRun(id, b)
				if err != nil {
					t.Fatal(err)
				}
				for i := 0; i < run.Len(); i++ {
					msg, err := run.At(i)
					if err != nil {
						t.Fatal(err)
					}
					if r, ok := regionOf(msg.Key, w); ok {
						if bytes.Compare(r[:], mn[:]) < 0 || bytes.Compare(r[:], mx[:]) > 0 {
							t.Fatalf("branch %d: msg region %x outside bounds [%x, %x]", id, r, mn, mx)
						}
					}
				}
			}
			kids := []node.UnitID{tr.branch.Ptr0(&tr.cfg, b)}
			var kb []byte
			decodeSeps(tr.branch, &tr.cfg, b, &kb, func(s node.Sep) { kids = append(kids, s.Ptr) })
			for _, kid := range kids {
				cmn, cmx := rec(kid, depth+1)
				// An empty child interval contributes nothing.
				if bytes.Compare(cmn[:], cmx[:]) > 0 {
					continue
				}
				if bytes.Compare(cmn[:], mn[:]) < 0 || bytes.Compare(cmx[:], mx[:]) > 0 {
					t.Fatalf("branch %d: child %d bounds [%x, %x] outside [%x, %x]", id, kid, cmn, cmx, mn, mx)
				}
			}
		default:
			t.Fatalf("foreign type %#x", node.TypeOf(b))
		}
		return mn, mx
	}
	if tr.root != 0 {
		rec(tr.root, 0)
	}
}

// TestSuffixBoundsCover runs a versioned workload — inserts, upserts,
// deletes, commit boundaries — and asserts bounds-cover after every
// batch, across plain and buffered layout families.
func TestSuffixBoundsCover(t *testing.T) {
	const w = 12
	cases := append(layoutCases(),
		layoutCase{"ivl-buf", node.LeafInterleaved{}, node.BranchBuffered{}},
		layoutCase{"seg-buf", node.LeafSegregated{}, node.BranchBuffered{}},
	)
	for _, lc := range cases {
		t.Run(lc.name, func(t *testing.T) {
			rng := rand.New(rand.NewPCG(0xABBA, 77))
			cfg := node.Config{PageSize: 4096, GroupTarget: 16, SuffixWidth: w, BufferFence: true, SpillDepth: 1}
			m := newMemPager()
			oracle := map[string]string{}
			root := node.UnitID(0)
			for batch := 0; batch < 4; batch++ {
				tr := NewWriter(cfg, lc.leaf, lc.branch, root, m, nil)
				for i := 0; i < 900; i++ {
					logical := fmt.Sprintf("row/%05d", rng.IntN(500))
					k := hlcKey(logical, rng.Uint64(), w)
					if rng.IntN(10) == 0 && len(oracle) > 0 {
						for dk := range oracle {
							if _, err := tr.Delete([]byte(dk)); err != nil {
								t.Fatal(err)
							}
							delete(oracle, dk)
							break
						}
						continue
					}
					if err := tr.Put(k, []byte("v")); err != nil {
						t.Fatal(err)
					}
					oracle[string(k)] = "v"
				}
				// A handful of short keys: no suffix, no contribution.
				if err := tr.Put([]byte("s"), []byte("v")); err != nil {
					t.Fatal(err)
				}
				oracle["s"] = "v"
				checkBounds(t, tr, w)
				checkOracle(t, tr, oracle, rng)
				root = tr.Root()
				m.commitAll()
			}
		})
	}
}

// TestDescentHint pins the found-fast-path hint: correlated gets hit
// the remembered leaf, absence still answers through the full descent,
// and a mutation kills the hint (generation guard) rather than serving
// a stale page.
func TestDescentHint(t *testing.T) {
	lc := layoutCases()[0]
	cfg := node.Config{PageSize: 4096, GroupTarget: 16}
	m, tr := buildSmallTree(t, cfg, lc, 5000)
	m.commitAll()
	rd := NewReader(cfg, lc.leaf, lc.branch, tr.Root(), m)
	// Correlated cluster: adjacent keys share a leaf; the first get sets
	// the hint, the rest must still answer correctly (hit or fall
	// through — the oracle is the answer, the hint is invisible).
	for i := 2000; i < 2040; i++ {
		k := []byte(fmt.Sprintf("key-%06d", i))
		v, ok, err := rd.Get(k)
		if err != nil || !ok || string(v) != fmt.Sprintf("val-%d", i) {
			t.Fatalf("Get(%s): %q %v %v", k, v, ok, err)
		}
	}
	// Absent keys between present ones: never a false positive.
	for i := 2000; i < 2040; i++ {
		k := []byte(fmt.Sprintf("key-%06d-absent", i))
		if _, ok, err := rd.Get(k); ok || err != nil {
			t.Fatalf("absent Get(%s): ok=%v err=%v", k, ok, err)
		}
	}
	// Writer: a mutation invalidates the hint; the next get answers from
	// the new state.
	wt := NewWriter(cfg, lc.leaf, lc.branch, tr.Root(), m, nil)
	if _, _, err := wt.Get([]byte("key-002000")); err != nil {
		t.Fatal(err)
	}
	if err := wt.Put([]byte("key-002000"), []byte("replaced")); err != nil {
		t.Fatal(err)
	}
	v, ok, err := wt.Get([]byte("key-002000"))
	if err != nil || !ok || string(v) != "replaced" {
		t.Fatalf("post-mutation Get: %q %v %v", v, ok, err)
	}
}

// TestHintContainmentSafety: with the containment bounds armed on one
// leaf, keys stored in OTHER leaves must still be found (a broken
// containment test would prove absence for keys outside the hinted
// range), and absent keys inside the range answer without corruption.
func TestHintContainmentSafety(t *testing.T) {
	lc := layoutCases()[0]
	cfg := node.Config{PageSize: 4096, GroupTarget: 16}
	m, tr := buildSmallTree(t, cfg, lc, 5000)
	m.commitAll()
	rd := NewReader(cfg, lc.leaf, lc.branch, tr.Root(), m)
	// Arm: two descents landing on the same leaf extract the bounds.
	for i := 0; i < 3; i++ {
		if _, ok, err := rd.Get([]byte(fmt.Sprintf("key-%06d", 2500+i))); !ok || err != nil {
			t.Fatal(ok, err)
		}
	}
	if !rd.hintBounds {
		t.Fatal("containment bounds did not arm on correlated descents")
	}
	// Absent keys within the hinted range: proven absent.
	for i := 0; i < 20; i++ {
		k := []byte(fmt.Sprintf("key-%06d-x", 2500+i))
		if _, ok, err := rd.Get(k); ok || err != nil {
			t.Fatalf("absent-in-range Get(%s): ok=%v err=%v", k, ok, err)
		}
	}
	// Present keys far outside the hinted leaf: must be found.
	for _, i := range []int{0, 100, 4900, 4999} {
		k := []byte(fmt.Sprintf("key-%06d", i))
		v, ok, err := rd.Get(k)
		if err != nil || !ok || string(v) != fmt.Sprintf("val-%d", i) {
			t.Fatalf("out-of-range Get(%s): %q %v %v", k, v, ok, err)
		}
	}
}

// TestWriteCacheUpsertOfMax: re-putting the tree's maximum must route
// through the ordinary upsert (the append fast path requires strictly
// greater), replacing the value exactly once.
func TestWriteCacheUpsertOfMax(t *testing.T) {
	lc := layoutCases()[0]
	cfg := node.Config{PageSize: 4096, GroupTarget: 16}
	m := newMemPager()
	tr := NewWriter(cfg, lc.leaf, lc.branch, 0, m, nil)
	oracle := map[string]string{}
	rng := testRNG()
	// Deep enough that the rightmost BRANCH splits under the appends —
	// the write cache's path must not survive its parent moving into a
	// right sibling.
	for i := 0; i < 60_000; i++ {
		k := fmt.Sprintf("chg/%012d", i)
		if err := tr.Put([]byte(k), []byte("first")); err != nil {
			t.Fatal(err)
		}
		oracle[k] = "first"
		if i%50 == 0 {
			// Upsert the current maximum.
			if err := tr.Put([]byte(k), []byte("replaced")); err != nil {
				t.Fatal(err)
			}
			oracle[k] = "replaced"
		}
	}
	checkAgainst(t, tr, oracle, rng)
}

// TestHintBoundsSplitReland is the stale-bounds regression: bounds
// armed on a leaf, the leaf split in place (left half keeps the page
// id), a re-landing Get refreshes the hint generation — the old bounds
// must not survive to prove absence for keys that moved to the sibling.
func TestHintBoundsSplitReland(t *testing.T) {
	lc := layoutCases()[0]
	cfg := node.Config{PageSize: 4096, GroupTarget: 16}
	m, tr := buildSmallTree(t, cfg, lc, 5000)
	_ = m
	// Arm bounds on key-002500's leaf via probe hits.
	for i := 0; i < 3; i++ {
		if _, ok, err := tr.Get([]byte("key-002500")); !ok || err != nil {
			t.Fatal(ok, err)
		}
	}
	if !tr.hintBounds {
		t.Fatal("bounds did not arm")
	}
	// Split the leaf in place: flood its key range.
	for i := 0; i < 400; i++ {
		k := []byte(fmt.Sprintf("key-002500-fill-%04d", i))
		if err := tr.Put(k, []byte("fill")); err != nil {
			t.Fatal(err)
		}
	}
	// Re-land on the same page id (left half) to refresh the hint.
	if _, ok, err := tr.Get([]byte("key-002500")); !ok || err != nil {
		t.Fatal(ok, err)
	}
	// Keys from the old range that moved right must still be found.
	for i := 2501; i < 2560; i++ {
		k := []byte(fmt.Sprintf("key-%06d", i))
		v, ok, err := tr.Get(k)
		if err != nil || !ok || string(v) != fmt.Sprintf("val-%d", i) {
			t.Fatalf("Get(%s) after split+reland: %q %v %v", k, v, ok, err)
		}
	}
}
