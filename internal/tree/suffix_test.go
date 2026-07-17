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
	var rec func(id node.PageID, depth int) (mn, mx [8]byte)
	rec = func(id node.PageID, depth int) ([8]byte, [8]byte) {
		if depth > maxDepth {
			t.Fatal("depth")
		}
		b := tr.r.Page(id)
		if b == nil {
			t.Fatalf("unreadable page %d", id)
		}
		mn, mx := node.SuffixBounds(&tr.cfg, b)
		switch node.TypeOf(b) {
		case tr.leaf.Type():
			var kb []byte
			tr.leaf.DecodeAll(&tr.cfg, b, &kb, func(k, v []byte, ke *node.KeyExtentRef, ve *node.ExtentRef) {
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
			kids := []node.PageID{tr.branch.Ptr0(&tr.cfg, b)}
			var kb []byte
			tr.branch.DecodeAll(&tr.cfg, b, &kb, func(s node.Sep) { kids = append(kids, s.Ptr) })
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
// batch, on both layout families.
func TestSuffixBoundsCover(t *testing.T) {
	const w = 12
	for _, lc := range layoutCases()[:2] {
		t.Run(lc.name, func(t *testing.T) {
			rng := rand.New(rand.NewPCG(0xABBA, 77))
			cfg := node.Config{PageSize: 4096, GroupTarget: 16, SuffixWidth: w}
			m := newMemPager(cfg.PageSize)
			oracle := map[string]string{}
			root := node.PageID(0)
			for batch := 0; batch < 4; batch++ {
				tr := NewWriter(cfg, lc.leaf, lc.branch, root, m)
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
				checkAgainst(t, tr, oracle, rng)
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
	wt := NewWriter(cfg, lc.leaf, lc.branch, tr.Root(), m)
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
