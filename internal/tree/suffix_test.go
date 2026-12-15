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
				run, err := tr.bufferedRunInto(id, b, nil)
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
	for _, lc := range allTreeLayouts() {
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

// TestCursorDirectionSwitchOracle verifies incremental Prev() <-> Next()
// reversals across restart-group transitions, leaf boundaries, sidecar
// message runs, delete tombstones, and suffix-disjoint leaf subtrees
// whose ancestor branch buffers carry matching keys, both with and
// without SetSuffixBounds across SuffixWidth in {0, 4, 8, 13}.
func TestCursorDirectionSwitchOracle(t *testing.T) {
	for _, w := range []int{0, 4, 8, 13} {
		for _, lc := range allTreeLayouts() {
			t.Run(fmt.Sprintf("w%d/%s", w, lc.name), func(t *testing.T) {
				cfg := node.Config{
					PageSize:    4096,
					GroupTarget: 4, // small groups force frequent cross-group transitions
					SuffixWidth: w,
					SpillDepth:  1,
					BufferFence: true,
				}
				m := newMemPager()
				tr := NewWriter(cfg, lc.leaf, lc.branch, 0, m, nil)
				model := make(map[string]string)

				mkKey := func(logical int, tag byte, ver byte) []byte {
					base := []byte(fmt.Sprintf("item/%04d/", logical))
					if w == 0 {
						return append(base, fmt.Sprintf("%02x-%02x", tag, ver)...)
					}
					sfx := make([]byte, w)
					sfx[0] = tag
					sfx[w-1] = ver
					return append(base, sfx...)
				}

				// Base load: 600 keys with tag=0x10 (outside [0x40, 0x60]) and
				// scattered clusters with tag=0x50 (inside [0x40, 0x60]), so
				// whole leaf subtrees have disjoint page SuffixBounds while
				// subsequent buffered writes inject matching 0x50 keys into
				// ancestor branch buffers above those disjoint leaves.
				for i := 0; i < 600; i++ {
					tag := byte(0x10)
					if (i >= 80 && i < 110) || (i >= 320 && i < 345) {
						tag = 0x50
					}
					k := mkKey(i, tag, byte(i%7))
					v := fmt.Sprintf("base-%d", i)
					if err := tr.Put(k, []byte(v)); err != nil {
						t.Fatal(err)
					}
					model[string(k)] = v
				}
				m.commitAll()

				// Apply buffered Put updates, new matching keys in suffix-disjoint
				// leaf ranges, and Delete tombstones (both matching and non-matching).
				tr = NewWriter(cfg, lc.leaf, lc.branch, tr.Root(), m, nil)
				rng := rand.New(rand.NewPCG(uint64(101+w), 202))
				for step := 0; step < 260; step++ {
					idx := rng.IntN(620)
					var tag byte
					switch step % 4 {
					case 0, 1:
						tag = 0x50
					case 2:
						tag = 0x10
					default:
						tag = 0x90
					}
					k := mkKey(idx, tag, byte(step%5))
					if step%3 == 0 {
						if _, err := tr.Delete(k); err != nil {
							t.Fatal(err)
						}
						delete(model, string(k))
					} else {
						v := fmt.Sprintf("upd-%d", step)
						if err := tr.Put(k, []byte(v)); err != nil {
							t.Fatal(err)
						}
						model[string(k)] = v
					}
				}
				m.commitAll()
				rd := NewReader(cfg, lc.leaf, lc.branch, tr.Root(), m)

				type kv struct{ k, v string }
				verifyMode := func(lo, hi []byte) {
					var want []kv
					for k, v := range model {
						if lo != nil || hi != nil {
							if len(k) < w {
								continue
							}
							s := []byte(k[len(k)-w:])
							if lo != nil && bytes.Compare(s, lo) < 0 {
								continue
							}
							if hi != nil && bytes.Compare(s, hi) > 0 {
								continue
							}
						}
						want = append(want, kv{k, v})
					}
					for i := 1; i < len(want); i++ {
						for j := i; j > 0 && want[j].k < want[j-1].k; j-- {
							want[j], want[j-1] = want[j-1], want[j]
						}
					}

					c := rd.Cursor()
					if lo != nil || hi != nil {
						c.SetSuffixBounds(lo, hi)
					}
					if len(want) == 0 {
						if c.First() || c.Last() || c.Err() != nil {
							t.Fatalf("empty want failed: err=%v", c.Err())
						}
						return
					}

					assertPos := func(pos int, op string) {
						t.Helper()
						if c.Err() != nil {
							t.Fatalf("%s at %d: unexpected err=%v", op, pos, c.Err())
						}
						if pos < 0 || pos >= len(want) {
							if c.Valid() {
								t.Fatalf("%s at %d: Valid()=true key=%x, want invalid", op, pos, c.Key())
							}
							return
						}
						if !c.Valid() || string(c.Key()) != want[pos].k {
							t.Fatalf("%s at %d: got valid=%v key=%x, want %x", op, pos, c.Valid(), c.Key(), []byte(want[pos].k))
						}
						val, err := c.Value()
						if err != nil || string(val) != want[pos].v {
							t.Fatalf("%s at %d: got val=(%q,%v), want %q", op, pos, val, err, want[pos].v)
						}
					}

					// 1. Full reverse scan with periodic Prev -> Next -> Prev zig-zag.
					pos := len(want) - 1
					if !c.Last() {
						t.Fatalf("Last()=false err=%v", c.Err())
					}
					assertPos(pos, "Last")
					for pos > 0 {
						if !c.Prev() {
							t.Fatalf("Prev from %d returned false (err=%v)", pos, c.Err())
						}
						pos--
						assertPos(pos, "Prev")
						if pos%5 == 0 && pos+1 < len(want) {
							if !c.Next() {
								t.Fatalf("zig Next from %d returned false (err=%v)", pos, c.Err())
							}
							pos++
							assertPos(pos, "ZigNext")
							if !c.Prev() {
								t.Fatalf("zag Prev from %d returned false (err=%v)", pos, c.Err())
							}
							pos--
							assertPos(pos, "ZagPrev")
						}
					}
					if c.Prev() {
						t.Fatalf("Prev past start succeeded at key=%x", c.Key())
					}
					assertPos(-1, "PrevPastStart")

					// 2. Random SeekGE / SeekLT + multi-step random Next/Prev walk.
					for trial := 0; trial < 80; trial++ {
						target := rng.IntN(len(want))
						probe := []byte(want[target].k)
						if trial%2 == 0 {
							ok := c.SeekGE(probe)
							if !ok {
								t.Fatalf("SeekGE(%x) false", probe)
							}
							pos = target
							assertPos(pos, "SeekGE")
						} else if target > 0 {
							ok := c.SeekLT(probe)
							if !ok {
								t.Fatalf("SeekLT(%x) false", probe)
							}
							pos = target - 1
							assertPos(pos, "SeekLT")
						} else {
							continue
						}
						for hop := 0; hop < 12; hop++ {
							if rng.IntN(2) == 0 {
								ok := c.Next()
								pos++
								if pos >= len(want) {
									if ok {
										t.Fatalf("Next past end succeeded")
									}
									assertPos(pos, "NextEnd")
									break
								}
								if !ok {
									t.Fatalf("Next at %d false (err=%v)", pos, c.Err())
								}
								assertPos(pos, "RandNext")
							} else {
								ok := c.Prev()
								pos--
								if pos < 0 {
									if ok {
										t.Fatalf("Prev past start succeeded")
									}
									assertPos(pos, "PrevStart")
									break
								}
								if !ok {
									t.Fatalf("Prev at %d false (err=%v)", pos, c.Err())
								}
								assertPos(pos, "RandPrev")
							}
						}
					}
				}

				// Unfiltered mode.
				verifyMode(nil, nil)
				if w > 0 {
					lo, hi := make([]byte, w), make([]byte, w)
					lo[0] = 0x40
					hi[0] = 0x60
					for i := 1; i < w; i++ {
						hi[i] = 0xff
					}
					verifyMode(lo, hi)
					// Open-ended min-only and max-only bounds (including tie in leading 8B when w > 8).
					loTie, hiTie := make([]byte, w), make([]byte, w)
					loTie[0], hiTie[0] = 0x50, 0x50
					loTie[w-1] = 1
					hiTie[w-1] = 4
					verifyMode(loTie, hiTie)
					verifyMode(lo, nil)
					verifyMode(nil, hi)
				}
			})
		}
	}
}

func TestSuffixScanEmptyRootAndShortKeys(t *testing.T) {
	for _, buffered := range []bool{false, true} {
		mp := newMemPager()
		cfg := node.Config{PageSize: 4096, SuffixWidth: 4, GroupTarget: 4, Checksums: true}
		var br Branch = node.BranchPlain{}
		if buffered {
			br = node.BranchBuffered{}
		}
		cfg.InlineT = node.DeriveInlineT(&cfg)
		tr := NewWriter(cfg, node.LeafInterleaved{}, br, 0, mp, nil)

		c := tr.Cursor()
		c.SetSuffixBounds([]byte{0, 0, 0, 1}, []byte{0, 0, 0, 9})
		if err := c.Err(); err != nil {
			t.Fatalf("SetSuffixBounds on empty tree: %v", err)
		}
		if c.First() || c.Last() || c.SeekGE([]byte("a")) || c.SeekLT([]byte("z")) {
			t.Fatal("empty suffix-bounded cursor positioned on entry")
		}
		if err := c.Err(); err != nil {
			t.Fatalf("empty suffix-bounded cursor Err: %v", err)
		}

		if err := tr.Put([]byte("ab"), []byte("short")); err != nil {
			t.Fatal(err)
		}
		if err := tr.Put([]byte{'k', 0, 0, 0, 5}, []byte("five")); err != nil {
			t.Fatal(err)
		}
		if err := tr.Put([]byte{'k', 0, 0, 0, 9}, []byte("nine")); err != nil {
			t.Fatal(err)
		}

		c2 := tr.Cursor()
		c2.SetSuffixBounds([]byte{0, 0, 0, 5}, []byte{0, 0, 0, 5})
		if err := c2.Err(); err != nil {
			t.Fatal(err)
		}
		if !c2.First() || !bytes.Equal(c2.Key(), []byte{'k', 0, 0, 0, 5}) || c2.Next() {
			t.Fatal("singleton forward suffix scan mismatch")
		}
		if !c2.Last() || !bytes.Equal(c2.Key(), []byte{'k', 0, 0, 0, 5}) || c2.Prev() {
			t.Fatal("singleton reverse suffix scan mismatch")
		}

		c2.SetSuffixBounds([]byte{0, 0, 0, 8}, []byte{0, 0, 0, 2})
		if err := c2.Err(); err != nil {
			t.Fatal(err)
		}
		if c2.First() || c2.Last() {
			t.Fatal("inverted suffix bounds matched an entry")
		}
	}
}
