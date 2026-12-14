package tree

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"sort"
	"strings"
	"testing"

	"github.com/greatliontech/pando/internal/node"
)

// sortedSource turns a map into a Load source: strictly ascending
// pairs, slices reused across calls (the loader must copy).
func sortedSource(m map[string]string) func() ([]byte, []byte, bool, error) {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	i := 0
	var kb, vb []byte
	return func() ([]byte, []byte, bool, error) {
		if i == len(keys) {
			return nil, nil, false, nil
		}
		kb = append(kb[:0], keys[i]...)
		vb = append(vb[:0], m[keys[i]]...)
		i++
		return kb, vb, true, nil
	}
}

// loadShapes: the shared workload shapes plus two the loader's own
// structure needs — a deep tree (large values, small keys: many leaves
// per branch page and at least three branch levels) and an overflow
// prefix chain (every key a prefix of the next, all beyond the inline
// threshold: leaf boundaries fall between prefix-tied overflow keys).
func loadShapes() []opShape {
	deep := opShape{
		name: "deep",
		cfg:  func() node.Config { return node.Config{PageSize: 4096, GroupTarget: 16} },
		key:  func(rng *rand.Rand, i int) []byte { return []byte(fmt.Sprintf("%016d", i)) },
		val:  func(rng *rand.Rand, i int) []byte { return bytes.Repeat([]byte{byte(i)}, 900) },
	}
	// Fat keys diverging only at their tail: separators cannot shorten
	// below the shared 700 bytes, so fanout is a few per page at every
	// level and a few thousand entries stack several branch levels with
	// several pages each — every multi-level path of the builder runs
	// cheaply.
	fat := opShape{
		name: "fatkeys",
		cfg:  func() node.Config { return node.Config{PageSize: 4096, GroupTarget: 16} },
		key: func(rng *rand.Rand, i int) []byte {
			return []byte(strings.Repeat("k", 700) + fmt.Sprintf("/%08d", i))
		},
		val: func(rng *rand.Rand, i int) []byte { return bytes.Repeat([]byte("v"), 48) },
	}
	chain := opShape{
		name: "prefixchain",
		cfg:  func() node.Config { return node.Config{PageSize: 4096, GroupTarget: 16, InlineT: 64} },
		key: func(rng *rand.Rand, i int) []byte {
			return []byte(strings.Repeat("R", 64) + strings.Repeat("a", 1+i%400))
		},
		val: func(rng *rand.Rand, i int) []byte { return []byte("v") },
	}
	// Heavy separators: keys past the inline threshold, so separators
	// are overflow forms whose resident portion nearly fills a branch
	// page. The derived threshold guarantees exactly two such
	// separators fit (never one — the loader's termination leans on
	// it), so fanout is the guaranteed minimum: three children per
	// branch, mid-stream branch finalizes at every level, and the
	// deepest trees per entry count. Suffix bounds and checksums are
	// on so their reserves participate in that arithmetic.
	heavy := opShape{
		name: "heavysep",
		cfg: func() node.Config {
			return node.Config{PageSize: 4096, GroupTarget: 16, SuffixWidth: 8, Checksums: true}
		},
		key: func(rng *rand.Rand, i int) []byte {
			pad := 2100 + (i*131)%256
			return []byte(strings.Repeat("H", pad) + fmt.Sprintf("/%08d", i))
		},
		val: func(rng *rand.Rand, i int) []byte { return []byte("v") },
	}
	// Page-filling values: a leaf build that fits exactly one entry, so
	// the loader's one-entry leaves and their separators run.
	bigval := opShape{
		name: "bigval",
		cfg:  func() node.Config { return node.Config{PageSize: 4096, GroupTarget: 16, InlineT: 3600} },
		key:  func(rng *rand.Rand, i int) []byte { return []byte(fmt.Sprintf("k%08d", i)) },
		val:  func(rng *rand.Rand, i int) []byte { return bytes.Repeat([]byte{byte(i)}, 3300+(i%200)) },
	}
	return append(shapes(), deep, fat, chain, heavy, bigval)
}

// A dense branch remains legal under a high reserve. A range deletion
// must rebuild its surviving subset, while the next insertion must
// split it even when the new separator would fit physically.
func TestReserveDenseBranch(t *testing.T) {
	cfg := node.Config{PageSize: 4096, GroupTarget: 16, BufferReserve: 3891, BufferFence: true}
	mp := newMemPager()
	ll, bl := node.LeafInterleaved{}, node.BranchBuffered{}
	oracle := make(map[string]string)
	leaf := func(key string) node.UnitID {
		id, page := mp.AllocRun(1)
		if ll.Build(&cfg, page, []node.Entry{{Key: []byte(key), Val: []byte(key)}}) != 1 {
			t.Fatal("build leaf")
		}
		oracle[key] = key
		return id
	}
	first := leaf("0000")
	var seps []node.Sep
	for i := 1; i <= 80; i++ {
		k := fmt.Sprintf("%04d", i)
		seps = append(seps, node.Sep{Key: []byte(k), Ptr: leaf(k)})
	}
	root, page := mp.AllocRun(1)
	if bl.Build(&cfg, page, seps, first) != len(seps) {
		t.Fatal("dense fixture did not fit")
	}
	mp.commitAll()
	tr := NewWriter(cfg, ll, bl, root, mp, nil)
	if err := tr.DeleteRange([]byte("0030"), []byte("0040")); err != nil {
		t.Fatal(err)
	}
	rangeOracle(oracle, []byte("0030"), []byte("0040"))
	rng := rand.New(rand.NewPCG(123, 123))
	checkOracle(t, tr, oracle, rng)
	id, page, isLeaf, err := tr.writableNode(tr.Root())
	if err != nil || isLeaf || node.Count(page) != 70 {
		t.Fatalf("surviving dense root: %v, leaf=%v", err, isLeaf)
	}
	tr.root = id
	s := node.Sep{Key: []byte("0081"), Ptr: leaf("0081")}
	deep, err := tr.pushSep([]level{{id: id, buf: page}}, 0, s)
	if err != nil || !deep || tr.Root() == id {
		t.Fatalf("expected growth to split the dense root: deep=%v err=%v", deep, err)
	}
	newRoot := mp.Run(tr.Root(), 1)
	var kb []byte
	right, err := bl.SepAt(&cfg, newRoot, 0, &kb)
	if err != nil {
		t.Fatal(err)
	}
	for _, child := range []node.UnitID{bl.Ptr0(&cfg, newRoot), right.Ptr} {
		if n := node.Count(mp.Run(child, 1)); n <= (4096-3891-22)/10 {
			t.Fatalf("expected both split halves above the packing target; child %d has %d separators", child, n)
		}
	}
	checkOracle(t, tr, oracle, rng)
}

// A single oversized put can force more than 64 genuine structural
// changes as a full chain descends through a low-fanout tree.
func TestReserveDeepDrain(t *testing.T) {
	cfg := node.Config{PageSize: 4096, GroupTarget: 16, BufferReserve: 3891, SpillDepth: 255}
	mp := newMemPager()
	tr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchBuffered{}, 0, mp, nil)
	oracle := make(map[string]string)
	prefix := strings.Repeat("x", 180)
	var beforeCascade uint64
	for i := 0; i <= 303; i++ {
		k := fmt.Sprintf("%s%04d", prefix, i)
		size := 1500
		if i == 303 {
			mp.commitAll()
			size = 5000
			beforeCascade = tr.structGen
		}
		v := bytes.Repeat([]byte{byte(i)}, size)
		if err := tr.Put([]byte(k), v); err != nil {
			t.Fatalf("put %d: %v", i, err)
		}
		oracle[k] = string(v)
	}
	if tr.structGen-beforeCascade <= 64 {
		t.Fatalf("only %d structural events, fixture missed the cascade", tr.structGen-beforeCascade)
	}
	checkEnqueuePathsReleased(t, tr)
	checkOracle(t, tr, oracle, rand.New(rand.NewPCG(123, 123)))

	// Fail the next oversized descent after it has borrowed a path
	// through the root. An error must unwind it before pool cleanup.
	if treeDepth(t, tr) < 3 {
		t.Fatal("expected a branch below the root")
	}
	mp.commitAll()
	child := tr.branch.Ptr0(&cfg, mp.arenaAt(tr.Root()))
	grandchild := tr.branch.Ptr0(&cfg, mp.arenaAt(child))
	mp.judgeErr = map[node.UnitID]error{grandchild: node.ErrDigest}
	if err := tr.Put([]byte(prefix+"0000"), make([]byte, 5000)); !errors.Is(err, node.ErrDigest) {
		t.Fatalf("oversized put through damaged grandchild: %v", err)
	}
	checkEnqueuePathsReleased(t, tr)
}

// Path scratch must grow with nesting, never with the number
// of successive writes or retries in a transaction.
func checkEnqueuePathsReleased(t *testing.T, tr *Tree) {
	t.Helper()
	if tr.enqPathTop != 0 {
		t.Fatalf("%d enqueue paths still in use after Put", tr.enqPathTop)
	}
	for _, path := range tr.enqPathStack {
		for _, lv := range path {
			if lv.buf != nil {
				t.Fatalf("released enqueue path retained page %d", lv.id)
			}
		}
	}
}

// A child drain splits while receiving the last put, before its
// matching delete. Both must re-enter the root, in that order.
func TestReserveNestedTrigger(t *testing.T) {
	for _, fullest := range []bool{false, true} {
		t.Run(fmt.Sprintf("fullest=%v", fullest), func(t *testing.T) {
			cfg := node.Config{PageSize: 4096, GroupTarget: 16, BufferReserve: 3891, DrainFullest: fullest}
			mp := newMemPager()
			tr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchBuffered{}, 0, mp, nil)
			oracle := make(map[string]string)
			prefix := strings.Repeat("x", 180)
			key := func(i int) string { return fmt.Sprintf("%s%04d", prefix, i) }
			for i := range 12 {
				oracle[key(i)] = strings.Repeat("v", 1500)
			}
			if err := tr.Load(sortedSource(oracle)); err != nil {
				t.Fatal(err)
			}
			put := func(i, size int) {
				t.Helper()
				v := strings.Repeat("v", size)
				if err := tr.Put([]byte(key(i)), []byte(v)); err != nil {
					t.Fatal(err)
				}
				oracle[key(i)] = v
			}
			for i := 12; i <= 14; i++ {
				put(i, 1500)
			}
			if ok, err := tr.Delete([]byte(key(14))); !ok || err != nil {
				t.Fatalf("delete: %v, %v", ok, err)
			}
			delete(oracle, key(14))
			before := tr.structGen
			put(15, 5000)
			if tr.structGen == before {
				t.Fatal("missed nested split")
			}
			checkOracle(t, tr, oracle, rand.New(rand.NewPCG(123, 123)))
			auditConservation(t, tr, mp)
		})
	}
}

func TestReserveSortedLoad(t *testing.T) {
	for _, n := range []int{160, 3200} {
		cfg := node.Config{PageSize: 4096, GroupTarget: 16, BufferReserve: 3891}
		mp := newMemPager()
		tr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchBuffered{}, 0, mp, nil)
		oracle := make(map[string]string)
		for i := range n {
			oracle[fmt.Sprintf("key/%06d", i)] = strings.Repeat("x", 900)
		}
		if err := tr.Load(sortedSource(oracle)); err != nil {
			t.Fatal(err)
		}
		branches := 0
		walkBuffered(t, tr, func(b []byte, _ []node.ChainPage) {
			branches++
			// Even ignoring the prefix and heap, the 20-byte header,
			// directory sentinel and ten bytes per separator must fit.
			if got := node.Count(b); got > (4096-3891-22)/10 {
				t.Fatalf("n=%d: %d separators consumed the reserved gap", n, got)
			}
		})
		if branches < 3 {
			t.Fatalf("n=%d: only %d branches, expected several fills", n, branches)
		}
		checkOracle(t, tr, oracle, rand.New(rand.NewPCG(11, 12)))
	}
}

// TestLoadDifferential: a bulk-loaded tree reads identically to one
// built by puts of the same pairs — walk, Get, absent probes, and
// forward/backward cursor scans with seeks — across layouts, shapes,
// and sizes from empty through multi-level; and it is denser.
func TestLoadDifferential(t *testing.T) {
	for _, lc := range allTreeLayouts() {
		for _, sh := range loadShapes() {
			for _, n := range []int{0, 1, 7, 300, 6000} {
				name := fmt.Sprintf("%s/%s/n%d", lc.name, sh.name, n)
				t.Run(name, func(t *testing.T) {
					rng := rand.New(rand.NewPCG(uint64(n), 7))
					cfg := sh.cfg()
					oracle := map[string]string{}
					for i := 0; i < n; i++ {
						oracle[string(sh.key(rng, i))] = string(sh.val(rng, i))
					}
					// The put-built reference, in seeded orders: every
					// order is a valid write sequence, and fixed ones keep
					// a split fault reproducible on every run — at the
					// cost of the per-run variety Go's map order gave,
					// which a small sweep of orders at the largest size
					// stands in for.
					keys := make([]string, 0, len(oracle))
					for k := range oracle {
						keys = append(keys, k)
					}
					slices.Sort(keys)
					orders := uint64(1)
					if n == 6000 {
						orders = 3
					}
					var ref *Tree
					for seed := uint64(0); seed < orders; seed++ {
						order := slices.Clone(keys)
						rand.New(rand.NewPCG(uint64(n), 11+seed)).Shuffle(len(order), func(i, j int) { order[i], order[j] = order[j], order[i] })
						mp := newMemPager()
						ref = NewWriter(cfg, lc.leaf, lc.branch, 0, mp, nil)
						for _, k := range order {
							if err := ref.Put([]byte(k), []byte(oracle[k])); err != nil {
								t.Fatalf("order %d: %v", seed, err)
							}
						}
					}
					// The loaded tree.
					ml := newMemPager()
					ld := NewWriter(cfg, lc.leaf, lc.branch, 0, ml, nil)
					if err := ld.Load(sortedSource(oracle)); err != nil {
						t.Fatalf("Load: %v", err)
					}
					if n > 0 && ml.windowRuns == 0 {
						t.Fatal("load drew no window runs")
					}
					checkAgainst(t, ld, oracle, rng)
					// The depth witnesses: the builder's level paths
					// (finalize, head promotion, remainder handling at
					// the end) are layout-agnostic and must run over
					// several pages per level — the fat-key shape under
					// the plain branch stacks four levels; the segregated
					// branch's shared-prefix fanout puts multi-page upper
					// levels beyond 100k entries, so it is held to depth
					// three (one root over several level-1 pages).
					if n == 6000 {
						want := 0
						switch {
						case sh.name == "fatkeys" && lc.branch.Type() == (node.BranchPlain{}).Type():
							want = 4
						case sh.name == "deep":
							want = 3
						}
						if d := treeDepth(t, ld); want > 0 && d < want {
							t.Fatalf("%s reached depth %d, want >= %d: the loader's multi-level paths are unexercised", sh.name, d, want)
						}
					}
					if n == 0 {
						if ld.root != 0 {
							t.Fatal("empty load left a root")
						}
						return
					}
					scanCompare(t, ref, ld, oracle, rng)
					// Density: the loaded tree never uses more pages
					// than the put-built one (fresh runs excluded: count
					// reachable pages). Not comparable for buffered
					// branches (the put-built tree still holds undrained
					// messages whose extents are not written yet) nor for
					// long shared-prefix keys, where in-place group growth
					// past the configured target packs the put-built
					// leaves denser than the target cadence the loader
					// honours.
					longKeys := sh.name == "fatkeys" || sh.name == "prefixchain" || sh.name == "heavysep" ||
						sh.name == "heavykeys" || sh.name == "heavyovf"
					if lc.branch.Type() != (node.BranchBuffered{}).Type() && !longKeys {
						if rp, lp := reachablePages(t, ref), reachablePages(t, ld); lp > rp {
							t.Fatalf("loaded tree uses %d pages, put-built %d", lp, rp)
						}
					}
					// Conservation on the pager, both directions: every
					// allocated page is reachable or retired, and no
					// retired page is reachable — an over-retire frees a
					// referenced page the moment reclamation reuses it.
					reach := reachableSet(t, ld)
					for id := node.UnitID(1); id < ml.next; id++ {
						if !reach[id] && ml.retired[id] == 0 {
							t.Fatalf("page %d allocated by the load is neither reachable nor retired", id)
						}
						if reach[id] && ml.retired[id] > 0 {
							t.Fatalf("page %d is both reachable and retired", id)
						}
					}
				})
			}
		}
	}
}

// scanCompare walks both trees with cursors — forward from First,
// backward from Last, and from SeekGE/SeekLT at random probes — and
// requires identical key/value sequences.
func scanCompare(t *testing.T, a, b *Tree, oracle map[string]string, rng *rand.Rand) {
	t.Helper()
	keys := make([]string, 0, len(oracle))
	for k := range oracle {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	// The buffered tree's backward walk is stateless (a predecessor
	// search per step); a full 6000-entry reverse scan on it costs
	// seconds and adds nothing over a bounded one, so backward walks
	// stop after backCap steps when the reference is buffered.
	backCap := 1 << 30
	if a.bb != nil {
		backCap = 256
	}
	step := func(ca, cb *Cursor, fwd bool, label string) {
		for i := 0; ; i++ {
			if !fwd && i >= backCap {
				return
			}
			if ca.Valid() != cb.Valid() {
				t.Fatalf("%s: validity diverges at step %d (ref %v, loaded %v)", label, i, ca.Valid(), cb.Valid())
			}
			if !ca.Valid() {
				if ca.Err() != nil || cb.Err() != nil {
					t.Fatalf("%s: cursor error ref=%v loaded=%v", label, ca.Err(), cb.Err())
				}
				return
			}
			if !bytes.Equal(ca.Key(), cb.Key()) {
				t.Fatalf("%s: keys diverge at step %d: ref %q loaded %q", label, i, ca.Key(), cb.Key())
			}
			va, ea := ca.Value()
			vb, eb := cb.Value()
			if ea != nil || eb != nil || !bytes.Equal(va, vb) {
				t.Fatalf("%s: values diverge at %q: %v %v", label, ca.Key(), ea, eb)
			}
			if fwd {
				ca.Next()
				cb.Next()
			} else {
				ca.Prev()
				cb.Prev()
			}
		}
	}
	ca, cb := a.Cursor(), b.Cursor()
	ca.First()
	cb.First()
	step(ca, cb, true, "first-forward")
	ca.Last()
	cb.Last()
	step(ca, cb, false, "last-backward")
	for i := 0; i < 24; i++ {
		var probe []byte
		if i%2 == 0 && len(keys) > 0 {
			probe = []byte(keys[rng.IntN(len(keys))])
		} else {
			probe = []byte(fmt.Sprintf("%016x", rng.Uint64()))
		}
		ca.SeekGE(probe)
		cb.SeekGE(probe)
		step(ca, cb, true, fmt.Sprintf("seekge %q", probe))
		ca.SeekLT(probe)
		cb.SeekLT(probe)
		step(ca, cb, false, fmt.Sprintf("seeklt %q", probe))
	}
}

// reachablePages counts pages reachable from the root, extents
// included.
func reachablePages(t *testing.T, tr *Tree) int { return len(reachableSet(t, tr)) }

func reachableSet(t *testing.T, tr *Tree) map[node.UnitID]bool {
	t.Helper()
	// One audit-side walk serves every helper: reachable (drop_test)
	// is the canonical copy, deliberately independent of the
	// production visit — a shared enumerator would let a production
	// gap hide in its own oracle.
	set := map[node.UnitID]bool{}
	for id := range reachable(t, tr) {
		set[id] = true
	}
	return set
}

// TestLoadFallback: a provider without windows serves the load through
// AllocRun with identical results.
func TestLoadFallback(t *testing.T) {
	cfg := node.Config{PageSize: 4096, GroupTarget: 16}
	oracle := map[string]string{}
	rng := rand.New(rand.NewPCG(3, 3))
	for i := 0; i < 2000; i++ {
		oracle[fmt.Sprintf("k%08d", rng.IntN(1<<20))] = fmt.Sprintf("v%d", i)
	}
	mp := newMemPager()
	mp.noWindows = true
	tr := NewWriter(cfg, node.LeafSegregated{}, node.BranchSegregated{}, 0, mp, nil)
	if err := tr.Load(sortedSource(oracle)); err != nil {
		t.Fatal(err)
	}
	if mp.windowRuns != 0 {
		t.Fatal("fallback provider granted windows")
	}
	checkAgainst(t, tr, oracle, rng)
}

// TestLoadReplaces: loading over a populated tree drops the old
// contents (retired, not leaked) and installs the new.
func TestLoadReplaces(t *testing.T) {
	cfg := node.Config{PageSize: 4096, GroupTarget: 16, InlineT: 64}
	mp := newMemPager()
	tr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchPlain{}, 0, mp, nil)
	old := map[string]string{}
	for i := 0; i < 1500; i++ {
		old[fmt.Sprintf("old%06d", i)] = string(bytes.Repeat([]byte{'x'}, 100)) // value extents
	}
	for k, v := range old {
		if err := tr.Put([]byte(k), []byte(v)); err != nil {
			t.Fatal(err)
		}
	}
	oldReach := reachableSet(t, tr)
	mp.commitAll()
	fresh := map[string]string{}
	for i := 0; i < 900; i++ {
		fresh[fmt.Sprintf("new%06d", i)] = fmt.Sprintf("v%d", i)
	}
	if err := tr.Load(sortedSource(fresh)); err != nil {
		t.Fatal(err)
	}
	checkAgainst(t, tr, fresh, rand.New(rand.NewPCG(1, 1)))
	for id := range oldReach {
		if mp.retired[id] != 1 {
			t.Fatalf("old page %d retired %d times, want exactly once", id, mp.retired[id])
		}
	}
}

// TestLoadUnsorted: an out-of-order or duplicate key fails with
// ErrUnsorted and poisons the tree.
func TestLoadUnsorted(t *testing.T) {
	cfg := node.Config{PageSize: 4096, GroupTarget: 16}
	for _, seq := range [][]string{{"b", "a"}, {"a", "a"}, {"", ""}, {"a", "b", "b"}} {
		mp := newMemPager()
		tr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchPlain{}, 0, mp, nil)
		i := 0
		src := func() ([]byte, []byte, bool, error) {
			if i == len(seq) {
				return nil, nil, false, nil
			}
			i++
			return []byte(seq[i-1]), []byte("v"), true, nil
		}
		err := tr.Load(src)
		if !errors.Is(err, ErrUnsorted) {
			t.Fatalf("seq %q: err %v, want ErrUnsorted", seq, err)
		}
		if tr.Poisoned() == nil {
			t.Fatalf("seq %q: tree not poisoned after a failed load", seq)
		}
	}
}

// TestLoadSourceError: a source error surfaces verbatim and poisons.
func TestLoadSourceError(t *testing.T) {
	cfg := node.Config{PageSize: 4096, GroupTarget: 16}
	mp := newMemPager()
	tr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchPlain{}, 0, mp, nil)
	boom := errors.New("boom")
	i := 0
	src := func() ([]byte, []byte, bool, error) {
		i++
		if i > 500 {
			return nil, nil, false, boom
		}
		return []byte(fmt.Sprintf("k%06d", i)), []byte("v"), true, nil
	}
	if err := tr.Load(src); !errors.Is(err, boom) {
		t.Fatalf("err %v, want the source's", err)
	}
	if tr.Poisoned() == nil {
		t.Fatal("tree not poisoned")
	}
}

// TestLoadReadOnly: Load through a read view is refused.
func TestLoadReadOnly(t *testing.T) {
	cfg := node.Config{PageSize: 4096, GroupTarget: 16}
	tr := NewReader(cfg, node.LeafInterleaved{}, node.BranchPlain{}, 0, newMemPager())
	if err := tr.Load(sortedSource(map[string]string{"a": "b"})); !errors.Is(err, ErrReadOnly) {
		t.Fatalf("err %v, want ErrReadOnly", err)
	}
}

// TestLoadSuffixBounds: on a suffixed tree the loaded branch pages
// carry exact bounds — the union of their children's — so a
// changed-since scan prunes correctly.
func TestLoadSuffixBounds(t *testing.T) {
	for _, lc := range []layoutCase{
		// The plain branch stores separators whole: with late-diverging
		// keys its level-1 pages fill and finalize mid-stream, so the
		// exact-bounds recompute of CLOSED pages runs, not only the
		// last page per level. The segregated branch compresses the
		// shared prefix away and covers the sparse-level path.
		{"seg-plain", node.LeafSegregated{}, node.BranchPlain{}},
		{"seg-segb", node.LeafSegregated{}, node.BranchSegregated{}},
	} {
		t.Run(lc.name, func(t *testing.T) {
			testLoadSuffixBounds(t, lc)
		})
	}
}

func testLoadSuffixBounds(t *testing.T, lc layoutCase) {
	cfg := node.Config{PageSize: 4096, GroupTarget: 16, SuffixWidth: 8}
	mp := newMemPager()
	tr := NewWriter(cfg, lc.leaf, lc.branch, 0, mp, nil)
	oracle := map[string]string{}
	rng := rand.New(rand.NewPCG(9, 9))
	// Keys long enough that level-1 branch pages fill and finalize
	// mid-stream: the bounds of a finalized page must be exact, not
	// only the last page's on each level.
	for i := 0; i < 5000; i++ {
		var suf [8]byte
		for j := range suf {
			suf[j] = byte(rng.Uint32())
		}
		oracle[fmt.Sprintf("%srow%06d/%s", strings.Repeat("s", 120), rng.IntN(3000), suf[:])] = "v"
	}
	if err := tr.Load(sortedSource(oracle)); err != nil {
		t.Fatal(err)
	}
	// Every branch's bounds must cover every child's.
	var rec func(id node.UnitID)
	rec = func(id node.UnitID) {
		b := tr.r.Run(id, tr.runUnits)
		if node.TypeOf(b) == tr.leaf.Type() {
			return
		}
		pmn, pmx := node.SuffixBounds(&tr.cfg, b)
		var kb []byte
		var kids []node.UnitID
		kids = append(kids, tr.branch.Ptr0(&tr.cfg, b))
		decodeSeps(tr.branch, &tr.cfg, b, &kb, func(s node.Sep) { kids = append(kids, s.Ptr) })
		for _, k := range kids {
			cmn, cmx := node.SuffixBounds(&tr.cfg, tr.r.Run(k, tr.runUnits))
			if bytes.Compare(cmn[:], pmn[:]) < 0 || bytes.Compare(cmx[:], pmx[:]) > 0 {
				t.Fatalf("branch %d bounds [%x,%x] do not cover child %d [%x,%x]", id, pmn, pmx, k, cmn, cmx)
			}
			rec(k)
		}
	}
	rec(tr.root)
}

// TestLoadLifecycle covers the load's contract edges: a poisoned tree
// refuses further loads; an open cursor and an armed descent hint do
// not survive a Load (generation guard); the empty key is a legal
// first key; and a source may replace an empty-keyed tree repeatedly.
func TestLoadLifecycle(t *testing.T) {
	cfg := node.Config{PageSize: 4096, GroupTarget: 16}
	// Poisoned: a failed load leaves only the rollback; a second Load
	// must refuse through the gate, not run.
	mp := newMemPager()
	tr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchPlain{}, 0, mp, nil)
	i := 0
	bad := func() ([]byte, []byte, bool, error) {
		i++
		switch i {
		case 1:
			return []byte("b"), []byte("1"), true, nil
		case 2:
			return []byte("a"), []byte("2"), true, nil
		}
		return nil, nil, false, nil
	}
	if err := tr.Load(bad); !errors.Is(err, ErrUnsorted) {
		t.Fatalf("unsorted load: %v", err)
	}
	if err := tr.Load(sortedSource(map[string]string{"a": "2"})); !errors.Is(err, ErrPoisoned) {
		t.Fatalf("load on a poisoned tree: %v, want ErrPoisoned", err)
	}
	// Cursor and hint invalidation.
	mp2 := newMemPager()
	tr2 := NewWriter(cfg, node.LeafInterleaved{}, node.BranchPlain{}, 0, mp2, nil)
	first := map[string]string{}
	for i := 0; i < 500; i++ {
		first[fmt.Sprintf("k%06d", i)] = "v1"
	}
	if err := tr2.Load(sortedSource(first)); err != nil {
		t.Fatal(err)
	}
	c := tr2.Cursor()
	if !c.First() {
		t.Fatal("cursor on loaded tree")
	}
	if _, ok, err := tr2.Get([]byte("k000100")); !ok || err != nil {
		t.Fatal("warm get")
	}
	second := map[string]string{"": "empty", "z": "v2"} // empty first key is legal
	if err := tr2.Load(sortedSource(second)); err != nil {
		t.Fatalf("load with empty first key: %v", err)
	}
	if c.Valid() {
		t.Fatal("cursor survived a Load")
	}
	if c.Next() {
		t.Fatal("cursor stepped after a Load")
	}
	checkAgainst(t, tr2, second, rand.New(rand.NewPCG(2, 2)))
	if v, ok, err := tr2.Get([]byte("")); err != nil || !ok || string(v) != "empty" {
		t.Fatalf("empty key after load: %q %v %v", v, ok, err)
	}
}

// TestLoadDropFailurePoisons: a Load over contents whose Drop walk
// fails (unreadable old page) surfaces the error and poisons the tree.
func TestLoadDropFailurePoisons(t *testing.T) {
	cfg := node.Config{PageSize: 4096, GroupTarget: 16}
	mp := newMemPager()
	tr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchPlain{}, 0, mp, nil)
	old := map[string]string{}
	for i := 0; i < 2000; i++ {
		old[fmt.Sprintf("k%06d", i)] = "v"
	}
	if err := tr.Load(sortedSource(old)); err != nil {
		t.Fatal(err)
	}
	// Corrupt an interior page's type byte: the drop walk must fail.
	b := tr.r.Run(tr.root, tr.runUnits)
	if node.TypeOf(b) == tr.leaf.Type() {
		t.Fatal("harness: tree too small for an interior page")
	}
	kid := tr.branch.Ptr0(&tr.cfg, b)
	mp.arenaAt(kid)[0] = 0x7f
	if err := tr.Load(sortedSource(map[string]string{"a": "b"})); err == nil {
		t.Fatal("load succeeded over a failing drop")
	}
	if tr.Poisoned() == nil {
		t.Fatal("tree not poisoned after a failed drop")
	}
}

// TestLoadOverflowReplaceRetiresOnce: loading over overflow-key
// contents retires every old page exactly once — separator extents
// included; a separator sharing its extent with a leaf entry would
// double-retire it here.
func TestLoadOverflowReplaceRetiresOnce(t *testing.T) {
	cfg := node.Config{PageSize: 4096, GroupTarget: 16, InlineT: 64}
	mp := newMemPager()
	tr := NewWriter(cfg, node.LeafSegregated{}, node.BranchSegregated{}, 0, mp, nil)
	old := map[string]string{}
	for i := 0; i < 1200; i++ {
		old[strings.Repeat("K", 80)+fmt.Sprintf("/%06d", i)] = "v"
	}
	if err := tr.Load(sortedSource(old)); err != nil {
		t.Fatal(err)
	}
	oldReach := reachableSet(t, tr)
	mp.commitAll()
	if err := tr.Load(sortedSource(map[string]string{"a": "b"})); err != nil {
		t.Fatal(err)
	}
	for id := range oldReach {
		if mp.retired[id] != 1 {
			t.Fatalf("old page %d retired %d times, want exactly once", id, mp.retired[id])
		}
	}
}

// TestLoadAvoidsIntraLogicalKeySeparators verifies that Tree.Load
// chooses distinct-logical-key leaf boundaries in both addEntry (inline
// values) and finish (ValExt entries whose raw size stays below target
// until finish flushes level 0), falling back cleanly when one logical
// key's versions fill an entire leaf.
func TestLoadAvoidsIntraLogicalKeySeparators(t *testing.T) {
	const w = 13
	suffix := func(v int) string {
		var b [w]byte
		for i := w - 1; i >= 0; i-- {
			b[i] = byte(v)
			v >>= 8
		}
		return string(b[:])
	}
	for _, valSize := range []int{48, 3000} {
		t.Run(fmt.Sprintf("val=%d", valSize), func(t *testing.T) {
			cfg := node.Config{PageSize: 4096, GroupTarget: 8, SuffixWidth: w, Checksums: true}
			mp := newMemPager()
			tr := NewWriter(cfg, node.LeafSegregated{}, node.BranchSegregated{}, 0, mp, nil)
			val := strings.Repeat("V", valSize)
			m := map[string]string{}
			for lk := 0; lk < 60; lk++ {
				p := fmt.Sprintf("/db/1/c/2/d/%08d", lk) // 20-byte logical prefix
				for v := 0; v < 5; v++ {
					m[p+suffix(v)] = val
				}
			}
			if err := tr.Load(sortedSource(m)); err != nil {
				t.Fatal(err)
			}
			var walk func(id node.UnitID)
			walk = func(id node.UnitID) {
				b := tr.r.Run(id, tr.runUnits)
				if node.TypeOf(b) == tr.leaf.Type() {
					return
				}
				var kb []byte
				if err := tr.branch.DecodeAll(&tr.cfg, b, &kb, func(s node.Sep) {
					if len(s.Key) > 20 {
						t.Fatalf("Load promoted suffix-bearing separator len %d (%x)", len(s.Key), s.Key)
					}
				}); err != nil {
					t.Fatal(err)
				}
				kids, err := tr.branch.AppendChildren(&tr.cfg, b, nil)
				if err != nil {
					t.Fatal(err)
				}
				for _, kid := range kids {
					walk(kid)
				}
			}
			walk(tr.Root())
		})
	}
}
