package tree

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/greatliontech/pando/internal/node"
)

// Four versions per 24-byte logical key. The 13-byte suffix sorts newer
// versions first. Vary its last byte too, beyond the page summary.
func indexKey(id, version int) []byte {
	k := make([]byte, 37)
	copy(k, "/tenant/")
	binary.BigEndian.PutUint64(k[8:], uint64(id))
	binary.BigEndian.PutUint64(k[16:], uint64(id)*0xd6e8feb86659fd93)
	k[24], k[36] = ^byte(version/2), ^byte(version)
	return k
}

// Stop at an actual full-depth chain, before the next drain. For the
// oracle, repeatedly overwrite and delete a small set of leaf keys so
// the same key competes across runs and within a run.
func deepIndex(tb testing.TB, rows int, model map[string]string) *Tree {
	tb.Helper()
	tr, _ := buildDeepIndex(tb, rows, model, 0)
	return tr
}

// Both deep benchmarks use the same stream, including its last partial
// in-page run, even across layouts with different separator costs.
const deepBenchmarkPuts = 1152

// A fixed put count pins the scattered-write trace even when recording
// a model. Require full depth at that exact point, without adapting the
// workload to the page layout. Return the original sidecars newest first.
func buildDeepIndex(tb testing.TB, rows int, model map[string]string, fixedPuts int) (*Tree, []node.ChainPage) {
	tb.Helper()
	cfg := node.Config{PageSize: 8192, GroupTarget: 16, SuffixWidth: 13,
		SpillDepth: 8, BufferFence: true, DrainFullest: true, Checksums: true}
	mp := newBenchMemPager()
	leaf, branch := node.LeafSegregated{}, node.BranchBuffered{}
	tr := NewWriter(cfg, leaf, branch, 0, mp, nil)
	i := 0
	var val [12]byte
	if err := tr.Load(func() ([]byte, []byte, bool, error) {
		if i == rows*4 {
			return nil, nil, false, nil
		}
		k := indexKey(i/4, 4-i%4)
		i++
		if model != nil {
			model[string(k)] = string(val[:])
		}
		return k, val[:], true, nil
	}); err != nil {
		tb.Fatal(err)
	}
	mp.commitAll()
	tr = NewWriter(cfg, leaf, branch, tr.Root(), mp, nil)
	steps, checkEvery := 4096, 32
	if fixedPuts > 0 {
		steps, checkEvery = fixedPuts, fixedPuts
	}
	mixed := model != nil && fixedPuts == 0
	for step := 1; step <= steps; step++ {
		id := (step*114007 + 5131) % rows
		k := indexKey(id, 5+step%2)
		if mixed && step%3 != 0 {
			k = indexKey((step%29)*rows/29, 4)
		}
		if mixed && step%5 == 0 {
			_, exists := model[string(k)]
			if ok, err := tr.Delete(k); err != nil || ok != exists {
				tb.Fatalf("Delete(%x) = %v, %v; want %v", k, ok, err, exists)
			}
			delete(model, string(k))
		} else {
			binary.BigEndian.PutUint64(val[:], uint64(step))
			if model != nil {
				model[string(k)] = string(val[:])
			}
			if err := tr.Put(k, val[:]); err != nil {
				tb.Fatal(err)
			}
		}
		if step%checkEvery != 0 {
			continue
		}
		root := mp.Run(tr.Root(), tr.runUnits)
		head, linked, err := branch.Sidecar(&cfg, root)
		if err != nil {
			tb.Fatal(err)
		}
		if !linked {
			continue
		}
		chain, err := tr.chain(tr.Root(), head)
		if err != nil {
			tb.Fatal(err)
		}
		n, err := branch.BufferCount(&cfg, root)
		if err != nil {
			tb.Fatal(err)
		}
		if len(chain) == cfg.SpillDepth && n > 0 {
			mp.commitAll()
			return NewReader(cfg, leaf, branch, tr.Root(), mp), chain
		}
	}
	tb.Fatalf("did not reach eight sidecars and a populated in-page run in %d steps", steps)
	return nil, nil
}

func TestDeepSidecarCursor(t *testing.T) {
	const rows = 1024
	model := make(map[string]string)
	tr := deepIndex(t, rows, model)
	c := tr.Cursor()
	for _, filtered := range []bool{false, true} {
		want := slices.Sorted(maps.Keys(model))
		if filtered {
			lo, hi := indexKey(9, 4), indexKey(rows-9, 2)
			minS, maxS := indexKey(0, 4)[24:], indexKey(0, 2)[24:]
			c.SetBounds(lo, hi)
			c.SetSuffixBounds(minS, maxS)
			want = slices.DeleteFunc(want, func(k string) bool {
				return k < string(lo) || k >= string(hi) || k[24:] < string(minS) || k[24:] > string(maxS)
			})
		}
		check := func(ok bool, i int) {
			t.Helper()
			if c.Err() != nil || ok != c.Valid() || ok != (0 <= i && i < len(want)) {
				t.Fatalf("position %d/%d: ok=%v valid=%v err=%v", i, len(want), ok, c.Valid(), c.Err())
			}
			if ok {
				v, err := c.Value()
				if err != nil || string(c.Key()) != want[i] || string(v) != model[want[i]] {
					t.Fatalf("at %d: %x=%x (%v), want %x=%x", i, c.Key(), v, err, want[i], model[want[i]])
				}
			}
		}
		check(c.Last(), len(want)-1)
		for i := len(want) - 2; i >= -1; i-- {
			check(c.Prev(), i)
			if i >= 0 && i%7 == 0 {
				check(c.Next(), i+1)
				check(c.Prev(), i)
			}
		}
		check(c.First(), 0)
		for i := 1; i <= len(want); i++ {
			check(c.Next(), i)
		}
		for id := 0; id <= rows; id++ {
			// Probe both sides of version 4, including masked predecessors.
			for _, version := range []int{3, 4} {
				k := indexKey(id, version)
				i, _ := slices.BinarySearch(want, string(k))
				check(c.SeekLT(k), i-1)
				check(c.SeekGE(k), i)
				if i < len(want) {
					j := i + 1
					for j < len(want) && want[j][:24] == want[i][:24] {
						j++
					}
					check(c.NextLogical(), j)
				}
			}
		}
	}
}

// Both cursors use the same tree's chain scratch. The root sidecar
// competes with a newer-in-its-branch but globally older child message.
// Repeated positioning must retain this priority after either cursor
// merges its root and re-routes through the two different child chains.
func TestSidecarCursorSharedTree(t *testing.T) {
	cfg := node.Config{PageSize: 4096, GroupTarget: 4, SpillDepth: 1}
	mp := newMemPager()
	bl, ll := node.BranchBuffered{}, node.LeafInterleaved{}
	leaf := func(key string) node.UnitID {
		id, page := mp.AllocRun(1)
		if ll.Build(&cfg, page, []node.Entry{{Key: []byte(key), Val: []byte("leaf")}}) != 1 {
			t.Fatal("build leaf")
		}
		return id
	}
	branch := func(left, right node.UnitID, sep, old, fresh string) node.UnitID {
		id, page := mp.AllocRun(1)
		sid, side := mp.AllocRun(1)
		node.InitSidecar(&cfg, side)
		if bl.Build(&cfg, page, []node.Sep{{Key: []byte(sep), Ptr: right}}, left) != 1 ||
			!setSidecar(bl, &cfg, page, side, sid) ||
			!appendMessage(bl, &cfg, page, node.Msg{Op: opPut, Key: []byte(old), Val: []byte(sep)}) ||
			!spillMessage(bl, &cfg, page, side, &node.Scratch{}, node.Msg{Op: opPut, Key: []byte(fresh), Val: []byte(sep)}) {
			t.Fatal("build branch", sep)
		}
		return id
	}
	left := branch(leaf(""), leaf("h"), "h", "b", "j")
	right := branch(leaf("m"), leaf("v"), "v", "s", "x")
	root := branch(left, right, "m", "j", "s")
	mp.commitAll()
	tr := NewReader(cfg, ll, bl, root, mp)
	a, b := tr.Cursor(), tr.Cursor()
	check := func(c *Cursor, ok bool, key, val string) {
		t.Helper()
		v, err := c.Value()
		if !ok || c.Key() == nil || string(c.Key()) != key || err != nil || string(v) != val {
			t.Fatalf("got %q=%q (%v, %v), want %q=%q", c.Key(), v, err, c.Err(), key, val)
		}
	}
	for range 8 {
		check(a, a.SeekGE([]byte("j")), "j", "m")
		check(b, b.SeekLT([]byte("v")), "s", "m")
		check(a, a.Next(), "m", "leaf")
		check(b, b.Prev(), "m", "leaf")
		check(b, b.Prev(), "j", "m")
		check(a, a.Next(), "s", "m")
		check(b, b.Prev(), "h", "leaf")
		check(a, a.Next(), "v", "leaf")
		check(b, b.Prev(), "b", "h")
		check(a, a.Next(), "x", "v")
		check(b, b.Prev(), "", "leaf")
	}
}

// A sidecar-only put must stay borrowed through both positioning
// directions and the transition to a cached, multi-seek view.
func TestSidecarCursorLifetime(t *testing.T) {
	tr := deepIndex(t, 4096, nil)
	root := tr.r.Run(tr.Root(), tr.runUnits)
	chain := chainOf(t, tr, root)
	tail := tr.r.Run(chain[len(chain)-1], tr.runUnits)
	msg, err := node.SidecarAt(&tr.cfg, tail, 0)
	if err != nil || len(msg.Val) != 12 {
		t.Fatalf("tail message: %v, %v", msg, err)
	}
	r := newPageCountReader(tr.r)
	tr = NewReader(tr.cfg, tr.leaf, tr.branch, tr.Root(), r)
	c := tr.Cursor()
	above := append(bytes.Clone(msg.Key), 0)
	check := func(ok bool) {
		t.Helper()
		if !ok || !bytes.Equal(c.Key(), msg.Key) {
			t.Fatalf("got %x, %v; want %x", c.Key(), c.Err(), msg.Key)
		}
		v, err := c.Value()
		if err != nil || len(v) != len(msg.Val) || &v[0] != &msg.Val[0] {
			t.Fatalf("lost sidecar borrow: %x, %v", v, err)
		}
	}
	check(c.SeekLT(above))
	for _, id := range chain {
		if n := r.reads[id]; n != 1 {
			t.Fatalf("initial predecessor read sidecar %d %d times", id, n)
		}
	}
	if len(c.mc.runs) < len(chain) || len(c.mc.lv[0].merged) != 0 {
		t.Fatal("initial seek materialized the chain")
	}
	for range 2048 {
		check(c.SeekGE(msg.Key))
	}
	check(c.SeekLT(above))
	if len(c.mc.lv[0].merged) == 0 {
		t.Fatal("repeated seeks never amortized the chain")
	}
	// Reset hides old stack slots. Release must scrub their full capacity
	// even if no subsequent positioning touched them.
	c.Reset(tr)
	c.ReleasePages()
	m := c.mcPool
	for _, lv := range m.lv[:cap(m.lv)] {
		if lv.page != nil {
			t.Fatal("retained branch after release")
		}
		for _, x := range lv.merged[:cap(lv.merged)] {
			if x.Key != nil || x.Val != nil {
				t.Fatal("retained merged message after release")
			}
		}
	}
	for _, s := range m.runs[:cap(m.runs)] {
		if s.run.page != nil || s.run.t != nil || s.run.msgs != nil || s.cur.Key != nil || s.prev.Key != nil {
			t.Fatal("retained run after release")
		}
	}
}

// A backward search verifies only the prefix it can return. Forward
// steps can extend that prefix past an entry skipped by the filter;
// switching back must check the extended prefix for disorder.
func TestMergeCursorReverseAfterFilteredAdvance(t *testing.T) {
	cfg := node.Config{PageSize: 4096, GroupTarget: 8, SuffixWidth: 1}
	mp := newMemPager()
	ll, bl := node.LeafInterleaved{}, node.BranchBuffered{}
	id, leaf := mp.AllocRun(1)
	var entries []node.Entry
	for _, k := range []string{"b1", "d1", "f1", "h0", "j1"} {
		entries = append(entries, node.Entry{Key: []byte(k)})
	}
	if ll.Build(&cfg, leaf, entries) != len(entries) || node.Groups(leaf) != 1 {
		t.Fatal("expected a single leaf group")
	}
	root, page := mp.AllocRun(1)
	bl.Build(&cfg, page, nil, id)
	mn, mx := node.SuffixBounds(&cfg, leaf)
	node.WidenSuffixBoundsPair(&cfg, page, mn, mx)
	if !appendMessage(bl, &cfg, page, node.Msg{Op: opPut, Key: []byte("z1")}) {
		t.Fatal("build buffered root")
	}
	mp.commitAll()
	at := bytes.Index(leaf, []byte("h0"))
	if at < 0 {
		t.Fatal("missing filtered key")
	}
	for _, corrupt := range []bool{false, true} {
		if corrupt {
			leaf[at] = 'a'
		}
		c := NewReader(cfg, ll, bl, root, mp).Cursor()
		c.SetSuffixBounds([]byte("1"), []byte("1"))
		if !c.SeekLT([]byte("c1")) || string(c.Key()) != "b1" {
			t.Fatalf("seek: %q, %v", c.Key(), c.Err())
		}
		for _, k := range []string{"d1", "f1", "j1"} {
			if !c.Next() || string(c.Key()) != k {
				t.Fatalf("advance to %s: %q, %v", k, c.Key(), c.Err())
			}
		}
		if corrupt {
			if c.Prev() || !errors.Is(c.Err(), node.ErrStructure) {
				t.Fatalf("accepted disordered group: %q, %v", c.Key(), c.Err())
			}
		} else if !c.Prev() || string(c.Key()) != "f1" {
			t.Fatalf("clean predecessor: %q, %v", c.Key(), c.Err())
		}
	}
}

// A stale cursor must refuse even absolute positioning before consulting
// the new root. A read fault there must not mask the invalidation.
func TestSidecarCursorInvalidation(t *testing.T) {
	rd := deepIndex(t, 1024, nil)
	mp := rd.r.(*memPager)
	tr := NewWriter(rd.cfg, rd.leaf, rd.branch, rd.Root(), mp, nil)
	first, last, ge, lt := tr.Cursor(), tr.Cursor(), tr.Cursor(), tr.Cursor()
	key := indexKey(512, 4)
	for _, c := range []*Cursor{first, last, ge, lt} {
		if !c.SeekGE(key) || c.mc == nil {
			t.Fatalf("expected a positioned buffered cursor: %v", c.Err())
		}
	}
	if err := tr.Put(key, []byte("new")); err != nil {
		t.Fatal(err)
	}
	if tr.Root() == rd.Root() {
		t.Fatal("mutation did not replace the committed root")
	}
	mp.verifyErr[tr.Root()] = node.DigestError("new root")
	check := func(c *Cursor, ok bool) {
		t.Helper()
		if ok || c.Valid() || !errors.Is(c.Err(), ErrCursorInvalidated) {
			t.Fatalf("stale cursor: positioned=%v valid=%v err=%v", ok, c.Valid(), c.Err())
		}
	}
	check(first, first.First())
	check(last, last.Last())
	check(ge, ge.SeekGE(key))
	check(lt, lt.SeekLT(key))
}

func TestSidecarCursorBadRecord(t *testing.T) {
	tr := deepIndex(t, 4096, nil)
	chain := chainOf(t, tr, tr.r.Run(tr.Root(), tr.runUnits))
	id := chain[len(chain)-1]
	page := tr.r.Run(id, tr.runUnits)
	n, err := node.SidecarCount(&tr.cfg, page)
	if err != nil || n == 0 {
		t.Fatalf("tail count = %d, %v", n, err)
	}
	msg, err := node.SidecarAt(&tr.cfg, page, n/2)
	if err != nil {
		t.Fatal(err)
	}
	// Damage the first binary-search probe of the oldest run. Neither
	// extreme returns that slot: even discarded probes must be checked.
	at := bytes.Index(page, msg.Key)
	if at < 5 {
		t.Fatal("missing message")
	}
	c := tr.Cursor()
	for _, field := range []string{"op", "length"} {
		page[at-5] = msg.Op
		if field == "op" {
			page[at-5] = 0xff
		} else {
			binary.LittleEndian.PutUint16(page[at-4:], 0xffff)
		}
		// A fresh run has no cached interval, even at its left edge.
		for _, probe := range [][]byte{nil, msg.Key, indexKey(4096, 4)} {
			for _, seek := range []func([]byte) bool{c.SeekGE, c.SeekLT} {
				c.Reset(tr)
				if seek(probe) || c.Valid() || !errors.Is(c.Err(), node.ErrCorrupt) ||
					!errors.Is(c.Err(), node.ErrStructure) || !strings.Contains(c.Err().Error(), fmt.Sprintf("page %d:", id)) {
					t.Fatalf("bad %s on sidecar %d: valid=%v err=%v", field, id, c.Valid(), c.Err())
				}
			}
		}
	}
}

// BenchmarkDeepSidecarCursor separates initial positioning on a recycled
// cursor from re-seeking on a live descent. Scans consume 64 results.
//
//gofresh:pure
func BenchmarkDeepSidecarCursor(b *testing.B) {
	const rows = 1 << 16
	tr, _ := buildDeepIndex(b, rows, nil, deepBenchmarkPuts)
	rng := rand.New(rand.NewPCG(1234, 5678))
	probes := make([][]byte, benchProbeMask+1)
	for i := range probes {
		probes[i] = indexKey(64+rng.IntN(rows-128), 7)
	}
	for _, op := range []string{"ResetGE", "ReseekGE", "ResetLT", "Logical64", "Reverse64", "Suffix64", "SuffixMixed64"} {
		b.Run(op, func(b *testing.B) {
			c := tr.Cursor()
			var minS, maxS []byte
			switch op {
			case "Suffix64": // reject every buffered version
				minS, maxS = indexKey(0, 4)[24:], indexKey(0, 4)[24:]
			case "SuffixMixed64": // include version 5 but exclude 6
				minS, maxS = indexKey(0, 5)[24:], indexKey(0, 4)[24:]
			}
			b.ReportAllocs()
			for i := 0; b.Loop(); i++ {
				if op != "ReseekGE" {
					c.Reset(tr)
				}
				if minS != nil {
					c.SetSuffixBounds(minS, maxS)
				}
				k := probes[i&benchProbeMask]
				if op == "ResetLT" || op == "Reverse64" {
					if !c.SeekLT(k) {
						b.Fatal(c.Err())
					}
				} else if !c.SeekGE(k) {
					b.Fatal(c.Err())
				}
				switch op {
				case "Logical64", "Reverse64", "Suffix64", "SuffixMixed64":
					for range 63 {
						var ok bool
						switch op {
						case "Logical64":
							ok = c.NextLogical()
						case "Reverse64":
							ok = c.Prev()
						case "Suffix64", "SuffixMixed64":
							ok = c.Next()
						}
						if !ok {
							b.Fatal(c.Err())
						}
					}
				}
				if v, err := c.Value(); err != nil || len(v) != 12 || len(c.Key()) != len(k) {
					b.Fatalf("key=%x value=%x err=%v", c.Key(), v, err)
				}
			}
		})
	}
}

// The checksummed fixture reads every node and sidecar through Frame.
// Trace only the untimed pass; the benchmark uses the original reader.
type deepGetTrace struct {
	PageReader
	ids []node.UnitID
}

func (r *deepGetTrace) Frame(id node.UnitID, n int) ([]byte, error) {
	r.ids = append(r.ids, id)
	return r.PageReader.Frame(id, n)
}

type deepGetCase struct {
	name   string
	keys   [][]byte
	frames int
	hit    bool
}

// checkMergedContents verifies the full merged cursor view against want,
// including buffered updates that a leaf-only walk would miss.
func checkMergedContents(tb testing.TB, tr *Tree, want map[string]string) {
	tb.Helper()
	cursorCheck(tb, tr, want, rand.New(rand.NewPCG(13, 17)))
}

func deepGetFixture(tb testing.TB) (*Tree, []deepGetCase) {
	tb.Helper()
	const rows, run, sample = 1 << 16, 143, 64
	want := make(map[string]string, 4*rows+deepBenchmarkPuts)
	tr, chain := buildDeepIndex(tb, rows, want, deepBenchmarkPuts)
	root := tr.r.Run(tr.Root(), tr.runUnits)
	if n := bufferCount(tr.bb, &tr.cfg, root); n != 8 || len(chain) != 8 || len(want) != 4*rows+8*run+8 {
		tb.Fatalf("in-page=%d sidecars=%d keys=%d", n, len(chain), len(want))
	}
	// Root, newest-to-oldest sidecars, then one lower branch and a leaf.
	path := [11]node.UnitID{tr.Root()}
	for i, page := range chain {
		if n := sidecarCount(&tr.cfg, page.Buf); n != run {
			tb.Fatalf("sidecar %d: %d messages, want %d", i+1, n, run)
		}
		path[i+1] = page.ID
	}
	checkMergedContents(tb, tr, want)

	// The first link can shrink a 144-message window to 143. Sorted
	// replay then swaps puts 104 and 144 between the oldest two runs.
	// Both IDs are in the upper half; use lower-half rows for identical
	// ranks in both runs, including the loaded and absent versions.
	var inPage, first, deepest, leaf, miss [][]byte
	for step := 1; step <= deepBenchmarkPuts; step++ {
		id := (step*114007 + 5131) % rows
		version := 5 + step%2
		switch {
		case step > 8*run:
			inPage = append(inPage, indexKey(id, version))
		case step > 7*run && len(first) < sample:
			first = append(first, indexKey(id, version))
		case step <= run && id < rows/2 && len(deepest) < sample:
			deepest = append(deepest, indexKey(id, version))
			leaf = append(leaf, indexKey(id, 4))
			miss = append(miss, indexKey(id, 7))
		}
	}
	if len(inPage) != 8 || len(first) != sample || len(deepest) != sample {
		tb.Fatalf("probe counts: in-page=%d first=%d deepest=%d", len(inPage), len(first), len(deepest))
	}
	cases := []deepGetCase{
		{"InPage", inPage, 1, true},
		{"FirstSidecar", first, 2, true},
		{"DeepestSidecar", deepest, 9, true},
		{"Leaf", leaf, 11, true},
		{"Miss", miss, 11, false},
	}
	trace := &deepGetTrace{PageReader: tr.r}
	rd := NewReader(tr.cfg, tr.leaf, tr.branch, tr.Root(), trace)
	for _, tc := range cases {
		for i, key := range tc.keys {
			if tc.frames == len(path) {
				// Both versions must reach the same loaded leaf.
				path[9] = descend(tr.branch, &tr.cfg, root, leaf[i], nil)
				child := tr.r.Run(path[9], tr.runUnits)
				path[10] = descend(tr.branch, &tr.cfg, child, leaf[i], nil)
			}
			trace.ids = trace.ids[:0]
			v, ok, err := rd.Get(key)
			value, live := want[string(key)]
			if err != nil || live != tc.hit || ok != live || string(v) != value || (!ok && v != nil) {
				tb.Fatalf("%s Get(%x) = %x,%v,%v; want %x,%v", tc.name, key, v, ok, err, value, tc.hit)
			}
			if !slices.Equal(trace.ids, path[:tc.frames]) {
				tb.Fatalf("%s Get(%x) read %v, want %v", tc.name, key, trace.ids, path[:tc.frames])
			}
		}
	}
	return tr, cases
}

func TestDeepSidecarGet(t *testing.T) {
	tr, cases := deepGetFixture(t)
	c := tr.Cursor()
	for _, tc := range cases {
		for _, key := range tc.keys {
			v, ok, err := tr.Get(key)
			if err != nil || ok != tc.hit || (!ok && v != nil) {
				t.Fatalf("%s Get(%x) = %x,%v,%v", tc.name, key, v, ok, err)
			}
			// Even the misses have an older version immediately above them.
			if !c.SeekGE(key) || bytes.Equal(c.Key(), key) != ok {
				t.Fatalf("SeekGE(%x) = %x, %v", key, c.Key(), c.Err())
			}
			if ok {
				want, err := c.Value()
				if err != nil || len(v) != 12 || len(want) != len(v) || &v[0] != &want[0] {
					t.Fatalf("%s Get(%x) did not borrow the cursor value: %v", tc.name, key, err)
				}
			}
		}
	}
}

// BenchmarkDeepSidecarGet isolates each stopping point on a loaded buffered tree.
//
//gofresh:pure
func BenchmarkDeepSidecarGet(b *testing.B) {
	tr, cases := deepGetFixture(b)
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			mask := len(tc.keys) - 1 // 8 or 64 precomputed probes
			b.ReportAllocs()
			for i := 0; b.Loop(); i++ {
				v, ok, err := tr.Get(tc.keys[i&mask])
				if err != nil || ok != tc.hit || (v != nil) != tc.hit {
					b.Fatal(ok, err)
				}
			}
		})
	}
}

// Check both roots after the cut: the committed view must still match
// the input trace, and the writer must expose exactly its survivors.
func checkDeepCut(tb testing.TB, base, tr *Tree, chain []node.ChainPage, want map[string]string, lo, hi []byte) (removed, retained int) {
	tb.Helper()
	checkMergedContents(tb, base, want)
	before := len(want)
	rangeOracle(want, lo, hi)
	checkMergedContents(tb, tr, want)

	// Each of the eight original sidecars spans two allocation units.
	retired := make(map[node.UnitID]int)
	for _, page := range chain {
		for i := range base.runUnits {
			retired[page.ID+node.UnitID(i)] = 0
		}
	}
	if len(retired) != 16 {
		tb.Fatalf("original root chain spans %d distinct units, want 16", len(retired))
	}
	for _, id := range base.r.(*memPager).retiredList {
		if _, ok := retired[id]; ok {
			retired[id]++
		}
	}
	for id, n := range retired {
		if n != 1 {
			tb.Fatalf("sidecar unit %d retired %d times, want once", id, n)
		}
	}
	check := func(first node.UnitID, units int) {
		for i := range units {
			if id := first + node.UnitID(i); retired[id] != 0 {
				tb.Fatalf("retired sidecar unit %d still reachable", id)
			}
		}
	}
	if err := tr.Reach(check, check); err != nil {
		tb.Fatal(err)
	}
	return before - len(want), len(want)
}

func TestDeepSidecarDeleteRangeReplay(t *testing.T) {
	const rows = 1024
	want := make(map[string]string)
	base, chain := buildDeepIndex(t, rows, want, 0)
	// Both boundaries split a version group. Version 3 on the left
	// must disappear; version 2 on the right must remain.
	lo, hi := indexKey(rows/4, 3), indexKey(3*rows/4, 2)

	// Witness both directions of an equal-key conflict across runs:
	// a newer delete on the left and a newer put on the right.
	var deleted, revived bool
	tail := chain[len(chain)-1].Buf
	for i := range sidecarCount(&base.cfg, tail) {
		old, err := node.SidecarAt(&base.cfg, tail, i)
		if err != nil {
			t.Fatal(err)
		}
		fresh, ok, err := node.SidecarRead(&base.cfg, chain[0].Buf, old.Key)
		if err != nil {
			t.Fatal(err)
		}
		if !ok {
			continue
		}
		v, live := want[string(old.Key)]
		if bytes.Compare(old.Key, lo) < 0 && old.Op == opPut && fresh.Op == opDel && !live {
			deleted = true
		}
		if bytes.Compare(old.Key, hi) >= 0 && old.Op == opDel && fresh.Op == opPut && live && string(fresh.Val) == v {
			revived = true
		}
	}
	if !deleted || !revived {
		t.Fatalf("missing cross-run conflicts: deleted=%v revived=%v", deleted, revived)
	}
	m := base.r.(*memPager)
	m.retiredList = m.retiredList[:0]
	tr := NewWriter(base.cfg, base.leaf, base.branch, base.Root(), m, nil)
	if err := tr.DeleteRange(lo, hi); err != nil {
		t.Fatal(err)
	}
	checkDeepCut(t, base, tr, chain, want, lo, hi)
}

// BenchmarkDeepSidecarDeleteRange removes the middle half of a sorted
// versioned index with eight sidecars at the root. All scattered puts
// must still be pending, with work to discard inside the cut and replay
// on both sides. Checkpoint rewind executes inline in O(1) without
// stopping or starting the benchmark timer inside b.Loop.
//
//gofresh:pure
func BenchmarkDeepSidecarDeleteRange(b *testing.B) {
	const rows, puts = 1 << 16, deepBenchmarkPuts
	want := make(map[string]string, 4*rows+puts)
	base, chain := buildDeepIndex(b, rows, want, puts)
	m := base.r.(*memPager)
	lo, hi := indexKey(rows/4, 7), indexKey(3*rows/4, 7)
	inPage := bufferCount(base.bb, &base.cfg, m.Run(base.Root(), base.runUnits))
	var left, middle, right int
	for _, page := range chain {
		for i := range sidecarCount(&base.cfg, page.Buf) {
			msg, err := node.SidecarAt(&base.cfg, page.Buf, i)
			if err != nil {
				b.Fatal(err)
			}
			switch {
			case bytes.Compare(msg.Key, lo) < 0:
				left++
			case bytes.Compare(msg.Key, hi) >= 0:
				right++
			default:
				middle++
			}
		}
	}
	if inPage+left+middle+right != puts || len(want) != 4*rows+puts || left == 0 || middle == 0 || right == 0 {
		b.Fatalf("root=%d sidecars=%d/%d/%d keys=%d", inPage, left, middle, right, len(want))
	}

	cp := m.save()
	m.retiredList = m.retiredList[:0]
	tr := NewWriter(base.cfg, base.leaf, base.branch, base.Root(), m, nil)
	if err := tr.DeleteRange(lo, hi); err != nil { // warm writer and pager scratch
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		m.restore(cp)
		tr.ResetWriter(base.cfg, base.leaf, base.branch, base.Root(), m, nil)
		if err := tr.DeleteRange(lo, hi); err != nil {
			b.Fatal(err)
		}
	}
	removed, retained := checkDeepCut(b, base, tr, chain, want, lo, hi)
	b.ReportMetric(float64(removed), "removed/op")
	b.ReportMetric(float64(retained), "retained/op")
	b.ReportMetric(float64(len(m.retiredList)), "retired-units/op")
	b.ReportMetric(float64(m.next-cp.next), "units/op")
}
