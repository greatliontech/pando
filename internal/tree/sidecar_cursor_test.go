package tree

import (
	"encoding/binary"
	"maps"
	"math/rand/v2"
	"slices"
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
	for step := 1; step <= 4096; step++ {
		id := (step*114007 + 5131) % rows
		k := indexKey(id, 5+step%2)
		if model != nil && step%3 != 0 {
			k = indexKey((step%29)*rows/29, 4)
		}
		if model != nil && step%5 == 0 {
			_, exists := model[string(k)]
			if ok, err := tr.Delete(k); err != nil || ok != exists {
				tb.Fatalf("Delete(%x) = %v, %v; want %v", k, ok, err, exists)
			}
			delete(model, string(k))
		} else {
			binary.BigEndian.PutUint64(val[:], uint64(step))
			if err := tr.Put(k, val[:]); err != nil {
				tb.Fatal(err)
			}
			if model != nil {
				model[string(k)] = string(val[:])
			}
		}
		if step%32 != 0 {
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
		chain, err := tr.chain(head)
		if err != nil {
			tb.Fatal(err)
		}
		n, err := branch.BufferCount(&cfg, root)
		if err != nil {
			tb.Fatal(err)
		}
		if len(chain) == cfg.SpillDepth && n > 0 {
			mp.commitAll()
			return NewReader(cfg, leaf, branch, tr.Root(), mp)
		}
	}
	tb.Fatal("did not reach eight sidecars and a populated in-page run")
	return nil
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

// BenchmarkDeepSidecarCursor separates initial positioning on a recycled
// cursor from re-seeking on a live descent. Scans consume 64 results.
//
//gofresh:pure
func BenchmarkDeepSidecarCursor(b *testing.B) {
	const rows = 1 << 16
	tr := deepIndex(b, rows, nil)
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
