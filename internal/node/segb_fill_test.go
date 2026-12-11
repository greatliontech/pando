package node

import (
	"bytes"
	"math/rand/v2"
	"sort"
	"testing"
)

// segbRefFits is the test's own reading of the segregated layout's
// capacity for a front fill: the fill's prefix (its ends' common
// prefix, clamped to the resident length when an overflow separator
// is in), every span under it, the directory with its sentinel, the
// pointer array and the prefix within the content, and the heap
// within its offsets' domain (REQ-format-segregated-branch,
// REQ-format-segregated-heap-bound).
func segbRefFits(c *Config, ps []Sep) bool {
	k := len(ps)
	p := 0
	if k >= 2 {
		p = lcp(ps[0].Key, ps[k-1].Key)
	}
	heap := 0
	ovfCap := max(0, c.inlineT()-head4Size)
	for _, s := range ps {
		if s.KeyExt != nil {
			p = min(p, min(ovfCap, max(0, min(len(s.Key), c.inlineT())-head4Size)))
		}
	}
	for _, s := range ps {
		if s.KeyExt != nil {
			heap += min(len(s.Key), c.inlineT()) - p + keyExtSize
		} else {
			heap += len(s.Key) - p
		}
	}
	return branchStart(c)+head4Size*k+2*(k+1)+heap+8*k+p <= c.contentEnd() && heap <= segbHeapMax
}

// TestSegregatedBuildFillIsLargest pins Build's contract for all
// sorted separator sets the generator reaches: the count it returns is
// a fill that fits by the layout's own arithmetic, one more does not,
// and the page decodes back exactly that fill. The sets carry prefix
// groups that break at the front, in the middle and at the end, and
// overflow separators whose residents clamp the prefix.
func TestSegregatedBuildFillIsLargest(t *testing.T) {
	cfg := testConfig(0)
	l := BranchSegregated{}
	rng := rand.New(rand.NewPCG(0xB0A7, 0x5E9B))
	page := make([]byte, cfg.PageSize)
	for set := 0; set < 400; set++ {
		var ps []Sep
		groups := 1 + rng.IntN(4)
		// Every fourth set is tiny — one to three separators — under a
		// prefix past the inline threshold, so the fills that store no
		// prefix and the clamp on a two-separator fill are reached.
		tiny := set%4 == 0
		if tiny {
			groups = 1
		}
		for g := 0; g < groups; g++ {
			prefix := make([]byte, rng.IntN(120))
			if tiny {
				prefix = make([]byte, cfg.inlineT()+1+rng.IntN(40))
			}
			for i := range prefix {
				prefix[i] = byte('a' + rng.IntN(3))
			}
			members := 1 + rng.IntN(120)
			if tiny {
				members = 1 + rng.IntN(3)
			}
			for i := 0; i < members; i++ {
				suffix := make([]byte, 1+rng.IntN(80))
				for j := range suffix {
					suffix[j] = byte(rng.IntN(256))
				}
				key := append(bytes.Clone(prefix), suffix...)
				s := Sep{Key: key, Ptr: UnitID(1 + len(ps))}
				if len(key) > cfg.inlineT() && rng.IntN(2) == 0 {
					s.KeyExt = &KeyExtentRef{Page: 0x1000 + UnitID(len(ps)), Len: uint32(len(key))}
				}
				ps = append(ps, s)
			}
		}
		sort.Slice(ps, func(i, j int) bool { return bytes.Compare(ps[i].Key, ps[j].Key) < 0 })
		uniq := ps[:0]
		for i, s := range ps {
			if i == 0 || !bytes.Equal(s.Key, ps[i-1].Key) {
				uniq = append(uniq, s)
			}
		}
		ps = uniq
		for i := range ps {
			ps[i].Ptr = UnitID(1 + i)
		}
		k := l.Build(cfg, page, ps, 7)
		if k > len(ps) {
			t.Fatalf("set %d: built %d of %d", set, k, len(ps))
		}
		if k > 0 && !segbRefFits(cfg, ps[:k]) {
			t.Fatalf("set %d: the built fill of %d does not fit by the layout's arithmetic", set, k)
		}
		if k < len(ps) && segbRefFits(cfg, ps[:k+1]) {
			t.Fatalf("set %d: a fill of %d fits by the layout's arithmetic, Build stopped at %d (of %d)", set, k+1, k, len(ps))
		}
		if got := pageCount(page); got != k {
			t.Fatalf("set %d: page holds %d, Build returned %d", set, got, k)
		}
		i := 0
		var kb []byte
		decodeSeps(l, cfg, page, &kb, func(s Sep) {
			want := ps[i]
			wantKey := want.Key
			if want.KeyExt != nil {
				wantKey = want.Key[:min(len(want.Key), cfg.inlineT())]
			}
			if !bytes.Equal(s.Key, wantKey) || s.Ptr != want.Ptr || (s.KeyExt != nil) != (want.KeyExt != nil) || (s.KeyExt != nil && *s.KeyExt != *want.KeyExt) {
				t.Fatalf("set %d: separator %d decodes as %q/%d/%v, want %q/%d/%v", set, i, s.Key, s.Ptr, s.KeyExt, wantKey, want.Ptr, want.KeyExt)
			}
			i++
		})
		if i != k {
			t.Fatalf("set %d: decoded %d separators, built %d", set, i, k)
		}
	}
}
