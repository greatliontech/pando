package branchlayout

import (
	"bytes"
	"sort"
	"testing"
)

// oracle returns the expected child for key over the fitted separators.
func oracle(seps []Sep, p0 uint64, key []byte) uint64 {
	// idx = number of separators <= key
	idx := sort.Search(len(seps), func(i int) bool {
		return bytes.Compare(seps[i].Key, key) > 0
	})
	if idx == 0 {
		return p0
	}
	return seps[idx-1].Ptr
}

// TestDescend pins every candidate against the oracle for: every corpus key
// (the real routing workload), every stored separator (equality edges), and
// synthetic probes below, between, and above the separator range.
func TestDescend(t *testing.T) {
	const p0 = uint64(0x0fff)
	for _, b := range Candidates() {
		for _, c := range Corpora() {
			t.Run(b.Name()+"/"+c.Name, func(t *testing.T) {
				page := make([]byte, PageSize)
				n := b.Build(page, c.Seps, p0)
				if n < 8 {
					t.Fatalf("only %d separators fit", n)
				}
				fitted := c.Seps[:n]
				for _, k := range c.Keys {
					want := oracle(fitted, p0, k)
					if got := b.Descend(page, k); got != want {
						t.Fatalf("key %x: got %#x want %#x", k, got, want)
					}
				}
				for i, s := range fitted {
					if got := b.Descend(page, s.Key); got != s.Ptr {
						t.Fatalf("separator %d self-route: got %#x want %#x", i, got, s.Ptr)
					}
					m := bytes.Clone(s.Key)
					m[len(m)-1] ^= 0x77
					want := oracle(fitted, p0, m)
					if got := b.Descend(page, m); got != want {
						t.Fatalf("mutated separator %d: got %#x want %#x", i, got, want)
					}
					pre := s.Key[:len(s.Key)-1]
					want = oracle(fitted, p0, pre)
					if got := b.Descend(page, pre); got != want {
						t.Fatalf("prefix of separator %d: got %#x want %#x", i, got, want)
					}
					suf := append(bytes.Clone(s.Key), 0x01)
					want = oracle(fitted, p0, suf)
					if got := b.Descend(page, suf); got != want {
						t.Fatalf("suffixed separator %d: got %#x want %#x", i, got, want)
					}
				}
				if got := b.Descend(page, []byte{}); got != p0 {
					t.Fatalf("empty key: got %#x want ptr0", got)
				}
				if got := b.Descend(page, bytes.Repeat([]byte{0xff}, 64)); got != fitted[n-1].Ptr {
					t.Fatalf("max key: got %#x want last child", got)
				}
			})
		}
	}
}

// TestFanout reports separators-per-page and the implied tree depth for a
// hundred-million-entry tree at the leaf spike's measured leaf densities.
func TestFanout(t *testing.T) {
	leafDensity := map[string]float64{"dns": 67, "hlc": 48, "rnd": 43}
	for _, c := range Corpora() {
		for _, b := range Candidates() {
			page := make([]byte, PageSize)
			n := b.Build(page, c.Seps, 1)
			leaves := 1e8 / leafDensity[c.Name]
			depth := 1
			for span := float64(n); span < leaves; span *= float64(n) {
				depth++
			}
			t.Logf("%-10s %-4s fanout %4d  depth(1e8) %d", b.Name(), c.Name, n, depth)
		}
	}
}
