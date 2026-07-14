package leaflayout

import (
	"bytes"
	"encoding/binary"
	"slices"
	"testing"
)

// Stage B of the buffered-branch round, riding the leaf harness: the
// per-page suffix min/max property (wall-clock bounds for time pruning).
// Emulated as a 16-byte footer beside the page: widen-on-insert,
// never-narrow-on-delete, exact-recompute-on-rebuild. The property test
// pins conservativeness under splice churn; the bench prices the widen.

// hlc keys carry ^wall (8B big-endian) at [len-13, len-5).
func wallOf(key []byte) uint64 {
	return ^binary.BigEndian.Uint64(key[len(key)-13 : len(key)-5])
}

type suffixProp struct{ min, max uint64 }

func (p *suffixProp) widen(w uint64) {
	if w < p.min {
		p.min = w
	}
	if w > p.max {
		p.max = w
	}
}

func exactProp(l Layout, page []byte) suffixProp {
	p := suffixProp{min: ^uint64(0), max: 0}
	var kb []byte
	l.DecodeAll(page, &kb, func(k, v []byte) { p.widen(wallOf(k)) })
	return p
}

// TestSuffixPropConservative: under random splice churn the maintained
// property always covers the exact per-page bounds; rebuilds restore
// exactness.
func TestSuffixPropConservative(t *testing.T) {
	c := HLCCorpus(3000)
	sp := seg{name: "segkeys"}
	// Interleave: evens become residents, odds an IN-RANGE insert pool —
	// building the page from a sorted prefix leaves every pool key beyond
	// the resident range, which killed the insert path entirely in the
	// first version of this test (0 inserts executed; delete-only churn is
	// trivially conservative).
	var half, pool []Entry
	for i, e := range c.Entries {
		if i%2 == 0 {
			half = append(half, e)
		} else {
			pool = append(pool, e)
		}
	}
	page := make([]byte, PageSize)
	n := sp.Build(page, half)
	if n < 2*groupTarget {
		t.Fatalf("only %d entries fit", n)
	}
	prop := exactProp(sp, page) // rebuild: exact
	resident := slices.Clone(half[:n])
	maxKey := resident[len(resident)-1].Key
	pool = slices.DeleteFunc(slices.Clone(pool), func(e Entry) bool {
		return bytes.Compare(e.Key, maxKey) > 0
	})
	// Slack so inserts fit.
	for i := 0; i < 6; i++ {
		v := resident[len(resident)-1]
		if !sp.Delete(page, v.Key) {
			t.Fatal("slack delete failed")
		}
		resident = resident[:len(resident)-1]
	}
	r := rnd(77)
	inserts := 0
	for op := 0; op < 300; op++ {
		if r.IntN(2) == 0 && len(resident) > groupTarget {
			i := r.IntN(len(resident))
			if !sp.Delete(page, resident[i].Key) {
				t.Fatalf("op %d: delete failed", op)
			}
			resident = slices.Delete(resident, i, i+1)
			// Deletes never narrow: the property stays as-is.
		} else if len(pool) > 0 {
			e := pool[0]
			pool = pool[1:]
			if sp.Insert(page, e) {
				resident = append(resident, e)
				prop.widen(wallOf(e.Key))
				inserts++
			}
		}
		exact := suffixProp{min: ^uint64(0), max: 0}
		for _, e := range resident {
			exact.widen(wallOf(e.Key))
		}
		if exact.min < prop.min || exact.max > prop.max {
			t.Fatalf("op %d: property [%d,%d] fails to cover exact [%d,%d]",
				op, prop.min, prop.max, exact.min, exact.max)
		}
	}
	if inserts < 25 {
		t.Fatalf("insert path under-exercised: %d inserts", inserts)
	}
	// Rebuild restores exactness (the CoW rewrite path).
	sort := slices.Clone(resident)
	slices.SortFunc(sort, func(a, b Entry) int { return bytes.Compare(a.Key, b.Key) })
	page2 := make([]byte, PageSize)
	m := sp.Build(page2, sort)
	if m != len(sort) {
		t.Fatalf("rebuild lost entries: %d of %d", m, len(sort))
	}
	rebuilt := exactProp(sp, page2)
	exact := suffixProp{min: ^uint64(0), max: 0}
	for _, e := range sort {
		exact.widen(wallOf(e.Key))
	}
	if rebuilt != exact {
		t.Fatalf("rebuild property %+v differs from exact %+v", rebuilt, exact)
	}
}

// BenchmarkSuffixPropWiden prices the maintenance: the seg splice
// delete+reinsert cycle with and without the per-insert EXTRACT+WIDEN
// (the measured delta covers suffix extraction plus the compares; the
// saturated property under-prices the store branch slightly — both noted
// so the claim's wording matches what was measured).
func BenchmarkSuffixPropWiden(b *testing.B) {
	c := HLCCorpus(3000)
	for _, widen := range []bool{false, true} {
		sp := seg{name: "segkeys"}
		page := make([]byte, PageSize)
		n := sp.Build(page, c.Entries)
		ents := c.Entries[:n]
		for i := 0; i < 4; i++ {
			if !sp.Delete(page, ents[len(ents)-1-i].Key) {
				b.Fatal("slack delete failed")
			}
		}
		ents = ents[:n-4]
		perm := rnd(11).Perm(len(ents))
		name := "plain"
		if widen {
			name = "widen"
		}
		b.Run(name, func(b *testing.B) {
			prop := suffixProp{min: ^uint64(0), max: 0}
			for i := 0; i < b.N; i++ {
				if i%64 == 63 {
					b.StopTimer()
					sp.Build(page, c.Entries)
					for j := 0; j < 4; j++ {
						sp.Delete(page, c.Entries[n-1-j].Key)
					}
					b.StartTimer()
				}
				e := ents[perm[i%len(perm)]]
				if !sp.Delete(page, e.Key) {
					b.Fatalf("delete failed")
				}
				if !sp.Insert(page, e) {
					b.Fatalf("reinsert failed")
				}
				if widen {
					prop.widen(wallOf(e.Key))
				}
			}
			Sink += prop.min ^ prop.max
		})
	}
}
