package leaflayout

import (
	"strconv"
	"testing"
)

// BenchmarkK sweeps the restart-group target for the winning layout
// (segregated keys, skip search). Reported density (entries/page) feeds the
// analytic fanout composition; the per-tree knob stays — this measures what
// the DEFAULT should be for this layout. Splice cells use the same shuffled
// permutation and rebuild-window discipline as BenchmarkSplice, so group
// structure stays representative of the K under test.
func BenchmarkK(b *testing.B) {
	defer func() { groupTarget = 16 }()
	for _, k := range []int{4, 6, 8, 12, 16, 24} {
		groupTarget = k
		for _, c := range Corpora() {
			l := seg{name: "segkeys", skip: true}
			f := build(l, c)
			density := float64(pageCount(f.page))
			b.Run(nameK("hit", c.Name, k), func(b *testing.B) {
				var kb []byte
				for i := 0; b.Loop(); i++ {
					v, ok := l.Search(f.page, f.keys[i%len(f.keys)], &kb)
					if !ok {
						b.Fatal("miss")
					}
					Sink += uint64(len(v))
				}
				b.ReportMetric(density, "entries/page")
			})
			b.Run(nameK("decode", c.Name, k), func(b *testing.B) {
				var kb []byte
				for b.Loop() {
					l.DecodeAll(f.page, &kb, func(key, v []byte) {
						Sink += uint64(len(key)) + uint64(key[0])
					})
				}
				b.ReportMetric(density, "entries/page")
			})
			b.Run(nameK("splice", c.Name, k), func(b *testing.B) {
				sp := seg{name: "segkeys"}
				probe := make([]byte, PageSize)
				n := sp.Build(probe, c.Entries)
				rebuild := func(page []byte) []Entry {
					sp.Build(page, c.Entries)
					for i := 0; i < 4; i++ {
						if !sp.Delete(page, c.Entries[n-1-i].Key) {
							b.Fatal("slack delete failed")
						}
					}
					return c.Entries[:n-4]
				}
				page := make([]byte, PageSize)
				ents := rebuild(page)
				perm := rnd(11).Perm(len(ents))
				for i := 0; i < b.N; i++ {
					if i%64 == 63 {
						b.StopTimer()
						ents = rebuild(page)
						b.StartTimer()
					}
					e := ents[perm[i%len(perm)]]
					if !sp.Delete(page, e.Key) {
						b.Fatal("delete failed")
					}
					if !sp.Insert(page, e) {
						b.Fatal("reinsert failed")
					}
				}
			})
		}
	}
}

func nameK(bench, corpus string, k int) string {
	return bench + "/" + corpus + "/K=" + strconv.Itoa(k)
}
