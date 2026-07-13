package leaflayout

import "testing"

// BenchmarkSplice: one delete + one reinsert of a resident entry per
// iteration — the leaf mutation cycle.
//
// Two harness hazards are handled explicitly. Keys are visited in a shuffled
// permutation: a fixed stride shares factors with some fixtures' entry
// counts and silently cycles a small subset. And the page is rebuilt (timer
// stopped) every 512 iterations: delete/reinsert cycles migrate entries into
// earlier groups (Insert never splits a group), so an unbounded run
// degenerates to a single giant restart group and measures that shape
// instead of a groupTarget page. The reported min-groups metric makes any
// residual decay visible.
func BenchmarkSplice(b *testing.B) {
	for _, c := range Corpora() {
		for _, sp := range Splicers() {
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
			b.Run(c.Name+"/"+sp.Name(), func(b *testing.B) {
				minGroups := pageRestarts(page)
				for i := 0; i < b.N; i++ {
					if i%64 == 63 {
						if g := pageRestarts(page); g < minGroups {
							minGroups = g
						}
						b.StopTimer()
						ents = rebuild(page)
						b.StartTimer()
					}
					e := ents[perm[i%len(perm)]]
					if !sp.Delete(page, e.Key) {
						b.Fatalf("delete failed for resident key %x", e.Key)
					}
					if !sp.Insert(page, e) {
						b.Fatalf("reinsert failed for %x", e.Key)
					}
				}
				b.ReportMetric(float64(minGroups), "min-groups")
			})
		}
	}
}
