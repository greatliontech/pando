package branchlayout

import "testing"

// BenchmarkBranchSplice: one delete + one reinsert of a resident separator
// per iteration, shuffled permutation, page rebuilt (timer stopped) every 64
// iterations so group/cell structure stays representative. groups-b's
// splice is decode+rebuild — an upper bound, reported as measured.
func BenchmarkBranchSplice(b *testing.B) {
	for _, c := range Corpora() {
		for _, sp := range Splicers() {
			probe := make([]byte, PageSize)
			n := sp.Build(probe, c.Seps, 1)
			rebuild := func(page []byte) []Sep {
				sp.Build(page, c.Seps, 1)
				for i := 0; i < 4; i++ {
					if !sp.Delete(page, c.Seps[n-1-i].Key) {
						b.Fatal("slack delete failed")
					}
				}
				return c.Seps[:n-4]
			}
			page := make([]byte, PageSize)
			ents := rebuild(page)
			perm := rndPerm(len(ents))
			b.Run(c.Name+"/"+sp.Name(), func(b *testing.B) {
				for i := 0; i < b.N; i++ {
					if i%64 == 63 {
						b.StopTimer()
						ents = rebuild(page)
						b.StartTimer()
					}
					s := ents[perm[i%len(perm)]]
					if !sp.Delete(page, s.Key) {
						b.Fatalf("delete failed for %x", s.Key)
					}
					if !sp.Insert(page, s) {
						b.Fatalf("reinsert failed for %x", s.Key)
					}
				}
			})
		}
	}
}
