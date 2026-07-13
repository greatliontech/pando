package branchlayout

import "testing"

var Sink uint64

// BenchmarkDescend: route a full-key population through one branch page —
// the per-level cost of every tree operation. Keys probe in shuffled order.
func BenchmarkDescend(b *testing.B) {
	for _, c := range Corpora() {
		for _, cand := range Candidates() {
			page := make([]byte, PageSize)
			n := cand.Build(page, c.Seps, 0x0fff)
			// In-range probes only: this page's key space ends at the first
			// unfitted separator. Out-of-range keys descend a perfectly
			// predicted spine and made up 49-74% of the old probe mix,
			// unequally per candidate.
			var keys [][]byte
			var bound []byte
			if n < len(c.Seps) {
				bound = c.Seps[n].Key
			}
			for _, k := range c.Keys {
				if bound == nil || string(k) < string(bound) {
					keys = append(keys, k)
				}
			}
			perm := rndPerm(len(keys))
			shuffled := make([][]byte, len(keys))
			for i, j := range perm {
				shuffled[i] = keys[j]
			}
			keys = shuffled
			b.Run(c.Name+"/"+cand.Name(), func(b *testing.B) {
				for i := 0; b.Loop(); i++ {
					Sink += cand.Descend(page, keys[i%len(keys)])
				}
				b.ReportMetric(float64(n), "fanout")
			})
		}
	}
}
