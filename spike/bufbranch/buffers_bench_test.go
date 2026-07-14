package bufbranch

import (
	"bytes"
	"fmt"
	"testing"
)

var Sink uint64

// BenchmarkBufCycle: the load-bearing lifecycle number for the tree-tier
// model — fill from empty to full, drain, repeat, with NO timer calls in
// the loop (the round-1 append bench reset under StopTimer every ~capacity
// iterations, a 3x-asymmetric churn correlated with the capacity metric).
// ns/msg = (append + drain amortized) per buffered message; capacity =
// messages per cycle. Postings sweeps separator loads to trace the
// capacity-vs-fanout epsilon curve; the other streams pin one load.
func BenchmarkBufCycle(b *testing.B) {
	cases := []struct {
		s     Stream
		loads []int
	}{
		{Postings(600), []int{50, 100, 150}},
		{GeoCovers(6000), []int{100}},
		{MultiEmit(20000), []int{100}},
	}
	for _, c := range cases {
		for _, load := range c.loads {
			seps := fixtureSeps(c.s, load)
			for _, cand := range RoundTwo() {
				page := make([]byte, PageSize)
				cand.Init(page, seps, 0x0fff)
				b.Run(fmt.Sprintf("%s/s%d/%s", c.s.Name, load, cand.Name()), func(b *testing.B) {
					probe := 0
					for cand.Append(page, c.s.Msgs[probe]) {
						probe++
					}
					cand.Drain(page, func(Msg) {})
					if probe < 8 {
						b.Skip("degenerate capacity at this separator load")
					}
					cursor, msgs := 0, 0
					for b.Loop() {
						for {
							if cand.Append(page, c.s.Msgs[cursor%len(c.s.Msgs)]) {
								cursor++
								msgs++
								continue
							}
							if cand.Count(page) == 0 {
								// Oversized for even an empty buffer: a real
								// tree applies such a message directly,
								// bypassing the buffer. Skip it or the fill
								// loop spins forever on it.
								cursor++
								continue
							}
							break
						}
						cand.Drain(page, func(m Msg) { Sink += uint64(len(m.Key)) })
					}
					b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(msgs), "ns/msg")
					b.ReportMetric(float64(msgs)/float64(b.N), "capacity")
				})
			}
		}
	}
}

// BenchmarkBufRead: the point-lookup tax through a buffered node, with hit
// and miss probes reported separately (production reads are miss-dominant;
// round 1 blended them 50/50). Misses stay in-fence; below-fence is the
// fence's fast path, measured at full fill.
func BenchmarkBufRead(b *testing.B) {
	s := Postings(600)
	seps := fixtureSeps(s, 100)
	for _, cand := range RoundTwo() {
		page := make([]byte, PageSize)
		cand.Init(page, seps, 0x0fff)
		capacity := 0
		for cand.Append(page, s.Msgs[capacity]) {
			capacity++
		}
		fill := func(n int) {
			cand.Drain(page, func(Msg) {})
			for i := 0; i < n; i++ {
				if !cand.Append(page, s.Msgs[i]) {
					b.Fatal("refill overflow")
				}
			}
		}
		for _, f := range []struct {
			name string
			n    int
		}{{"empty", 0}, {"half", capacity / 2}, {"full", capacity}} {
			fill(f.n)
			var hits, misses [][]byte
			for i := 0; i < 32; i++ {
				if f.n > 0 {
					hits = append(hits, s.Msgs[(i*7)%f.n].Key)
					// Miss probes derive from BUFFERED keys so they stay
					// in-fence: unbuffered stream keys can escape the band
					// and hand fenced candidates a fast-path miss in a
					// bucket documented as in-range.
					misses = append(misses, append(bytes.Clone(s.Msgs[i%f.n].Key), 0x02))
				} else {
					misses = append(misses, append(bytes.Clone(s.Msgs[i%32].Key), 0x02))
				}
			}
			if f.n > 0 {
				b.Run(cand.Name()+"/"+f.name+"/hit", func(b *testing.B) {
					for i := 0; b.Loop(); i++ {
						v, ok := cand.ReadCheck(page, hits[i%len(hits)])
						if !ok {
							b.Fatal("miss on buffered key")
						}
						Sink += uint64(len(v))
					}
				})
			}
			b.Run(cand.Name()+"/"+f.name+"/miss", func(b *testing.B) {
				for i := 0; b.Loop(); i++ {
					v, _ := cand.ReadCheck(page, misses[i%len(misses)])
					Sink += uint64(len(v))
				}
			})
		}
		fill(capacity)
		low := []byte{0x00, 0x00, 0x00}
		b.Run(cand.Name()+"/below-fence", func(b *testing.B) {
			for b.Loop() {
				v, _ := cand.ReadCheck(page, low)
				Sink += uint64(len(v))
			}
		})
	}
}

// BenchmarkBufDrainOnly: diagnostic isolation of drain — refill runs under
// a stopped timer every iteration, so ns/op carries timer-churn noise; the
// honest lifecycle number is BufCycle's. Kept for per-candidate diagnosis
// only.
func BenchmarkBufDrainOnly(b *testing.B) {
	s := Postings(600)
	seps := fixtureSeps(s, 100)
	for _, cand := range RoundTwo() {
		page := make([]byte, PageSize)
		cand.Init(page, seps, 0x0fff)
		capacity := 0
		for cand.Append(page, s.Msgs[capacity]) {
			capacity++
		}
		b.Run(cand.Name(), func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				b.StopTimer()
				for j := 0; j < capacity; j++ {
					cand.Append(page, s.Msgs[j]) // page starts full on i==0; extra appends no-op
				}
				b.StartTimer()
				cand.Drain(page, func(m Msg) { Sink += uint64(len(m.Key)) })
			}
			b.ReportMetric(float64(capacity), "msgs")
		})
	}
}
