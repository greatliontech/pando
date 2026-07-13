package leaflayout

import (
	"bytes"
	"testing"
)

// BenchmarkOverflowPollution: does hosting an overflow-key entry (a ~T-byte
// inline prefix + 12-byte extent ref) degrade point search for the ORDINARY
// keys sharing the segregated page — and does the ref's placement (key
// region vs value region) matter?
//
// Emulated with the existing segregated layout: the "overflow" entry is a
// giant key sorting below every corpus key (so it is group 0's restart,
// approximating the singleton-group rule). Placement A appends the 12 ref
// bytes to the stored key (key region); placement B prepends them to the
// value (value region); the control hosts no giant entry. Measured: search
// over the ordinary resident keys only.
func BenchmarkOverflowPollution(b *testing.B) {
	const inlineT = 1980
	r := rnd(31)
	giant := append([]byte{0x00}, randBytes(r, inlineT-1)...)
	ref := randBytes(r, 12)
	c := DNSCorpus(3000)

	variants := []struct {
		name  string
		extra *Entry
	}{
		{"control", nil},
		{"ref-in-key", &Entry{Key: append(bytes.Clone(giant), ref...), Val: randBytes(r, 40)}},
		{"ref-in-val", &Entry{Key: bytes.Clone(giant), Val: append(bytes.Clone(ref), randBytes(r, 40)...)}},
	}
	for _, v := range variants {
		l := seg{name: "segkeys", skip: true}
		ents := c.Entries
		if v.extra != nil {
			ents = append([]Entry{*v.extra}, c.Entries...)
		}
		page := make([]byte, PageSize)
		n := l.Build(page, ents)
		// Probe only the ordinary keys that made it in.
		var keys [][]byte
		for _, e := range ents[:n] {
			if len(e.Key) < 200 {
				keys = append(keys, e.Key)
			}
		}
		perm := rndPermL(len(keys))
		shuffled := make([][]byte, len(keys))
		for i, j := range perm {
			shuffled[i] = keys[j]
		}
		keys = shuffled
		b.Run(v.name, func(b *testing.B) {
			var kb []byte
			for i := 0; b.Loop(); i++ {
				val, ok := l.Search(page, keys[i%len(keys)], &kb)
				if !ok {
					b.Fatal("miss on resident key")
				}
				Sink += uint64(len(val))
			}
			b.ReportMetric(float64(len(keys)), "ordinary-keys")
		})
	}
}

// rndPermL is a deterministic permutation (mirror of branchlayout's).
func rndPermL(n int) []int {
	out := make([]int, n)
	for i := range out {
		out[i] = i
	}
	state := uint64(0x2545f4914f6cdd1d)
	for i := n - 1; i > 0; i-- {
		state = state*6364136223846793005 + 1442695040888963407
		j := int(state % uint64(i+1))
		out[i], out[j] = out[j], out[i]
	}
	return out
}
