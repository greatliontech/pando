package bufbranch

import (
	"bytes"
	"sort"
	"testing"
)

// TestStreamDeterminism: identical across constructions — the model's
// inputs must be reproducible or nothing downstream is.
func TestStreamDeterminism(t *testing.T) {
	a, b := Postings(50), Postings(50)
	if len(a.Msgs) != len(b.Msgs) {
		t.Fatalf("lengths differ: %d vs %d", len(a.Msgs), len(b.Msgs))
	}
	for i := range a.Msgs {
		if !bytes.Equal(a.Msgs[i].Key, b.Msgs[i].Key) || !bytes.Equal(a.Msgs[i].Val, b.Msgs[i].Val) {
			t.Fatalf("message %d differs", i)
		}
	}
}

// TestPostingsShape: zipf head heaviness, burst sizes in range, and
// (token, doc) uniqueness.
func TestPostingsShape(t *testing.T) {
	s := Postings(500)
	counts := map[string]int{}
	keys := map[string]struct{}{}
	for _, m := range s.Msgs {
		tok := string(m.Key[:bytes.IndexByte(m.Key, 0x00)])
		counts[tok]++
		if _, dup := keys[string(m.Key)]; dup {
			t.Fatalf("duplicate (token,doc) key: %x", m.Key)
		}
		keys[string(m.Key)] = struct{}{}
	}
	freqs := make([]int, 0, len(counts))
	singles := 0
	for _, c := range counts {
		freqs = append(freqs, c)
		if c == 1 {
			singles++
		}
	}
	sort.Sort(sort.Reverse(sort.IntSlice(freqs)))
	// Per-document dedup saturates the head at once-per-doc — real
	// stopword behavior. The zipf signature is head saturation plus a
	// heavy singleton tail, not head-to-head ratios.
	if freqs[0] < 300 { // top token in >=60% of 500 docs
		t.Fatalf("head not saturated: top token in %d/500 docs", freqs[0])
	}
	if float64(singles) < 0.25*float64(len(counts)) {
		t.Fatalf("tail not heavy: %d singletons of %d distinct tokens", singles, len(counts))
	}
	if got := len(s.Msgs) / 500; got < 50 || got > 250 {
		t.Fatalf("mean burst size %d outside [50,250]", got)
	}
}

// TestGeoShape: burst-local clustering — cells within one cover share a
// long prefix; consecutive covers do not.
func TestGeoShape(t *testing.T) {
	s := GeoCovers(200)
	within, across, nw, na := 0, 0, 0, 0
	var prevKey []byte
	var prevPK []byte
	for _, m := range s.Msgs {
		pk := m.Key[8:]
		if prevKey != nil {
			l := lcp(prevKey[:8], m.Key[:8])
			if bytes.Equal(pk, prevPK) {
				within += l
				nw++
			} else {
				across += l
				na++
			}
		}
		prevKey, prevPK = m.Key, pk
	}
	if nw == 0 || na == 0 {
		t.Fatal("degenerate stream")
	}
	if float64(within)/float64(nw) < 2*float64(across)/float64(na) {
		t.Fatalf("no burst-local clustering: within-mean %.2f, across-mean %.2f",
			float64(within)/float64(nw), float64(across)/float64(na))
	}
}

// TestMultiEmitShape: field-0 keys ascend (right-edge shape); field-1 hits
// a small hot set.
func TestMultiEmitShape(t *testing.T) {
	s := MultiEmit(5000)
	var prevTS []byte
	enumVals := map[byte]int{}
	for _, m := range s.Msgs {
		switch m.Key[0] {
		case 0:
			ts := m.Key[1:9]
			if prevTS != nil && bytes.Compare(ts, prevTS) < 0 {
				t.Fatal("field-0 timestamps not ascending")
			}
			prevTS = ts
		case 1:
			enumVals[m.Key[1]]++
		}
	}
	if len(enumVals) > 100 {
		t.Fatalf("enum cardinality %d exceeds domain", len(enumVals))
	}
	max, total := 0, 0
	for _, c := range enumVals {
		total += c
		if c > max {
			max = c
		}
	}
	if float64(max)/float64(total) < 0.10 {
		t.Fatalf("no hot spot: top enum value %.1f%% of writes", 100*float64(max)/float64(total))
	}
}

func lcp(a, b []byte) int {
	n := min(len(a), len(b))
	i := 0
	for i < n && a[i] == b[i] {
		i++
	}
	return i
}

// TestScatterProfile logs the key-space scatter of each stream — the
// property the buffered tree exists to absorb. Scatter = mean absolute
// rank distance between consecutive arrivals, normalized; postings should
// scatter wide, geo bursts locally, multiemit mixed.
func TestScatterProfile(t *testing.T) {
	for _, s := range []Stream{Postings(200), GeoCovers(2000), MultiEmit(5000)} {
		keys := make([]string, len(s.Msgs))
		for i, m := range s.Msgs {
			keys[i] = string(m.Key)
		}
		sorted := append([]string(nil), keys...)
		sort.Strings(sorted)
		rank := make(map[string]int, len(sorted))
		for i, k := range sorted {
			rank[k] = i
		}
		var dist float64
		for i := 1; i < len(keys); i++ {
			d := rank[keys[i]] - rank[keys[i-1]]
			if d < 0 {
				d = -d
			}
			dist += float64(d)
		}
		norm := dist / float64(len(keys)-1) / float64(len(keys))
		t.Logf("%-10s msgs %7d  normalized scatter %.4f", s.Name, len(s.Msgs), norm)
	}
}
