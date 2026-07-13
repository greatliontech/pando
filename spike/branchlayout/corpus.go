package branchlayout

import (
	"bytes"

	"github.com/greatliontech/pando/spike/leaflayout"
)

// SepCorpus is a named set of sorted minimized separators plus the full key
// population that routes through them — the descend workload.
type SepCorpus struct {
	Name string
	Seps []Sep
	Keys [][]byte
}

// minSeparator returns the shortest key s with left < s <= right: right's
// prefix one byte past the divergence point. Real branches store these, not
// full keys, and their shortness is what makes per-cell overhead dominate.
func minSeparator(left, right []byte) []byte {
	l := 0
	n := min(len(left), len(right))
	for l < n && left[l] == right[l] {
		l++
	}
	return bytes.Clone(right[:min(l+1, len(right))])
}

// Corpora derives separator sets from the leaf spike's key generators:
// every stride-th adjacent key pair contributes the separator a leaf split
// at that boundary would push up. stride approximates entries-per-leaf, and
// the key population is sized so separators saturate a page — a
// corpus-limited fit would report the corpus size as "fanout" for every
// candidate alike.
func Corpora() []SepCorpus {
	const stride = 40
	big := []leaflayout.Corpus{
		leaflayout.DNSCorpus(26000),
		leaflayout.HLCCorpus(26000),
		leaflayout.RandomCorpus(26000),
	}
	var out []SepCorpus
	for _, c := range big {
		sc := SepCorpus{Name: c.Name}
		for i := stride; i < len(c.Entries); i += stride {
			sc.Seps = append(sc.Seps, Sep{
				Key: minSeparator(c.Entries[i-1].Key, c.Entries[i].Key),
				Ptr: uint64(0x1000 + i),
			})
		}
		for _, e := range c.Entries {
			sc.Keys = append(sc.Keys, e.Key)
		}
		out = append(out, sc)
	}
	return out
}
