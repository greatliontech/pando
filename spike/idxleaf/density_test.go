package idxleaf

import (
	"bytes"
	"math"
	"testing"

	"github.com/greatliontech/pando/internal/node"
)

// leafCase is one shipped layout under measurement — the CONTROLS
// every candidate must beat (naive controls are part of the method:
// a candidate that cannot beat the shipped encodings on the contract
// corpus retires here, in the spike, with its numbers).
// leafCodec is the slice of the leaf surface the harness needs —
// declared locally so the spike depends on the byte codecs alone,
// not the tree tier's full Leaf contract.
type leafCodec interface {
	Build(c *node.Config, page []byte, ents []node.Entry) int
	DecodeAll(c *node.Config, page []byte, kb *[]byte, sink func(k, v []byte, ke *node.KeyExtentRef, ve *node.ExtentRef)) error
}

type leafCase struct {
	name string
	leaf leafCodec
}

var controls = []leafCase{
	{"interleaved", node.LeafInterleaved{}},
	{"segregated", node.LeafSegregated{}},
}

// packPages fills maximal pages from the sorted corpus and returns
// the page count plus every built page — the density harness. Maximal
// packing overstates real occupancy (~70% under random insert), so
// the derived leaves-per-million column is optimistic; the saturated
// touched conclusion is insensitive to that. Its own
// correctness is oracle-checked by the caller: every page must decode
// back to exactly the slice it was built from (conservation +
// identity), so a harness bug cannot mint a density number.
func packPages(t testing.TB, leaf leafCodec, cfg *node.Config, ents []node.Entry) [][]byte {
	t.Helper()
	var pages [][]byte
	for i := 0; i < len(ents); {
		page := make([]byte, cfg.PageSize)
		k := leaf.Build(cfg, page, ents[i:])
		if k <= 0 {
			t.Fatalf("entry %d does not fit an empty page", i)
		}
		var kb []byte
		j := i
		leaf.DecodeAll(cfg, page, &kb, func(kk, vv []byte, ke *node.KeyExtentRef, ve *node.ExtentRef) {
			if ke != nil || ve != nil {
				t.Fatalf("unexpected extent ref in a spike page (entry %d)", j)
			}
			if j >= i+k || !bytes.Equal(kk, ents[j].Key) || !bytes.Equal(vv, ents[j].Val) {
				t.Fatalf("page decode diverges from input at entry %d", j)
			}
			j++
		})
		if j != i+k {
			t.Fatalf("page decoded %d entries, Build reported %d", j-i, k)
		}
		i += k
		pages = append(pages, page)
	}
	return pages
}

// touched is THE spike's one drain model (msgrun.go states the full
// form): the expected number of DISTINCT children a delivery of k
// scattered entries lands on, over L children — L*(1-(1-1/L)^k).
// Applied at batch granularity (L = leaf count, k = batch entries) it
// shows why leaf density alone cannot reduce leaf-COW count: at
// thousands of leaves, touched ~= k at any plausible density.
// Applied at drain granularity (L = fanout F, k = buffer capacity C)
// touched(F, C)/C is the leaf-COW rate a buffered tree pays — a
// heuristic pending end-to-end measurement, not a validated law.
func touched(L float64, k int) float64 {
	if L <= 0 {
		return 0
	}
	return L * (1 - math.Pow(1-1/L, float64(k)))
}

// TestControlDensity measures the shipped layouts' entries-per-page
// on every corpus arm and value size, verifying the harness by
// decode-identity on every page. The numbers are the spike's
// baseline (they go to the commit message; the assertions here pin
// only harness sanity, not empirical values):
func TestControlDensity(t *testing.T) {
	const n = 50_000
	cfg := node.Config{PageSize: 4096, GroupTarget: 16, SuffixWidth: SuffixWidth, Checksums: true}
	for _, arm := range Arms {
		for _, vs := range ValSizes {
			ents := arm.Gen(n, vs, 0xDECAF)
			nents := make([]node.Entry, len(ents))
			for i, e := range ents {
				nents[i] = node.Entry{Key: e.Key, Val: e.Val}
			}
			for _, c := range controls {
				pages := packPages(t, c.leaf, &cfg, nents)
				perPage := float64(n) / float64(len(pages))
				if perPage < 8 {
					t.Fatalf("%s/%s/val%d: %.1f entries/page — the harness or corpus is degenerate", c.name, arm.Name, vs, perPage)
				}
				// The model column: leaves for a 1M-entry tree and the
				// expected distinct-leaf touches for one 32-entry
				// scattered batch (16 ops x 2 index entries — the trace
				// shape) — the quantity leaf-COW volume follows.
				L := 1_000_000 / perPage
				t.Logf("%s arm=%s val=%d: %.1f entries/page (%d pages for %d entries), model: L=%.0f leaves/M, touched/batch=%.1f",
					c.name, arm.Name, vs, perPage, len(pages), n, L, touched(L, 32))
			}
		}
	}
}
