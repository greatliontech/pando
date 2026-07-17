package node

import (
	"bytes"
	"encoding/binary"
	"math/rand/v2"
	"sort"
)

// Corpus is a named, deterministic set of sorted unique entries shaped like
// a real consumer's keys. SuffixWidth is the version-suffix width the
// corpus's keys carry (0 = none).
type Corpus struct {
	Name        string
	SuffixWidth int
	Entries     []Entry
}

func rnd(seed uint64) *rand.Rand { return rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15)) }

func randBytes(r *rand.Rand, n int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(r.Uint32())
	}
	return b
}

func finish(name string, w int, es []Entry) Corpus {
	sort.Slice(es, func(i, j int) bool { return bytes.Compare(es[i].Key, es[j].Key) < 0 })
	out := es[:0]
	for i, e := range es {
		if i > 0 && bytes.Equal(es[i-1].Key, e.Key) {
			continue
		}
		out = append(out, e)
	}
	return Corpus{Name: name, SuffixWidth: w, Entries: out}
}

// dnsCorpus: authoritative-DNS-shaped keys — reversed labels with 0xff
// separators (canonical order clusters a zone's names), a 0x00 boundary,
// then class and type big-endian; values are small wire-format-sized
// blobs. Heavy shared prefixes, short keys.
func dnsCorpus(n int) Corpus {
	r := rnd(1)
	tlds := []string{"com", "net", "org", "io", "dev", "gr"}
	letters := "abcdefghijklmnopqrstuvwxyz"
	slds := make([]string, 48)
	for i := range slds {
		w := make([]byte, 4+r.IntN(8))
		for j := range w {
			w[j] = letters[r.IntN(len(letters))]
		}
		slds[i] = string(w)
	}
	subs := []string{"", "www", "mail", "api", "cdn", "ns1", "ns2", "app", "db",
		"stage", "m", "edge", "vpn", "host1", "host2", "host3"}
	types := []uint16{1, 2, 5, 6, 15, 16, 28, 33}
	es := make([]Entry, 0, n)
	for len(es) < n {
		var k []byte
		k = append(k, tlds[r.IntN(len(tlds))]...)
		k = append(k, 0xff)
		k = append(k, slds[r.IntN(len(slds))]...)
		k = append(k, 0xff)
		if s := subs[r.IntN(len(subs))]; s != "" {
			k = append(k, s...)
			k = append(k, 0xff)
		}
		k = append(k, 0x00)
		k = binary.BigEndian.AppendUint16(k, 1) // class IN
		k = binary.BigEndian.AppendUint16(k, types[r.IntN(len(types))])
		es = append(es, Entry{Key: k, Val: randBytes(r, 20+r.IntN(60))})
	}
	return finish("dns", 0, es)
}

// hlcCorpus: protodb-shaped MVCC keys — keyspace prefix, collection id,
// document id, then a bare 12-byte bit-inverted hybrid-logical-clock
// suffix (complemented wall then complemented logical) so newer versions
// sort first; the tree declares width 12, no framing. Adjacent versions of
// one document share almost the whole key; the suffix tail is
// high-entropy.
func hlcCorpus(n int) Corpus {
	r := rnd(2)
	const baseWall = uint64(1_700_000_000_000_000_000)
	es := make([]Entry, 0, n)
	for len(es) < n {
		doc := randBytes(r, 8)
		vers := 1 + r.IntN(4)
		for v := 0; v < vers && len(es) < n; v++ {
			var k []byte
			k = append(k, 'd', 0x00)
			k = binary.BigEndian.AppendUint32(k, uint32(7+r.IntN(3)))
			k = append(k, doc...)
			k = append(k, 0x00)
			wall := baseWall + uint64(r.IntN(1_000_000))*1000
			k = binary.BigEndian.AppendUint64(k, ^wall)
			k = binary.BigEndian.AppendUint32(k, ^uint32(v))
			// ~1 in 6 versions is a zero-length value — the MVCC tombstone
			// shape, which stresses offset-based value bookkeeping.
			vlen := 0
			if r.IntN(6) != 0 {
				vlen = 40 + r.IntN(60)
			}
			es = append(es, Entry{Key: k, Val: randBytes(r, vlen)})
		}
	}
	return finish("hlc", 12, es)
}

// randomCorpus: incompressible 24-byte keys — the adversarial floor where
// prefix compression buys nothing.
func randomCorpus(n int) Corpus {
	r := rnd(3)
	es := make([]Entry, 0, n)
	for len(es) < n {
		es = append(es, Entry{Key: randBytes(r, 24), Val: randBytes(r, 64)})
	}
	return finish("rnd", 0, es)
}

// aaCorpus: a fully deterministic patterned fixture — 0xAA-saturated keys
// and values whose every byte is position-derived, so any stomp that
// corpus randomness could mask by coincidence changes a predictable byte.
func aaCorpus(n int) Corpus {
	es := make([]Entry, 0, n)
	for i := 0; len(es) < n; i++ {
		k := []byte{0xaa, byte(i >> 8), byte(i), 0xaa, byte(i * 7), 0xaa}
		v := make([]byte, 8+(i%40))
		for j := range v {
			v[j] = 0xaa ^ byte(i+j)
		}
		es = append(es, Entry{Key: k, Val: v})
	}
	return finish("aa", 0, es)
}

func corpora() []Corpus {
	return []Corpus{dnsCorpus(3000), hlcCorpus(3000), randomCorpus(3000), aaCorpus(3000)}
}

// leafLayouts enumerates the production leaf layouts.
func leafLayouts() []Leaf {
	return []Leaf{LeafInterleaved{}, LeafSegregated{}}
}

func leafName(l Leaf) string {
	switch l.(type) {
	case LeafInterleaved:
		return "ivl"
	case LeafSegregated:
		return "seg"
	}
	return "?"
}

// testConfig is the baseline test configuration; group target 16 packs
// long delta chains so group-interior splice paths get dense coverage.
func testConfig(w int) *Config {
	return &Config{PageSize: 4096, GroupTarget: 16, SuffixWidth: w, Checksums: true}
}
