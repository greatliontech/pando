package leaflayout

import (
	"bytes"
	"testing"
)

// TestRoundTrip pins every layout against the oracle: what Build consumed,
// DecodeAll returns verbatim and in order; every consumed key Searches to its
// value; mutated and out-of-range keys miss.
func TestRoundTrip(t *testing.T) {
	for _, l := range Layouts() {
		for _, c := range Corpora() {
			t.Run(l.Name()+"/"+c.Name, func(t *testing.T) {
				page := make([]byte, PageSize)
				n := l.Build(page, c.Entries)
				if n < 2*groupTarget {
					t.Fatalf("only %d entries fit; need at least two groups to exercise phase 1", n)
				}
				var got []Entry
				var kb []byte
				l.DecodeAll(page, &kb, func(k, v []byte) {
					got = append(got, Entry{Key: bytes.Clone(k), Val: bytes.Clone(v)})
				})
				if len(got) != n {
					t.Fatalf("DecodeAll returned %d entries, Build consumed %d", len(got), n)
				}
				for i, e := range c.Entries[:n] {
					if !bytes.Equal(got[i].Key, e.Key) {
						t.Fatalf("entry %d key mismatch: got %x want %x", i, got[i].Key, e.Key)
					}
					if !bytes.Equal(got[i].Val, e.Val) {
						t.Fatalf("entry %d value mismatch (key %x): got %d bytes want %d",
							i, e.Key, len(got[i].Val), len(e.Val))
					}
				}
				for i, e := range c.Entries[:n] {
					v, ok := l.Search(page, e.Key, &kb)
					if !ok {
						t.Fatalf("Search missed present key %d: %x", i, e.Key)
					}
					if !bytes.Equal(v, e.Val) {
						t.Fatalf("Search key %d wrong value: got %d bytes want %d", i, len(v), len(e.Val))
					}
				}
				// Miss shapes: last-byte flip, mid-key divergence, strict
				// prefix of a resident key, resident key plus a suffix —
				// the shapes that stress the skip scan's prefix handling.
				for i, e := range c.Entries[:n] {
					probes := [][]byte{}
					m := bytes.Clone(e.Key)
					m[len(m)-1] ^= 0xa5
					probes = append(probes, m)
					m2 := bytes.Clone(e.Key)
					m2[len(m2)/2] ^= 0x5a
					probes = append(probes, m2)
					if len(e.Key) > 4 {
						probes = append(probes, e.Key[:len(e.Key)-3])
					}
					probes = append(probes, append(bytes.Clone(e.Key), 0x00))
					for _, p := range probes {
						if present(c.Entries[:n], p) {
							continue
						}
						if _, ok := l.Search(page, p, &kb); ok {
							t.Fatalf("Search hit absent key (probe from entry %d): %x", i, p)
						}
					}
				}
				if _, ok := l.Search(page, []byte{0x00}, &kb); ok && !bytes.Equal(c.Entries[0].Key, []byte{0x00}) {
					t.Fatal("Search hit before first key")
				}
				if _, ok := l.Search(page, bytes.Repeat([]byte{0xff}, 40), &kb); ok {
					t.Fatal("Search hit past last key")
				}
			})
		}
	}
}

func present(es []Entry, k []byte) bool {
	for _, e := range es {
		if bytes.Equal(e.Key, k) {
			return true
		}
	}
	return false
}

// TestDensity reports entries-per-page per layout and corpus — the input to
// the analytic fanout/depth composition. Not an assertion; densities feed
// the spec decision alongside the benchmarks.
func TestDensity(t *testing.T) {
	for _, c := range Corpora() {
		for _, l := range Layouts() {
			page := make([]byte, PageSize)
			n := l.Build(page, c.Entries)
			t.Logf("%-14s %-4s %4d entries/page", l.Name(), c.Name, n)
		}
	}
}
