package node

import (
	"bytes"
	"fmt"
	"runtime"
	"testing"
)

// The node package's benchmark suite: point search (hit and miss),
// full-page decode and scan, the leaf splice cycle, branch descend, and
// the buffer message lifecycle, over the consumer-shaped corpora.
// Decision-grade numbers come from the quiet-box protocol (one session,
// pinned core, count>=6, benchstat); cross-run absolutes are not
// comparable.

type benchFixture struct {
	cfg  *Config
	page []byte
	keys [][]byte
	miss [][]byte
}

func benchBuild(l leaf, c Corpus) benchFixture {
	cfg := testConfig(c.SuffixWidth)
	page := make([]byte, cfg.PageSize)
	n := l.Build(cfg, page, c.Entries)
	f := benchFixture{cfg: cfg, page: page}
	for _, e := range c.Entries[:n] {
		f.keys = append(f.keys, e.Key)
		m := bytes.Clone(e.Key)
		m[len(m)-1] ^= 0xa5
		if !present(c.Entries[:n], m) {
			f.miss = append(f.miss, m)
		}
	}
	r := rnd(9)
	r.Shuffle(len(f.keys), func(i, j int) { f.keys[i], f.keys[j] = f.keys[j], f.keys[i] })
	r.Shuffle(len(f.miss), func(i, j int) { f.miss[i], f.miss[j] = f.miss[j], f.miss[i] })
	return f
}

func benchForAll(b *testing.B, fn func(b *testing.B, l leaf, f benchFixture)) {
	for _, c := range []Corpus{dnsCorpus(3000), hlcCorpus(3000), randomCorpus(3000)} {
		for _, l := range leafLayouts() {
			f := benchBuild(l, c)
			b.Run(c.Name+"/"+leafName(l), func(b *testing.B) { fn(b, l, f) })
		}
	}
}

//gofresh:pure
func BenchmarkSearchHit(b *testing.B) {
	benchForAll(b, func(b *testing.B, l leaf, f benchFixture) {
		var kb []byte
		var sink uint64
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; b.Loop(); i++ {
			v, _, _, ok, _ := l.Search(f.cfg, f.page, f.keys[i%len(f.keys)], &kb, nil)
			if !ok {
				b.Fatal("miss on resident key")
			}
			sink += uint64(len(v))
		}
		runtime.KeepAlive(sink)
	})
}

//gofresh:pure
func BenchmarkSearchMiss(b *testing.B) {
	benchForAll(b, func(b *testing.B, l leaf, f benchFixture) {
		var kb []byte
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; b.Loop(); i++ {
			if _, _, _, ok, _ := l.Search(f.cfg, f.page, f.miss[i%len(f.miss)], &kb, nil); ok {
				b.Fatal("hit on absent key")
			}
		}
	})
}

//gofresh:pure
func BenchmarkDecodeKeys(b *testing.B) {
	benchForAll(b, func(b *testing.B, l leaf, f benchFixture) {
		var kb []byte
		var sink uint64
		visit := func(k, v []byte, ke *KeyExtentRef, ve *ExtentRef) {
			sink += uint64(len(k)) + uint64(k[0])
		}
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			l.DecodeAll(f.cfg, f.page, &kb, visit)
		}
		runtime.KeepAlive(sink)
	})
}

//gofresh:pure
func BenchmarkScan(b *testing.B) {
	benchForAll(b, func(b *testing.B, l leaf, f benchFixture) {
		var kb []byte
		var sink uint64
		visit := func(k, v []byte, ke *KeyExtentRef, ve *ExtentRef) {
			sink += uint64(len(k)) + uint64(k[0])
			if len(v) > 0 {
				sink += uint64(v[0]) + uint64(v[len(v)-1])
			}
		}
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			l.DecodeAll(f.cfg, f.page, &kb, visit)
		}
		runtime.KeepAlive(sink)
	})
}

// BenchmarkSplice: one delete + one reinsert of a resident entry per
// iteration — the leaf mutation cycle. Keys are visited in a shuffled
// permutation (a fixed stride shares factors with some fixtures' entry
// counts and silently cycles a subset), and the page is restored from a
// prebuilt template every 64 iterations (delete/reinsert churn migrates
// entries across groups; an unbounded run would measure a decayed
// grouping shape, while StopTimer+Build would drown profiles and force
// per-reset ReadMemStats pauses).
//
//gofresh:pure
func BenchmarkSplice(b *testing.B) {
	for _, c := range []Corpus{dnsCorpus(3000), hlcCorpus(3000), randomCorpus(3000)} {
		for _, l := range leafLayouts() {
			cfg := testConfig(c.SuffixWidth)
			probe := make([]byte, cfg.PageSize)
			n := l.Build(cfg, probe, c.Entries)
			var sc Scratch
			tmpl := make([]byte, cfg.PageSize)
			l.Build(cfg, tmpl, c.Entries)
			for i := 0; i < 4; i++ {
				if _, ok, _ := l.Delete(cfg, tmpl, &sc, c.Entries[n-1-i].Key, nil); !ok {
					b.Fatal("slack delete failed")
				}
			}
			ents := c.Entries[:n-4]
			page := make([]byte, cfg.PageSize)
			perm := rnd(11).Perm(len(ents))
			b.Run(c.Name+"/"+leafName(l), func(b *testing.B) {
				copy(page, tmpl)
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; b.Loop(); i++ {
					if i&63 == 63 {
						copy(page, tmpl)
					}
					e := ents[perm[i%len(perm)]]
					if _, ok, _ := l.Delete(cfg, page, &sc, e.Key, nil); !ok {
						b.Fatalf("delete failed for resident key %x", e.Key)
					}
					if ok, _ := l.Insert(cfg, page, &sc, e, nil); !ok {
						b.Fatalf("reinsert failed for %x", e.Key)
					}
				}
			})
		}
	}
}

// BenchmarkBranchDescend routes the full key population through a
// built separator page — the interior routing workload.
//
//gofresh:pure
func BenchmarkBranchDescend(b *testing.B) {
	for _, c := range sepCorpora() {
		for _, l := range branchLayouts() {
			cfg := testConfig(0)
			page := make([]byte, cfg.PageSize)
			n := l.Build(cfg, page, c.Seps, 1)
			if n < 8 {
				b.Fatalf("only %d separators fit", n)
			}
			keys := make([][]byte, len(c.Keys))
			copy(keys, c.Keys)
			r := rnd(13)
			r.Shuffle(len(keys), func(i, j int) { keys[i], keys[j] = keys[j], keys[i] })
			b.Run(c.Name+"/"+branchName(l), func(b *testing.B) {
				var sink uint64
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; b.Loop(); i++ {
					id, _ := l.Descend(cfg, page, keys[i%len(keys)], nil)
					sink += uint64(id)
				}
				runtime.KeepAlive(sink)
			})
		}
	}
}

// BenchmarkBranchDecode prices the branch decode walks through the
// interface, as the tree calls them — DecodeAll (splice rebuilds via
// MergedSeps, the cursor's ensureKids) and per-index SepAt (the merge
// cursor's childPtrAt/fullSepLow). This is the handle that keeps the
// deliberately duplicated decode bodies honest: extracting them into
// a shared non-inlinable core once measured DecodeAll at 3-4x with an
// unconditional SepAt alloc, invisible to every other benchmark.
// Cap: sepCorpora's minimized separators never overflow, so the at/
// arm prices only the non-overflow decode (TestSepAtMatchesDecodeAll
// owns the ovf corpus).
//
//gofresh:pure
func BenchmarkBranchDecode(b *testing.B) {
	for _, c := range sepCorpora() {
		for _, l := range branchLayouts() {
			cfg := testConfig(0)
			page := make([]byte, cfg.PageSize)
			n := l.Build(cfg, page, c.Seps, 1)
			if n < 8 {
				b.Fatalf("only %d separators fit", n)
			}
			b.Run("all/"+c.Name+"/"+branchName(l), func(b *testing.B) {
				var kb []byte
				var sink uint64
				visit := func(s Sep) {
					sink += uint64(s.Ptr) + uint64(len(s.Key))
				}
				b.ReportAllocs()
				b.ResetTimer()
				for b.Loop() {
					l.DecodeAll(cfg, page, &kb, visit)
				}
				runtime.KeepAlive(sink)
			})
			b.Run("at/"+c.Name+"/"+branchName(l), func(b *testing.B) {
				var kb []byte
				var sink uint64
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; b.Loop(); i++ {
					s, _ := l.SepAt(cfg, page, i%n, &kb)
					sink += uint64(s.Ptr) + uint64(len(s.Key))
				}
				runtime.KeepAlive(sink)
			})
		}
	}
}

// BenchmarkBufferAppendDrain: the buffered-branch message lifecycle —
// append until full, drain, repeat.
//
//gofresh:pure
func BenchmarkBufferAppendDrain(b *testing.B) {
	msgs := msgStream(600)
	seps := fixtureSeps(msgs, 100)
	for _, cfg := range bufferedConfigs() {
		l := BranchBuffered{}
		page := make([]byte, cfg.PageSize)
		if l.Build(cfg, page, seps, 1) != len(seps) {
			b.Fatal("build failed")
		}
		b.Run(cfgName(cfg), func(b *testing.B) {
			var sink uint64
			drain := func(m Msg) { sink += uint64(len(m.Key)) }
			j := 0
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				if ok, _ := l.AppendMessage(cfg, page, msgs[j%len(msgs)]); !ok {
					l.DrainBuffer(cfg, page, drain)
				}
				j++
			}
			runtime.KeepAlive(sink)
		})
	}
}

// BenchmarkBufferedSplice prices one guarded separator splice — the
// cold structural path (once per branch split in the drain-split
// flow): guard cluster, splice body, buffer re-init — on a page
// restored from a built template each iteration (the restore is
// inside the measured op).
//
//gofresh:pure
func BenchmarkBufferedSplice(b *testing.B) {
	msgs := msgStream(600)
	seps := fixtureSeps(msgs, 100)
	for _, cfg := range bufferedConfigs() {
		extra := Sep{Key: append(bytes.Clone(seps[0].Key), 0x01), Ptr: 0x7777}
		l := BranchBuffered{}
		tmpl := make([]byte, cfg.PageSize)
		if l.Build(cfg, tmpl, seps, 1) != len(seps) {
			b.Fatal("build failed")
		}
		page := make([]byte, cfg.PageSize)
		b.Run(cfgName(cfg), func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				copy(page, tmpl)
				if ok, _ := l.InsertSep(cfg, page, extra, nil); !ok {
					b.Fatal("insert refused")
				}
			}
		})
	}
}

// BenchmarkDispatch: the algebra-boundary question, kept for re-running
// against future toolchains — what does one page-granular operation cost
// through each dispatch strategy? Same fixture, same keys, same concrete
// implementation:
//
//	direct        concrete method call
//	iface         through the leaf interface, target hidden from
//	              devirtualization behind a noinline call
//	generic       constraint-as-interface, concrete instantiation,
//	              natural inlining
//	generic-deep  same, but the generic body cannot inline — emulating a
//	              deep call graph, where gcshape dictionary calls bite
//
//gofresh:pure
func BenchmarkDispatch(b *testing.B) {
	for _, c := range []Corpus{dnsCorpus(3000), hlcCorpus(3000), randomCorpus(3000)} {
		concrete := LeafSegregated{}
		f := benchBuild(concrete, c)
		// Resolved ONCE, outside the timed loop: the noinline boundary
		// keeps hl's concrete type opaque, so the iface arm times one
		// interface dispatch and nothing else.
		hl := hiddenLeaf()
		modes := []struct {
			name string
			fn   func(cfg *Config, page, key []byte, kb *[]byte) ([]byte, ExtentRef, bool, bool)
		}{
			{"direct", func(cfg *Config, p, k []byte, kb *[]byte) ([]byte, ExtentRef, bool, bool) {
				v, ve, hasVE, ok, _ := concrete.Search(cfg, p, k, kb, nil)
				return v, ve, hasVE, ok
			}},
			{"iface", func(cfg *Config, p, k []byte, kb *[]byte) ([]byte, ExtentRef, bool, bool) {
				v, ve, hasVE, ok, _ := hl.Search(cfg, p, k, kb, nil)
				return v, ve, hasVE, ok
			}},
			{"generic", func(cfg *Config, p, k []byte, kb *[]byte) ([]byte, ExtentRef, bool, bool) {
				return searchGeneric(concrete, cfg, p, k, kb)
			}},
			{"generic-deep", func(cfg *Config, p, k []byte, kb *[]byte) ([]byte, ExtentRef, bool, bool) {
				return searchGenericDeep(concrete, cfg, p, k, kb)
			}},
		}
		for _, m := range modes {
			b.Run(c.Name+"/"+m.name, func(b *testing.B) {
				var kb []byte
				var sink uint64
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; b.Loop(); i++ {
					v, _, _, ok := m.fn(f.cfg, f.page, f.keys[i%len(f.keys)], &kb)
					if !ok {
						b.Fatal("miss")
					}
					sink += uint64(len(v))
				}
				runtime.KeepAlive(sink)
			})
		}
	}
}

// hiddenLeaf defeats interface devirtualization behind a noinline
// call the compiler cannot see through — a local, never a writable
// package variable, so no mutated dynamic state escapes the call.
//
//go:noinline
func hiddenLeaf() leaf {
	for _, l := range leafLayouts() {
		if _, ok := l.(LeafSegregated); ok {
			return l
		}
	}
	return nil
}

func searchGeneric[L leaf](l L, cfg *Config, page, key []byte, kb *[]byte) ([]byte, ExtentRef, bool, bool) {
	v, ve, hasVE, ok, _ := l.Search(cfg, page, key, kb, nil)
	return v, ve, hasVE, ok
}

//go:noinline
func searchGenericDeep[L leaf](l L, cfg *Config, page, key []byte, kb *[]byte) ([]byte, ExtentRef, bool, bool) {
	v, ve, hasVE, ok, _ := l.Search(cfg, page, key, kb, nil)
	return v, ve, hasVE, ok
}

// BenchmarkSidecarSpillDrain: the sidecar lifecycle — append until the
// window is full, spill the run into the sidecar, and when the sidecar
// cannot absorb a spill, drain both runs — the path the two-run merge
// runs on, twice per cycle (the spill's merge into the sidecar, the
// drain's to the sink).
//
//gofresh:pure
func BenchmarkSidecarSpillDrain(b *testing.B) {
	msgs := msgStream(600)
	seps := fixtureSeps(msgs, 100)
	cfg := sidecarConfig(false)
	l := BranchBuffered{}
	page := make([]byte, cfg.PageSize)
	if l.Build(cfg, page, seps, 1) != len(seps) {
		b.Fatal("build failed")
	}
	side := newEmptySidecar(cfg)
	if !setSidecar(l, cfg, page, side, 3) {
		b.Fatal("link refused")
	}
	sc := &Scratch{}
	var sink uint64
	drain := func(m Msg) { sink += uint64(len(m.Key)) }
	j := 0
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		m := msgs[j%len(msgs)]
		if !appendMessage(l, cfg, page, m) && !spillMessage(l, cfg, page, side, sc, m) {
			l.DrainSpilled(cfg, page, side, sc, drain)
			if !appendMessage(l, cfg, page, m) {
				b.Fatal("append after drain refused")
			}
		}
		j++
	}
	runtime.KeepAlive(sink)
}

// BenchmarkMergedRun is the tree's merged view over a page and its
// sidecar chain at depths one, four and eight: the counting walk that
// sizes the scratch and the caller's buffer, the collection, and the
// fold — per view, into a warm buffer.
//
//gofresh:pure
func BenchmarkMergedRun(b *testing.B) {
	cfg := sidecarConfig(false)
	l := BranchBuffered{}
	for _, depth := range []int{1, 4, 8} {
		b.Run(fmt.Sprintf("depth%d", depth), func(b *testing.B) {
			sc := &Scratch{}
			page, chain := buildMergedRunFixture(b, cfg, sc, depth, 40000, func(Msg, bool) {})
			var out []Msg
			var sink uint64
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				out = mergedRun(l, cfg, page, chain, sc, out[:0])
				sink += uint64(len(out))
			}
			runtime.KeepAlive(sink)
		})
	}
}

// BenchmarkBranchBuild is the branch page build over each corpus's
// separators, both layouts: the fill and the encoding, per page.
//
//gofresh:pure
func BenchmarkBranchBuild(b *testing.B) {
	for _, c := range sepCorpora() {
		for _, l := range branchLayouts() {
			cfg := testConfig(0)
			page := make([]byte, cfg.PageSize)
			b.Run(c.Name+"/"+branchName(l), func(b *testing.B) {
				var sink uint64
				b.ReportAllocs()
				b.ResetTimer()
				for b.Loop() {
					sink += uint64(l.Build(cfg, page, c.Seps, 1))
				}
				runtime.KeepAlive(sink)
			})
		}
	}
}
