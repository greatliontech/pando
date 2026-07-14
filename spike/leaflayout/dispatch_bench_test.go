package leaflayout

import "testing"

// BenchmarkDispatch: the algebra-boundary question — what does one page-
// granular operation cost through each dispatch strategy? Same fixture,
// same keys, same concrete implementation (segregated leaf, skip search):
//
//	direct           concrete method call
//	iface            through the Layout interface, target hidden from
//	                 devirtualization behind a package var
//	generic          Tree[L Layout]-style: constraint-as-interface,
//	                 concrete instantiation, natural inlining
//	generic-deep     same, but the generic body cannot inline — emulating
//	                 a real tree package's deep call graph, where gcshape
//	                 stenciling and dictionary calls actually bite
func BenchmarkDispatch(b *testing.B) {
	for _, c := range Corpora() {
		concrete := seg{name: "segkeys", skip: true}
		f := build(concrete, c)
		modes := []struct {
			name string
			fn   func(page, key []byte, kb *[]byte) ([]byte, bool)
		}{
			{"direct", func(p, k []byte, kb *[]byte) ([]byte, bool) {
				return concrete.Search(p, k, kb)
			}},
			{"iface", func(p, k []byte, kb *[]byte) ([]byte, bool) {
				return hidden.Search(p, k, kb)
			}},
			{"generic", func(p, k []byte, kb *[]byte) ([]byte, bool) {
				return searchGeneric(concrete, p, k, kb)
			}},
			{"generic-deep", func(p, k []byte, kb *[]byte) ([]byte, bool) {
				return searchGenericDeep(concrete, p, k, kb)
			}},
		}
		for _, m := range modes {
			b.Run(c.Name+"/"+m.name, func(b *testing.B) {
				var kb []byte
				for i := 0; b.Loop(); i++ {
					v, ok := m.fn(f.page, f.keys[i%len(f.keys)], &kb)
					if !ok {
						b.Fatal("miss")
					}
					Sink += uint64(len(v))
				}
			})
		}
	}
}

// hidden defeats interface devirtualization: assigned through a slice the
// compiler cannot see through.
var hidden Layout

func init() {
	ls := Layouts()
	for _, l := range ls {
		if l.Name() == "segkeys-skip" {
			hidden = l
		}
	}
}

func searchGeneric[L Layout](l L, page, key []byte, kb *[]byte) ([]byte, bool) {
	return l.Search(page, key, kb)
}

//go:noinline
func searchGenericDeep[L Layout](l L, page, key []byte, kb *[]byte) ([]byte, bool) {
	return l.Search(page, key, kb)
}
