package leaflayout

import (
	"bytes"
	"slices"
	"testing"
)

// Splicers enumerates the mutation candidates. Skip variants share their
// layout's bytes; splice is search-variant-independent.
func Splicers() []Splicer {
	return []Splicer{
		ivl{name: "gmdb"},
		ivl{name: "anchor", anchor: true},
		seg{name: "segkeys"},
	}
}

// TestSplice drives random delete/insert sequences against a model slice,
// verifying the full page decodes to the model after every operation. The
// page is built from alternating corpus entries so the withheld half inserts
// everywhere — group heads, group middles, before the first key, after the
// last.
func TestSplice(t *testing.T) {
	for _, sp := range Splicers() {
		for _, c := range Corpora() {
			t.Run(sp.Name()+"/"+c.Name, func(t *testing.T) {
				var half, pool []Entry
				for i, e := range c.Entries {
					if i%2 == 1 {
						half = append(half, e)
					} else {
						pool = append(pool, e)
					}
				}
				page := make([]byte, PageSize)
				n := sp.Build(page, half)
				if n < 2*groupTarget {
					t.Fatalf("only %d entries fit", n)
				}
				model := slices.Clone(half[:n])
				// Only pool keys inside the page's key range stay
				// splice-relevant; keys beyond the last resident key would
				// belong to the next page in a real tree but are legal here.
				maxKey := model[len(model)-1].Key
				pool = slices.DeleteFunc(slices.Clone(pool), func(e Entry) bool {
					return bytes.Compare(e.Key, maxKey) > 0
				})
				// Shuffled insert order: ascending consumption is a
				// sequential-insert bias and reaches the below-first-key
				// (group-head) path at most once, at op 0.
				pr := rnd(17)
				pr.Shuffle(len(pool), func(i, j int) { pool[i], pool[j] = pool[j], pool[i] })
				// Slack so inserts don't spuriously fail on a brim-full page.
				for i := 0; i < 6; i++ {
					victim := model[len(model)/2]
					if !sp.Delete(page, victim.Key) {
						t.Fatalf("slack delete failed for %x", victim.Key)
					}
					model = slices.DeleteFunc(model, func(e Entry) bool {
						return bytes.Equal(e.Key, victim.Key)
					})
				}
				verify(t, sp, page, model, -1)

				r := rnd(42)
				for op := 0; op < 400; op++ {
					if r.IntN(2) == 0 && len(model) > 2*groupTarget {
						i := r.IntN(len(model))
						k := model[i].Key
						if !sp.Delete(page, k) {
							t.Fatalf("op %d: delete of resident key failed: %x", op, k)
						}
						model = slices.Delete(model, i, i+1)
					} else if len(pool) > 0 {
						e := pool[0]
						pool = pool[1:]
						if sp.Insert(page, e) {
							i, _ := slices.BinarySearchFunc(model, e, func(a, b Entry) int {
								return bytes.Compare(a.Key, b.Key)
							})
							model = slices.Insert(model, i, e)
						} else {
							verify(t, sp, page, model, op) // failed insert must leave the page intact
						}
					}
					verify(t, sp, page, model, op)
				}
			})
		}
	}
}

func verify(t *testing.T, l Layout, page []byte, model []Entry, op int) {
	t.Helper()
	var got []Entry
	var kb []byte
	l.DecodeAll(page, &kb, func(k, v []byte) {
		got = append(got, Entry{Key: bytes.Clone(k), Val: bytes.Clone(v)})
	})
	if len(got) != len(model) {
		t.Fatalf("op %d: page has %d entries, model %d", op, len(got), len(model))
	}
	for i := range model {
		if !bytes.Equal(got[i].Key, model[i].Key) {
			t.Fatalf("op %d: entry %d key = %x, want %x", op, i, got[i].Key, model[i].Key)
		}
		if !bytes.Equal(got[i].Val, model[i].Val) {
			t.Fatalf("op %d: entry %d (key %x) value mismatch: %d bytes, want %d",
				op, i, model[i].Key, len(got[i].Val), len(model[i].Val))
		}
	}
	if pageCount(page) != len(model) {
		t.Fatalf("op %d: header count %d, model %d", op, pageCount(page), len(model))
	}
	auditPage(t, l, page, model, op)
}

// auditPage recomputes structural invariants from an independent walk:
// group counts sum to the header count, groups pack contiguously from the
// header, the walked data end matches the DataEnd header, and (segregated)
// the stored value-region base matches the model's total value bytes.
func auditPage(t *testing.T, l Layout, page []byte, model []Entry, op int) {
	t.Helper()
	nR := pageRestarts(page)
	sum := 0
	for j := 0; j < nR; j++ {
		sum += restartCnt(page, j)
	}
	if sum != len(model) {
		t.Fatalf("op %d: group counts sum to %d, model has %d", op, sum, len(model))
	}
	end := headerSize
	for j := 0; j < nR; j++ {
		off := restartOff(page, j)
		if off != end {
			t.Fatalf("op %d: group %d starts at %d, walk expected %d", op, j, off, end)
		}
		cnt := restartCnt(page, j)
		kl := int(le.Uint16(page[off+1:]))
		switch l.(type) {
		case seg:
			end = off + 5 + kl
			for i := 1; i < cnt; i++ {
				end += 7 + int(le.Uint16(page[end+3:]))
			}
		case ivl: // splicers are gmdb field order
			end = off + 7 + kl + int(le.Uint32(page[off+3:]))
			for i := 1; i < cnt; i++ {
				end += 9 + int(le.Uint16(page[end+3:])) + int(le.Uint32(page[end+5:]))
			}
		}
	}
	if de := int(le.Uint16(page[4:])); de != end {
		t.Fatalf("op %d: DataEnd header %d, walked %d", op, de, end)
	}
	if s, ok := l.(seg); ok {
		total := 0
		for _, e := range model {
			total += len(e.Val)
		}
		want := s.vregEnd(page) - total
		if vbase(page) != want {
			t.Fatalf("op %d: vbase header %d, model implies %d", op, vbase(page), want)
		}
	}
}
