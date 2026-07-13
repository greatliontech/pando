package branchlayout

import (
	"bytes"
	"slices"
	"testing"
)

// TestBranchSplice drives random separator delete/insert sequences against a
// model, verifying after every op that the page routes a probe set exactly
// like the model and that self-routing holds for every resident separator.
func TestBranchSplice(t *testing.T) {
	const p0 = uint64(0x0fff)
	for _, sp := range Splicers() {
		for _, c := range Corpora() {
			t.Run(sp.Name()+"/"+c.Name, func(t *testing.T) {
				var half, pool []Sep
				for i, s := range c.Seps {
					if i%2 == 1 {
						half = append(half, s)
					} else {
						pool = append(pool, s)
					}
				}
				page := make([]byte, PageSize)
				n := sp.Build(page, half, p0)
				if n < 16 {
					t.Fatalf("only %d separators fit", n)
				}
				model := slices.Clone(half[:n])
				maxKey := model[len(model)-1].Key
				pool = slices.DeleteFunc(slices.Clone(pool), func(s Sep) bool {
					return bytes.Compare(s.Key, maxKey) > 0
				})
				pr := rndPerm(len(pool))
				shuffled := make([]Sep, len(pool))
				for i, j := range pr {
					shuffled[i] = pool[j]
				}
				pool = shuffled
				// Slack on a brim-full page: delete LAST entries — the one
				// phase-neutral shape every candidate can honor on a full
				// page (a mid-delete may legitimately refuse: groups-b
				// deltas can become restarts and grow the encoding).
				for i := 0; i < 6; i++ {
					v := model[len(model)-1]
					if !sp.Delete(page, v.Key) {
						t.Fatalf("slack delete failed: %x", v.Key)
					}
					model = model[:len(model)-1]
				}
				verifyBranch(t, sp, page, model, p0, c.Keys, -1)

				r := rndPerm(400)
				for op, rv := range r {
					if rv%2 == 0 && len(model) > 16 {
						i := rv % len(model)
						k := model[i].Key
						if sp.Delete(page, k) {
							model = slices.Delete(model, i, i+1)
						} else {
							// Legal refusal only for the rebuild splicer on
							// a page where the delete would grow past
							// capacity; the page must be untouched.
							verifyBranch(t, sp, page, model, p0, c.Keys, op)
						}
					} else if len(pool) > 0 {
						s := pool[0]
						pool = pool[1:]
						if sp.Insert(page, s) {
							i, _ := slices.BinarySearchFunc(model, s, func(a, b Sep) int {
								return bytes.Compare(a.Key, b.Key)
							})
							model = slices.Insert(model, i, s)
						}
					}
					verifyBranch(t, sp, page, model, p0, c.Keys, op)
				}
			})
		}
	}
}

func verifyBranch(t *testing.T, b Branch, page []byte, model []Sep, p0 uint64, probes [][]byte, op int) {
	t.Helper()
	if pageCount(page) != len(model) {
		t.Fatalf("op %d: page count %d, model %d", op, pageCount(page), len(model))
	}
	for i, s := range model {
		if got := b.Descend(page, s.Key); got != s.Ptr {
			t.Fatalf("op %d: separator %d self-route: got %#x want %#x", op, i, got, s.Ptr)
		}
	}
	// Route a strided sample of the key population.
	for i := 0; i < len(probes); i += 97 {
		k := probes[i]
		want := oracle(model, p0, k)
		if got := b.Descend(page, k); got != want {
			t.Fatalf("op %d: key %x: got %#x want %#x", op, k, got, want)
		}
	}
	auditBranch(t, b, page, len(model), op)
}

// auditBranch recomputes structural invariants from independent walks —
// DataEnd and region bookkeeping must be READ by something or mutations to
// them are vacuously green.
func auditBranch(t *testing.T, b Branch, page []byte, want int, op int) {
	t.Helper()
	n := pageCount(page)
	if n != want {
		t.Fatalf("op %d: count %d want %d", op, n, want)
	}
	de := int(le.Uint16(page[2:]))
	p := pagePrefix(page)
	switch b.(type) {
	case groveBS:
		if de != headerSize+4*n {
			t.Fatalf("op %d: grove DataEnd %d want %d", op, de, headerSize+4*n)
		}
		top, minOff := int(le.Uint16(page[6:])), ContentEnd
		for i := 0; i < n; i++ {
			if o := int(le.Uint16(page[headerSize+4*i:])); o < minOff {
				minOff = o
			}
		}
		if n > 0 && top != minOff {
			t.Fatalf("op %d: cellTop %d, min cell offset %d", op, top, minOff)
		}
	case segBS:
		hb := headerSize + 2*(n+1)
		sentinel := int(le.Uint16(page[headerSize+2*n:]))
		if de != hb+sentinel {
			t.Fatalf("op %d: seg DataEnd %d want heapBase %d + sentinel %d", op, de, hb, sentinel)
		}
		prev := -1
		for i := 0; i <= n; i++ {
			o := int(le.Uint16(page[headerSize+2*i:]))
			if o < prev {
				t.Fatalf("op %d: directory offsets not monotone at %d: %d < %d", op, i, o, prev)
			}
			prev = o
		}
		if de > ContentEnd-p-8*n {
			t.Fatalf("op %d: heap end %d overlaps ptr array %d", op, de, ContentEnd-p-8*n)
		}
	case groupsBS:
		nR := int(le.Uint16(page[6:]))
		ptrBase := ContentEnd - p - 8*n
		sum, base := 0, 0
		for j := 0; j < nR; j++ {
			tb := ptrBase - gTableEntry*(j+1)
			if got := int(le.Uint16(page[tb+2:])); got != base {
				t.Fatalf("op %d: group %d Base %d want %d", op, j, got, base)
			}
			cnt := int(page[tb+4])
			sum += cnt
			base += cnt
		}
		if sum != n {
			t.Fatalf("op %d: group counts sum %d want %d", op, sum, n)
		}
		if de > ptrBase-gTableEntry*nR {
			t.Fatalf("op %d: data end %d overlaps table %d", op, de, ptrBase-gTableEntry*nR)
		}
	}
}

// rndPerm returns a deterministic pseudo-random permutation of [0,n).
func rndPerm(n int) []int {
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
