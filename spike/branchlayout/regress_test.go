package branchlayout

import (
	"bytes"
	"testing"
)

// A groups-b delete on a brim-full page can GROW the encoding (deltas
// becoming restarts as group phases shift); the rebuild must refuse rather
// than silently drop tail separators — a dropped separator is an orphaned
// subtree.
func TestGroupsBFullPageDeleteRefusesOrDeletesExactly(t *testing.T) {
	c := Corpora()[0] // dns
	sp := groupsBS{}
	pristine := make([]byte, PageSize)
	n := sp.Build(pristine, c.Seps, 1)
	page := make([]byte, PageSize)
	refused, deleted := 0, 0
	// Every position on a FRESH brim-full page: a single lucky index must
	// not vouch for the rest (index 0 happens to be drop-free).
	for i := 0; i < n; i++ {
		copy(page, pristine)
		k := c.Seps[i].Key
		if sp.Delete(page, k) {
			deleted++
			if got := pageCount(page); got != n-1 {
				t.Fatalf("delete of separator %d dropped extras: count %d want %d", i, got, n-1)
			}
		} else {
			refused++
			if !bytes.Equal(page, pristine) {
				t.Fatalf("refused delete of separator %d mutated the page", i)
			}
		}
	}
	t.Logf("brim-full deletes: %d exact, %d refused (both correct shapes)", deleted, refused)
}

// The prefix-improvement pass must not index past keys shorter than the
// candidate prefix (150 long-shared-prefix keys followed by a short
// divergent key used to panic Build).
func TestGroupsBShortKeyAfterSharedRun(t *testing.T) {
	long := bytes.Repeat([]byte{'a'}, 200)
	var seps []Sep
	for i := 0; i < 150; i++ {
		k := append(bytes.Clone(long), byte(i/10), byte('0'+i%10))
		seps = append(seps, Sep{Key: k, Ptr: uint64(i + 1)})
	}
	seps = append(seps, Sep{Key: []byte("b"), Ptr: 9999})
	page := make([]byte, PageSize)
	n := groupsB{}.Build(page, seps, 1) // must not panic
	if n < 1 {
		t.Fatalf("nothing fit")
	}
	g := groupsB{}
	for i := 0; i < n; i++ {
		if got := g.Descend(page, seps[i].Key); got != seps[i].Ptr {
			t.Fatalf("separator %d self-route: got %#x want %#x", i, got, seps[i].Ptr)
		}
	}
}
