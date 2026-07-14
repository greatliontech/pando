package bufbranch

import (
	"bytes"
	"sort"
	"testing"

	"github.com/greatliontech/pando/spike/branchlayout"
)

// fixtureSeps builds branch separators from a stream's sorted keys, stride-
// sampled, with small ordinal pointers (taglog tags rely on them).
func fixtureSeps(s Stream, count int) []branchlayout.Sep {
	keys := make([][]byte, len(s.Msgs))
	for i, m := range s.Msgs {
		keys[i] = m.Key
	}
	sort.Slice(keys, func(i, j int) bool { return bytes.Compare(keys[i], keys[j]) < 0 })
	stride := len(keys) / (count + 1)
	var seps []branchlayout.Sep
	for i := stride; i < len(keys) && len(seps) < count; i += stride {
		seps = append(seps, branchlayout.Sep{Key: bytes.Clone(keys[i]), Ptr: uint64(len(seps) + 1)})
	}
	return seps
}

// TestBufferOracle drives every candidate against a model: append until
// full, every buffered key reads back its newest value, absent keys miss
// (fences must never false-negative), drain yields the exact multiset in
// key order (stable within a key), and the buffer is empty after.
func TestBufferOracle(t *testing.T) {
	s := Postings(300)
	seps := fixtureSeps(s, 100)
	for _, cand := range Candidates() {
		t.Run(cand.Name(), func(t *testing.T) {
			page := make([]byte, PageSize)
			n := cand.Init(page, seps, 0x0fff)
			if n != len(seps) {
				t.Fatalf("only %d/%d separators fit", n, len(seps))
			}
			if _, ok := cand.ReadCheck(page, s.Msgs[0].Key); ok {
				t.Fatal("hit on empty buffer")
			}
			var model []Msg
			newest := map[string][]byte{}
			add := func(m Msg) bool {
				if !cand.Append(page, m) {
					return false
				}
				model = append(model, m)
				newest[string(m.Key)] = m.Val
				return true
			}
			// Duplicate keys early: newest-wins and per-key drain stability
			// must be pinned non-vacuously (stream keys are unique).
			add(s.Msgs[0])
			add(Msg{Key: s.Msgs[0].Key, Val: []byte("dup-v2")})
			add(Msg{Key: s.Msgs[0].Key, Val: []byte("dup-v3")})
			for _, m := range s.Msgs[1:] {
				if !add(m) {
					break
				}
			}
			if len(model) < 20 {
				t.Fatalf("only %d messages fit", len(model))
			}
			if got := cand.Count(page); got != len(model) {
				t.Fatalf("count %d, appended %d", got, len(model))
			}
			for k, v := range newest {
				got, ok := cand.ReadCheck(page, []byte(k))
				if !ok {
					t.Fatalf("miss on buffered key %x", k)
				}
				if !bytes.Equal(got, v) {
					t.Fatalf("key %x: stale value", k)
				}
			}
			for i := 0; i < len(model); i += 7 {
				probe := append(bytes.Clone(model[i].Key), 0x01)
				if _, dup := newest[string(probe)]; dup {
					continue
				}
				if _, ok := cand.ReadCheck(page, probe); ok {
					t.Fatalf("hit on absent key %x", probe)
				}
			}
			// Fenced candidates: keys outside the band must miss without
			// scanning; the fence must never false-negative (covered by the
			// buffered-key loop above).
			if _, ok := cand.ReadCheck(page, []byte{0x00}); ok {
				t.Fatal("hit below every key")
			}
			if _, ok := cand.ReadCheck(page, bytes.Repeat([]byte{0xff}, 30)); ok {
				t.Fatal("hit above every key")
			}
			var drained []Msg
			cand.Drain(page, func(m Msg) {
				drained = append(drained, Msg{Key: bytes.Clone(m.Key), Val: bytes.Clone(m.Val)})
			})
			if len(drained) != len(model) {
				t.Fatalf("drained %d, appended %d", len(drained), len(model))
			}
			want := append([]Msg(nil), model...)
			sort.SliceStable(want, func(i, j int) bool { return bytes.Compare(want[i].Key, want[j].Key) < 0 })
			for i := range want {
				if !bytes.Equal(drained[i].Key, want[i].Key) || !bytes.Equal(drained[i].Val, want[i].Val) {
					t.Fatalf("drain order/content mismatch at %d", i)
				}
			}
			if cand.Count(page) != 0 {
				t.Fatal("buffer not empty after drain")
			}
			if _, ok := cand.ReadCheck(page, model[0].Key); ok {
				t.Fatal("hit after drain")
			}
			// Refill after drain must work (bookkeeping reset).
			if !cand.Append(page, model[0]) {
				t.Fatal("append after drain failed")
			}
		})
	}
}

// TestDescendUntouched: the epsilon=1 identity — a buffered page (empty or
// full) descends byte-identically to the plain seg-b page, because the
// buffer lives where Descend never reads. In-page candidates only own the
// gap; sidecar's meta also lives there.
// TestTightGapNoStomp pins the window guard deterministically: a synthetic
// separator set tuned so the gap (24 bytes) cannot hold fenced bookkeeping,
// with 0xAA heap bytes so any stray zero-write is visible — corpus-derived
// pages can have 0x00 at the stomp positions and hide the fault by luck.
func TestTightGapNoStomp(t *testing.T) {
	var seps []branchlayout.Sep
	for i := 0; i < 119; i++ {
		k := bytes.Repeat([]byte{0xAA}, 24)
		k[0], k[1] = byte(i/10), byte('0'+i%10)
		seps = append(seps, branchlayout.Sep{Key: k, Ptr: uint64(i + 1)})
	}
	plain := make([]byte, PageSize)
	segb.Build(plain, seps, 1)
	lo, hi := region(plain)
	if hi-lo >= fenceBlock+4 {
		t.Fatalf("fixture drift: gap %d no longer tight", hi-lo)
	}
	m := Msg{Key: []byte{0x30, 0x30, 0x01}, Val: []byte{0x7}}
	for _, cand := range Candidates() {
		page := make([]byte, PageSize)
		cand.Init(page, seps, 1)
		cand.Append(page, m) // may succeed for unfenced candidates within the window
		cand.ReadCheck(page, m.Key)
		cand.Drain(page, func(Msg) {})
		if !bytes.Equal(page[:lo], plain[:lo]) {
			t.Fatalf("%s: stomped bytes below the buffer window", cand.Name())
		}
		if !bytes.Equal(page[hi:], plain[hi:]) {
			t.Fatalf("%s: stomped bytes above the buffer window", cand.Name())
		}
	}
}

func TestDescendUntouched(t *testing.T) {
	s := Postings(300)
	// Every separator load the benchmarks sweep — the tight-gap loads are
	// where buffer bookkeeping is tempted to stomp the suffix heap.
	for _, load := range []int{50, 100, 150} {
		seps := fixtureSeps(s, load)
		plain := make([]byte, PageSize)
		segb.Build(plain, seps, 0x0fff)
		for _, cand := range Candidates() {
			page := make([]byte, PageSize)
			cand.Init(page, seps, 0x0fff)
			for _, m := range s.Msgs[:200] {
				if !cand.Append(page, m) {
					break
				}
			}
			for i := 0; i < len(s.Msgs); i += 13 {
				k := s.Msgs[i].Key
				if segb.Descend(page, k) != segb.Descend(plain, k) {
					t.Fatalf("%s/s%d: descend diverges from plain page for %x", cand.Name(), load, k)
				}
			}
			// Descend sampling is a weak proxy (a few stomped suffix bytes
			// can slip between probes): everything outside the buffer's
			// legal window must be byte-identical to the plain page.
			lo, hi := region(page)
			if !bytes.Equal(page[:lo], plain[:lo]) {
				t.Fatalf("%s/s%d: bytes below the buffer window differ from plain", cand.Name(), load)
			}
			if !bytes.Equal(page[hi:], plain[hi:]) {
				t.Fatalf("%s/s%d: bytes above the buffer window differ from plain", cand.Name(), load)
			}
		}
	}
}
