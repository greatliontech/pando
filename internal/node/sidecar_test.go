package node

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"runtime"
	"testing"
)

func zeroPage(cfg *Config) []byte { return make([]byte, cfg.PageSize) }

// A sidecar's header has only a type byte. Even on a nonempty page,
// the message count lives solely in the run trailer, before any footer.
func checkSidecarCount(t *testing.T, cfg *Config, side []byte, want int) {
	t.Helper()
	if got := [12]byte(side); got != [12]byte{0x07} {
		t.Fatalf("sidecar header %x, want type 07 followed by zeros", got)
	}
	end := len(side)
	if cfg.Encrypted {
		end -= 40
	} else if cfg.Checksums {
		end -= 8
	}
	if got := int(binary.LittleEndian.Uint16(side[end-4:])); got != want {
		t.Fatalf("sidecar trailer count %d, model %d", got, want)
	}
	if got := sidecarCount(cfg, side); got != want {
		t.Fatalf("decoded sidecar count %d, model %d", got, want)
	}
}

// TestSidecarSpillOracle: appends overflow the in-page run into the
// sidecar via SpillMessage; reads see the newest message across both
// runs (in-page strictly newer); the merged drain yields the exact
// multiset in key order, sidecar entries first on equal keys — global
// arrival order — and empties both runs.
func TestSidecarSpillOracle(t *testing.T) {
	msgs := msgStream(600)
	// 100 separators shrink the in-page window so several spills fit the
	// sidecar before it fills.
	seps := fixtureSeps(msgs, 100)
	l := BranchBuffered{}
	raw, encrypted := sidecarConfig(false), sidecarConfig(true)
	raw.Checksums, encrypted.Checksums = false, false
	encrypted.Encrypted = true
	for _, tc := range []struct {
		name string
		cfg  *Config
	}{
		{"plain", sidecarConfig(false)},
		{"fenced", sidecarConfig(true)},
		{"raw", raw},
		{"encrypted", encrypted},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := tc.cfg
			var sc Scratch
			page := make([]byte, cfg.PageSize)
			if n := l.Build(cfg, page, seps, 0x0fff); n != len(seps) {
				t.Fatalf("only %d separators fit", n)
			}
			side := bytes.Repeat([]byte{0xff}, cfg.PageSize)
			InitSidecar(cfg, side)
			checkSidecarCount(t, cfg, side, 0)
			if !setSidecar(l, cfg, page, side, 0x51de) {
				t.Fatal("SetSidecar failed")
			}
			if id, ok := sidecar(l, cfg, page); !ok || id != 0x51de {
				t.Fatalf("Sidecar() = %#x, %v", id, ok)
			}
			var model []Msg
			newest := map[string]Msg{}
			spills := 0
			add := func(m Msg) bool {
				if !appendMessage(l, cfg, page, m) {
					if !spillMessage(l, cfg, page, side, &sc, m) {
						return false
					}
					// All earlier arrivals have spilled; m starts the next run.
					checkSidecarCount(t, cfg, side, len(model))
					spills++
				}
				model = append(model, m)
				newest[string(m.Key)] = m
				return true
			}
			// Duplicate keys spread across spill boundaries: the same key
			// must land in both runs so tie-order is pinned non-vacuously.
			dupKey := msgs[0].Key
			add(msgs[0])
			for _, m := range msgs[1:] {
				if !add(m) {
					break
				}
				if len(model)%17 == 0 {
					if !add(Msg{Op: 7, Key: dupKey, Val: []byte{byte(len(model))}}) {
						break
					}
				}
			}
			if spills < 2 {
				t.Fatalf("only %d spills; the sidecar path is under-exercised", spills)
			}
			if got := bufferCount(l, cfg, page) + sidecarCount(cfg, side); got != len(model) {
				t.Fatalf("counts sum %d, appended %d", got, len(model))
			}
			if sidecarCount(cfg, side) == 0 {
				t.Fatal("nothing spilled to the sidecar")
			}
			// Newest-wins across runs: in-page first, then sidecar.
			read := func(key []byte) (Msg, bool) {
				if m, ok := bufferRead(l, cfg, page, key); ok {
					return m, true
				}
				return sidecarRead(cfg, side, key)
			}
			for k, want := range newest {
				got, ok := read([]byte(k))
				if !ok {
					t.Fatalf("miss on buffered key %x", k)
				}
				if !sameMessage(got, want) {
					t.Fatalf("key %x: stale message (got op %d val %x)", k, got.Op, got.Val)
				}
			}
			for i := 0; i < len(model); i += 7 {
				probe := append(bytes.Clone(model[i].Key), 0x01)
				if _, dup := newest[string(probe)]; dup {
					continue
				}
				if _, ok := read(probe); ok {
					t.Fatalf("hit on absent key %x", probe)
				}
			}
			// Premise pin: the dup key is resident in BOTH runs right now,
			// so the tie-order assertion below cannot pass vacuously.
			if _, ok := bufferRead(l, cfg, page, dupKey); !ok {
				t.Fatal("premise: dup key not in the in-page run")
			}
			if _, ok := sidecarRead(cfg, side, dupKey); !ok {
				t.Fatal("premise: dup key not in the sidecar run")
			}
			// Merged drain: exact multiset, key order, arrival-stable.
			var drained []Msg
			l.DrainSpilled(cfg, page, side, &Scratch{}, func(m Msg) {
				drained = append(drained, Msg{Op: m.Op, Key: bytes.Clone(m.Key), Val: bytes.Clone(m.Val)})
			})
			checkMessageOrder(t, drained, model)
			if bufferCount(l, cfg, page) != 0 || sidecarCount(cfg, side) != 0 {
				t.Fatal("runs not empty after merged drain")
			}
			// Unlink, splice, relink — the drain-unlink-splice flow.
			if !l.ClearSidecar(cfg, page, side) {
				t.Fatal("ClearSidecar failed on drained runs")
			}
			extra := Sep{Key: append(bytes.Clone(seps[0].Key), 0x02), Ptr: 777}
			if !insertSep(l, cfg, page, extra, nil) {
				t.Fatal("splice failed after unlink")
			}
			if !setSidecar(l, cfg, page, side, 0x51de) {
				t.Fatal("relink failed after splice")
			}
			if !appendMessage(l, cfg, page, model[0]) {
				t.Fatal("append after relink failed")
			}
		})
	}
}

// TestSidecarLinkageGolden pins the linkage wire form: flag bit 1, the
// 8-byte id at the top of the buffer region below the fence block, and
// the window shrink.
func TestSidecarLinkageGolden(t *testing.T) {
	cfg := testConfig(0)
	cfg.BufferFence = true
	l := BranchBuffered{}
	seps := []Sep{{Key: []byte("k-aaa"), Ptr: 1}, {Key: []byte("k-zzz"), Ptr: 2}}
	page := make([]byte, cfg.PageSize)
	if n := l.Build(cfg, page, seps, 7); n != 2 {
		t.Fatal("build failed")
	}
	side := make([]byte, cfg.PageSize)
	InitSidecar(cfg, side)
	_, hiBefore, _, _ := windowOf(cfg, page)
	if !setSidecar(l, cfg, page, side, 0xdeadbeefcafe) {
		t.Fatal("SetSidecar failed")
	}
	if page[1]&flagBufferSidecar == 0 {
		t.Fatal("sidecar flag not set")
	}
	_, hiAfter, _, _ := windowOf(cfg, page)
	if hiAfter != hiBefore-8 {
		t.Fatalf("window top %d, want %d (8-byte shrink)", hiAfter, hiBefore-8)
	}
	n := pageCount(page)
	p := pagePrefix(page)
	ptrBase := cfg.contentEnd() - p - 8*n
	wantOff := ptrBase - fenceBlock - 8
	if got := sidOffOf(cfg, page); got != wantOff {
		t.Fatalf("sidOff %d, want %d (below the fence block)", got, wantOff)
	}
	if le.Uint64(page[wantOff:]) != 0xdeadbeefcafe {
		t.Fatalf("id bytes wrong: %#x", le.Uint64(page[wantOff:]))
	}
	// Fence block still directly below the pointer array.
	if got := fenceOffOf(cfg, page); got != ptrBase-fenceBlock {
		t.Fatalf("fenceOff %d, want %d", got, ptrBase-fenceBlock)
	}
	// Splice refuses while linked; descend still works.
	if insertSep(l, cfg, page, Sep{Key: []byte("k-mmm"), Ptr: 3}, nil) {
		t.Fatal("splice accepted with a linked sidecar")
	}
	if got := descend(l, cfg, page, []byte("k-bbb"), nil); got != 1 {
		t.Fatalf("descend routed to %#x", got)
	}
	// The fence arms on the first append even while linked: the armed
	// bit distinguishes the seeded band from an unset all-zero one, so
	// the min side works through the whole linkage epoch.
	if page[1]&flagFenceArmed != 0 {
		t.Fatal("fence armed before any append")
	}
	if !appendMessage(l, cfg, page, Msg{Op: 1, Key: []byte("k-ccc"), Val: []byte("v")}) {
		t.Fatal("append failed")
	}
	if page[1]&flagFenceArmed == 0 {
		t.Fatal("fence not armed by the first widen")
	}
	fb := fenceOffOf(cfg, page)
	if int(page[fb]) == 0 {
		t.Fatal("fence min never seeded while a sidecar is linked")
	}
	if _, ok := bufferRead(l, cfg, page, []byte("k-ccc")); !ok {
		t.Fatal("read through the armed fence missed a buffered key")
	}
}

// TestSidecarNewestWithin: two copies of one key spilled in separate
// batches both land in the sidecar; SidecarRead returns the newer copy.
func TestSidecarNewestWithin(t *testing.T) {
	cfg := testConfig(0)
	l := BranchBuffered{}
	var sc Scratch
	// Many separators shrink the in-page window so tiny batches spill.
	msgs := msgStream(600)
	seps := fixtureSeps(msgs, 100)
	page := make([]byte, cfg.PageSize)
	if l.Build(cfg, page, seps, 7) != len(seps) {
		t.Fatal("build failed")
	}
	side := make([]byte, cfg.PageSize)
	InitSidecar(cfg, side)
	if !setSidecar(l, cfg, page, side, 5) {
		t.Fatal("SetSidecar failed")
	}
	dup := []byte("dup-key")
	fill := func(tag byte) {
		if !appendMessage(l, cfg, page, Msg{Op: tag, Key: dup, Val: []byte{tag}}) {
			t.Fatalf("dup append %d failed", tag)
		}
		for i := 0; ; i++ {
			m := Msg{Op: 1, Key: []byte{byte(i), byte(i >> 8), tag}, Val: bytes.Repeat([]byte{9}, 30)}
			if !appendMessage(l, cfg, page, m) {
				if !spillMessage(l, cfg, page, side, &sc, m) {
					t.Fatal("spill refused too early")
				}
				return
			}
		}
	}
	fill(1) // dup copy 1 spills with batch 1
	fill(2) // dup copy 2 spills with batch 2
	got, ok := sidecarRead(cfg, side, dup)
	if !ok {
		t.Fatal("dup key missing from sidecar")
	}
	if got.Op != 2 {
		t.Fatalf("SidecarRead returned copy %d, want the newer copy 2", got.Op)
	}
}

// TestSidecarRefusals: type guards and precondition refusals leave
// everything unchanged.
func TestSidecarRefusals(t *testing.T) {
	cfg := testConfig(0)
	l := BranchBuffered{}
	seps := []Sep{{Key: []byte("k-aaa"), Ptr: 1}, {Key: []byte("k-zzz"), Ptr: 2}}
	page := make([]byte, cfg.PageSize)
	l.Build(cfg, page, seps, 7)
	side := make([]byte, cfg.PageSize)
	InitSidecar(cfg, side)
	var sc Scratch
	// Spill without a link refuses.
	if spillMessage(l, cfg, page, side, &sc, Msg{Key: []byte("x")}) {
		t.Fatal("spill without a linked sidecar accepted")
	}
	// SetSidecar with buffered messages refuses.
	if !appendMessage(l, cfg, page, Msg{Op: 1, Key: []byte("k-b"), Val: []byte("v")}) {
		t.Fatal("append failed")
	}
	if setSidecar(l, cfg, page, side, 5) {
		t.Fatal("SetSidecar accepted with buffered messages")
	}
	l.DrainBuffer(cfg, page, func(Msg) {})
	if setSidecar(l, cfg, page, zeroPage(cfg), 5) {
		t.Fatal("SetSidecar accepted an untyped sidecar page")
	}
	if !setSidecar(l, cfg, page, side, 5) {
		t.Fatal("SetSidecar failed on empty buffer")
	}
	// ClearSidecar with sidecar messages refuses.
	if !appendMessage(l, cfg, page, Msg{Op: 1, Key: []byte("k-c"), Val: []byte("v")}) {
		t.Fatal("append failed")
	}
	for i := 0; ; i++ {
		m := Msg{Op: 1, Key: []byte{byte('k'), byte(i), byte(i >> 8)}, Val: bytes.Repeat([]byte{9}, 40)}
		if !appendMessage(l, cfg, page, m) {
			if !spillMessage(l, cfg, page, side, &sc, m) {
				t.Fatal("spill failed before sidecar held anything")
			}
			break
		}
	}
	if sidecarCount(cfg, side) == 0 {
		t.Fatal("no sidecar messages after spill")
	}
	if l.ClearSidecar(cfg, page, side) {
		t.Fatal("ClearSidecar accepted with sidecar messages")
	}
	// Foreign-page guards.
	zero := make([]byte, cfg.PageSize)
	if spillMessage(l, cfg, page, zero, &sc, Msg{Key: []byte("x")}) {
		t.Fatal("spill into a zeroed sidecar accepted")
	}
	if _, ok := sidecarRead(cfg, zero, []byte("x")); ok {
		t.Fatal("read from a zeroed sidecar page hit")
	}
	if sidecarCount(cfg, zero) != 0 {
		t.Fatal("zeroed sidecar page reported messages")
	}
}

// TestBufferedBoundsWiden: on suffix-declared trees, appended message
// keys widen the branch page's suffix bounds — buffered writes are
// reachable state a changed-since-T scan must not skip.
func TestBufferedBoundsWiden(t *testing.T) {
	c := hlcCorpus(400)
	cfg := testConfig(c.SuffixWidth)
	l := BranchBuffered{}
	var seps []Sep
	for i := 40; i < len(c.Entries); i += 40 {
		seps = append(seps, Sep{Key: minSeparator(c.Entries[i-1].Key, c.Entries[i].Key), Ptr: UnitID(i)})
	}
	page := make([]byte, cfg.PageSize)
	if l.Build(cfg, page, seps, 1) < 4 {
		t.Fatal("too few separators fit")
	}
	mn0, mx0 := SuffixBounds(cfg, page)
	var reg [boundLen]byte
	widened := 0
	for _, e := range c.Entries[:60] {
		if !appendMessage(l, cfg, page, Msg{Op: 1, Key: e.Key, Val: nil}) {
			break
		}
		if boundRegion(cfg, e.Key, &reg) {
			widened++
			mn, mx := SuffixBounds(cfg, page)
			if lessBytes(reg[:], mn[:]) || lessBytes(mx[:], reg[:]) {
				t.Fatalf("appended key's region %x outside stored bounds [%x,%x]", reg, mn, mx)
			}
		}
	}
	if widened < 10 {
		t.Fatalf("only %d suffixed appends; under-exercised", widened)
	}
	mn1, mx1 := SuffixBounds(cfg, page)
	if mn0 == mn1 && mx0 == mx1 {
		t.Fatal("bounds never moved from the empty sentinel")
	}
}

// TestSidecarLinkGuardsRefuseForeign: the chain-link accessors on a
// page that is not a typed sidecar — zeroed, or a buffered branch page
// — answer the chain end and refuse the write byte-untouched; the
// control links a real sidecar.
func TestSidecarLinkGuardsRefuseForeign(t *testing.T) {
	cfg := sidecarConfig(false)
	for _, f := range []struct {
		name string
		page []byte
	}{
		{"zeroed", make([]byte, cfg.PageSize)},
		{"buffered branch", newBufferedPage(t, cfg)},
	} {
		snap := bytes.Clone(f.page)
		if got := SidecarNext(f.page); got != 0 {
			t.Fatalf("%s: SidecarNext = %#x, want 0", f.name, got)
		}
		if SetSidecarNext(f.page, 0x7172737475767778) {
			t.Fatalf("%s: SetSidecarNext accepted a foreign page", f.name)
		}
		if !bytes.Equal(f.page, snap) {
			t.Fatalf("%s: a refused link accessor mutated the page", f.name)
		}
	}
	side := newEmptySidecar(cfg)
	if !SetSidecarNext(side, 0x7172737475767778) || SidecarNext(side) != 0x7172737475767778 {
		t.Fatal("control: the link on a typed sidecar did not round-trip")
	}
}

// TestRunAppendTailKeepsRunOrder: the tail append writes a stream in
// run order without a rank search — and still enforces the order at
// the write: a key below the run's last panics as a caller fault, an
// equal key lands after its equals (arrival order), the run's bytes
// equal the searched append's for the anchor stream and for seeded
// random sorted streams with duplicates, and both appends refuse at
// the same capacity edge — a message sized to the last free byte
// lands, one byte more is refused with the run untouched.
func TestRunAppendTailKeepsRunOrder(t *testing.T) {
	cfg := sidecarConfig(false)
	lo, hi := sidecarRunLo, cfg.contentEnd()
	tail, searched := newEmptySidecar(cfg), newEmptySidecar(cfg)
	stream := []Msg{
		{Op: 1, Key: []byte("a"), Val: []byte("1")},
		{Op: 1, Key: []byte("b"), Val: []byte("2")},
		{Op: 2, Key: []byte("b"), Val: []byte("3")}, // equal key: after its equal
		{Op: 1, Key: []byte("c"), Val: []byte("4")},
	}
	for _, m := range stream {
		if !runAppendTail(tail, lo, hi, m) || !runAppend(searched, lo, hi, m) {
			t.Fatalf("append of %q refused", m.Key)
		}
	}
	if !bytes.Equal(tail, searched) {
		t.Fatal("the tail append built a different run than the searched append")
	}
	if m, ok, sound := runSearch(tail, lo, hi, []byte("b")); !sound || !ok || string(m.Val) != "3" {
		t.Fatalf("newest for b = (%q, %v), want (3, true)", m.Val, ok)
	}
	mustPanic(t, "tail append below the run's last key", func() {
		runAppendTail(tail, lo, hi, Msg{Op: 1, Key: []byte("bb"), Val: []byte("5")})
	})
	if runCount(tail, hi) != 4 {
		t.Fatalf("count %d after the refused append, want 4", runCount(tail, hi))
	}
	// Seeded random sorted streams with duplicates: byte-equal runs.
	for seed := uint64(1); seed <= 8; seed++ {
		r := rnd(seed)
		tail, searched := newEmptySidecar(cfg), newEmptySidecar(cfg)
		key := 0
		for i := 0; i < 200; i++ {
			if r.IntN(3) != 0 {
				key += 1 + r.IntN(3)
			}
			m := Msg{Op: byte(1 + r.IntN(2)), Key: []byte(fmt.Sprintf("k%05d", key)), Val: bytes.Repeat([]byte{byte(i)}, r.IntN(24))}
			ta, sa := runAppendTail(tail, lo, hi, m), runAppend(searched, lo, hi, m)
			if ta != sa {
				t.Fatalf("seed %d, message %d: tail append %v, searched append %v", seed, i, ta, sa)
			}
		}
		if !bytes.Equal(tail, searched) {
			t.Fatalf("seed %d: the runs differ", seed)
		}
	}
	// The capacity edge: fill with fixed messages until refusal, then
	// a message sized to the last free byte lands and one byte more
	// does not, on both appends alike, the run untouched by a refusal.
	tail, searched = newEmptySidecar(cfg), newEmptySidecar(cfg)
	fill := Msg{Op: 1, Key: []byte("k"), Val: bytes.Repeat([]byte{0x5a}, 40)}
	for runAppendTail(tail, lo, hi, fill) {
		if !runAppend(searched, lo, hi, fill) {
			t.Fatal("the searched append refused where the tail append landed")
		}
	}
	if runAppend(searched, lo, hi, fill) {
		t.Fatal("the searched append landed where the tail append refused")
	}
	cnt, used := runMeta(tail, hi)
	room := (hi - 4 - 2*(cnt+1)) - (lo + used)
	if room < msgSize(Msg{Key: []byte("k")}) {
		t.Fatalf("test premise broken: %d bytes of room cannot hold a message", room)
	}
	exact := Msg{Op: 1, Key: []byte("k"), Val: make([]byte, room-msgSize(Msg{Key: []byte("k")}))}
	over := Msg{Op: 1, Key: []byte("k"), Val: append(bytes.Clone(exact.Val), 0)}
	snap := bytes.Clone(tail)
	if runAppendTail(tail, lo, hi, over) || runAppend(searched, lo, hi, over) {
		t.Fatal("a message one byte past the room landed")
	}
	if !bytes.Equal(tail, snap) {
		t.Fatal("the refused append touched the run")
	}
	if !runAppendTail(tail, lo, hi, exact) || !runAppend(searched, lo, hi, exact) {
		t.Fatal("the message sized to the last free byte was refused")
	}
	if !bytes.Equal(tail, searched) {
		t.Fatal("the runs differ at the capacity edge")
	}
}

// TestAppendRunsMatchTheirWalks pins the exported run collections
// against the per-message accessors: on a buffered page and its linked
// sidecar each appends exactly the run its accessor walks, in order;
// on a page of another layout, and a page that is not a sidecar, each
// appends nothing and returns dst unchanged.
func TestAppendRunsMatchTheirWalks(t *testing.T) {
	cfg := sidecarConfig(false)
	l := BranchBuffered{}
	page := newBufferedPage(t, cfg)
	side := newEmptySidecar(cfg)
	if !setSidecar(l, cfg, page, side, 3) {
		t.Fatal("link refused")
	}
	sc := &Scratch{}
	// Feed until the first spill has moved the in-page run into the
	// sidecar and the page holds the message that spilled it.
	for i, m := range msgStream(600) {
		if !appendMessage(l, cfg, page, m) && !spillMessage(l, cfg, page, side, sc, m) {
			t.Fatalf("message %d neither appended nor spilled", i)
		}
		if sidecarCount(cfg, side) > 0 && bufferCount(l, cfg, page) > 0 {
			break
		}
	}
	if sidecarCount(cfg, side) == 0 || bufferCount(l, cfg, page) == 0 {
		t.Fatal("test premise broken: both runs must hold messages")
	}
	prefix := []Msg{{Op: 9, Key: []byte("prefix")}}
	got, err := l.appendBufferRun(cfg, page, prefix)
	must(err)
	if len(got) != 1+bufferCount(l, cfg, page) || !sameMessage(got[0], prefix[0]) {
		t.Fatalf("buffer run: %d messages after the prefix, want %d", len(got)-1, bufferCount(l, cfg, page))
	}
	for i, m := range got[1:] {
		if !sameMessage(m, bufferAt(l, cfg, page, i)) {
			t.Fatalf("buffer run message %d differs from BufferAt", i)
		}
	}
	got, err = appendSidecarRun(prefix, cfg, side)
	must(err)
	if len(got) != 1+sidecarCount(cfg, side) {
		t.Fatalf("sidecar run: %d messages after the prefix, want %d", len(got)-1, sidecarCount(cfg, side))
	}
	lo, hi, _, _ := sidecarRun(cfg, side)
	for i, m := range got[1:] {
		if r, ok := runAt(side, lo, hi, i); !ok || !sameMessage(m, r) {
			t.Fatalf("sidecar run message %d differs from the run", i)
		}
	}
	// Guards: a segregated page through the buffered collection, and a
	// buffered branch page through the sidecar one, append nothing.
	seg := poisonedSegregated(t, cfg)
	if got, err := l.appendBufferRun(cfg, seg, prefix); err != nil || len(got) != 1 {
		t.Fatalf("a segregated page appended %d messages", len(got)-1)
	}
	if got, err := appendSidecarRun(prefix, cfg, page); err != nil || len(got) != 1 {
		t.Fatalf("a branch page appended %d sidecar messages", len(got)-1)
	}
}

// TestSpillDrainWarmScratchAllocatesNothing pins the spill and the
// spilled drain's steady state: with a scratch grown by two passes
// over the stream (the page's state at a pass's end differs from its
// start, so the second pass's spills size the arena the first did
// not), a further pass — spills and drains included, each counted so
// the pass provably held both — allocates no heap object at all. The
// raw malloc counter is read across the whole pass: a per-run
// average would round a once-per-spill allocation to zero.
func TestSpillDrainWarmScratchAllocatesNothing(t *testing.T) {
	cfg := sidecarConfig(false)
	l := BranchBuffered{}
	page := newBufferedPage(t, cfg)
	side := newEmptySidecar(cfg)
	if !setSidecar(l, cfg, page, side, 3) {
		t.Fatal("link refused")
	}
	sc := &Scratch{}
	msgs := msgStream(600)
	sink := func(Msg) {}
	var spills, drains int
	pass := func() {
		for _, m := range msgs {
			if appendMessage(l, cfg, page, m) {
				continue
			}
			if spillMessage(l, cfg, page, side, sc, m) {
				spills++
				continue
			}
			l.DrainSpilled(cfg, page, side, sc, sink)
			drains++
			if !appendMessage(l, cfg, page, m) {
				t.Fatal("append after drain refused")
			}
		}
	}
	pass() // warm: the scratch grows to the stream's needs …
	pass() // … and to the second pass's, whose spills differ
	spills, drains = 0, 0
	// One P while counting, as testing.AllocsPerRun does: the counter
	// is process-wide, and a background allocation would be a flake.
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	pass()
	runtime.ReadMemStats(&after)
	if spills == 0 || drains == 0 {
		t.Fatalf("test premise broken: the measured pass spilled %d and drained %d times", spills, drains)
	}
	if n := after.Mallocs - before.Mallocs; n != 0 {
		t.Fatalf("a warm pass with %d spills and %d drains allocated %d heap objects, want 0", spills, drains, n)
	}
}

// buildMergedRunFixture builds a buffered page with a sidecar chain of
// exactly depth pages, every run non-empty. At positive multiples of
// 13, substitute the key at half the index in the original stream.
// added reports each arrival; dup marks a candidate for a tie, not a
// guaranteed repeat. For example, index 26 uses key 13, but index 13
// used key 6. Check actual run membership before relying on a tie.
// The chain is extended as the tree extends it: a fresh
// head linked to the former one when the head cannot absorb a spill;
// the spills run on sc, the scratch the caller's merged runs then
// share with them, as the tree's one scratch does.
func buildMergedRunFixture(tb testing.TB, cfg *Config, sc *Scratch, depth, n int, added func(m Msg, dup bool)) ([]byte, []ChainPage) {
	tb.Helper()
	l := BranchBuffered{}
	page := newBufferedPage(tb, cfg)
	var chain []ChainPage // newest-first, as the tree resolves it
	extend := func() {
		side := newEmptySidecar(cfg)
		id := UnitID(100 + len(chain))
		if len(chain) == 0 {
			if !setSidecar(l, cfg, page, side, id) {
				tb.Fatal("link refused")
			}
		} else {
			if !SetSidecarNext(side, chain[0].ID) || !relinkSidecar(l, cfg, page, id) {
				tb.Fatal("chain extension refused")
			}
		}
		chain = append([]ChainPage{{ID: id, Buf: side}}, chain...)
	}
	if depth > 0 {
		extend() // the first sidecar links to an empty page
	}
	stream := msgStream(n)
	for i, m := range stream {
		dup := i > 0 && i%13 == 0
		if dup {
			m = Msg{Op: 7, Key: stream[i/2].Key, Val: []byte{byte(i)}}
		}
		if appendMessage(l, cfg, page, m) {
			added(m, dup)
			continue
		}
		if depth == 0 {
			break // the in-page run is full: the depth-0 fixture
		}
		if !spillMessage(l, cfg, page, chain[0].Buf, sc, m) {
			if len(chain) == depth {
				break // every run full at the target depth
			}
			extend()
			if !spillMessage(l, cfg, page, chain[0].Buf, sc, m) {
				tb.Fatal("spill into a fresh chain head refused")
			}
		}
		added(m, dup)
	}
	if len(chain) != depth || bufferCount(l, cfg, page) == 0 {
		tb.Fatalf("premise: chain depth %d, in-page count %d", len(chain), bufferCount(l, cfg, page))
	}
	for _, p := range chain {
		if sidecarCount(cfg, p.Buf) == 0 {
			tb.Fatal("premise: an empty chain run")
		}
	}
	return page, chain
}

// TestMergedRunOverChains pins the merged run at chain depths zero
// through three (the fold's parity is its only depth-sensitive
// branch): the exact multiset in key order with an older run's entry
// first on an equal key (arrival order survives the fold), the
// result landing in dst at an odd and an even merge count — a nil
// dst allocates exactly the run once, a warm dst nothing — and never
// aliasing the scratch, whose next use overwrites it.
func TestMergedRunOverChains(t *testing.T) {
	l := BranchBuffered{}
	for depth := 0; depth <= 3; depth++ {
		t.Run(fmt.Sprintf("depth%d", depth), func(t *testing.T) {
			cfg := sidecarConfig(false)
			cfg.SpillDepth = depth
			sc := &Scratch{}
			var model []Msg // arrival order
			var dups [][]byte
			page, chain := buildMergedRunFixture(t, cfg, sc, depth, 3000, func(m Msg, dup bool) {
				model = append(model, m)
				if dup {
					dups = append(dups, m.Key)
				}
			})
			if depth > 0 {
				// Premise: the tie order is decided across runs only
				// when an equal key sits in two of them.
				spanning := 0
				for _, k := range dups {
					runs := 0
					if _, ok := bufferRead(l, cfg, page, k); ok {
						runs++
					}
					for _, p := range chain {
						if _, ok := sidecarRead(cfg, p.Buf, k); ok {
							runs++
						}
					}
					if runs >= 2 {
						spanning++
					}
				}
				if spanning == 0 {
					t.Fatal("premise: no equal key spans two runs")
				}
			}
			got := mergedRun(l, cfg, page, chain, sc, nil)
			checkMessageOrder(t, got, model)
			if cap(got) != len(model) {
				t.Fatalf("merged %d messages in a buffer of %d", len(got), cap(got))
			}
			if n := testing.AllocsPerRun(5, func() { mergedRun(l, cfg, page, chain, sc, nil) }); n != 1 {
				t.Fatalf("a cold merged run allocated %v times, want the one buffer", n)
			}
			if cap(sc.msgs) > 0 && &got[0] == &sc.msgs[:1][0] || cap(sc.merged) > 0 && &got[0] == &sc.merged[:1][0] {
				t.Fatal("the merged run aliases the scratch")
			}
			warm := mergedRun(l, cfg, page, chain, sc, got[:0])
			if &warm[0] != &got[0] {
				t.Fatalf("depth %d: the merged run did not land in dst", depth)
			}
			if n := testing.AllocsPerRun(5, func() { mergedRun(l, cfg, page, chain, sc, got[:0]) }); n != 0 {
				t.Fatalf("a warm merged run allocated %v times", n)
			}
		})
	}
}

func TestSidecarAt(t *testing.T) {
	cfg := sidecarConfig(false)
	side := zeroPage(cfg)
	InitSidecar(cfg, side)
	msgs := []Msg{
		{Op: 1, Key: []byte("k-bbb"), Val: []byte("v1")},
		{Op: 2, Key: []byte("k-aaa"), Val: nil},
		{Op: 1, Key: []byte("k-bbb"), Val: []byte("v2")},
	}
	for _, m := range msgs {
		if !runAppend(side, sidecarRunLo, cfg.contentEnd(), m) {
			t.Fatalf("runAppend(%q) failed", m.Key)
		}
	}
	want := []Msg{msgs[1], msgs[0], msgs[2]}
	n, err := SidecarCount(cfg, side)
	if err != nil || n != len(want) {
		t.Fatalf("SidecarCount = (%d, %v), want (%d, nil)", n, err, len(want))
	}
	for i, w := range want {
		got, err := SidecarAt(cfg, side, i)
		if err != nil || !sameMessage(got, w) {
			t.Fatalf("SidecarAt(%d) = (%+v, %v), want (%+v, nil)", i, got, err, w)
		}
	}
	for _, tc := range []struct {
		key string
		pos int
	}{{"", 0}, {"k-aaa", 0}, {"k-aaz", 1}, {"k-bbb", 1}, {"k-bbb\x00", 3}} {
		if got, err := SidecarLowerBound(cfg, side, n, []byte(tc.key), nil); err != nil || got != tc.pos {
			t.Fatalf("lower bound %q = %d, %v; want %d", tc.key, got, err, tc.pos)
		}
	}
	if _, err := SidecarLowerBound(cfg, side, n+1, nil, nil); !errors.Is(err, ErrStructure) {
		t.Fatalf("changed count: %v", err)
	}
	const rejected StructError = "rejected middle slot"
	check := func(m Msg) error {
		if string(m.Val) == "v1" {
			return rejected
		}
		return nil
	}
	if _, err := SidecarLowerBound(cfg, side, n, []byte("k-aaa"), check); err != rejected {
		t.Fatalf("skipped validation on a non-result probe: %v", err)
	}
	for _, badIdx := range []int{-1, len(want)} {
		if _, err := SidecarAt(cfg, side, badIdx); !errors.Is(err, ErrStructure) {
			t.Fatalf("SidecarAt(%d) = %v, want ErrStructure", badIdx, err)
		}
	}
	foreign := zeroPage(cfg)
	(BranchBuffered{}).Build(cfg, foreign, nil, 2)
	if _, err := SidecarAt(cfg, foreign, 0); !errors.Is(err, ErrStructure) {
		t.Fatalf("SidecarAt(foreign) = %v, want ErrStructure", err)
	}
	if _, err := SidecarAt(cfg, side[:cfg.PageSize-1], 0); !errors.Is(err, ErrStructure) {
		t.Fatalf("SidecarAt(short) = %v, want ErrStructure", err)
	}
	corruptOff := bytes.Clone(side)
	hi := cfg.contentEnd()
	le.PutUint16(corruptOff[hi-6:], 0xFFFF)
	if _, err := SidecarAt(cfg, corruptOff, 0); !errors.Is(err, ErrStructure) {
		t.Fatalf("SidecarAt(corrupt offset) = %v, want ErrStructure", err)
	}
	var detail StructError
	if _, err := SidecarLowerBound(cfg, corruptOff, n, nil, nil); !errors.Is(err, ErrStructure) ||
		!errors.As(err, &detail) || detail == "" {
		t.Fatalf("SidecarLowerBound(corrupt offset) = %v, want a structural diagnosis", err)
	}
}
