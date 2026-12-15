package node

import (
	"bytes"
	"slices"
	"sort"
	"testing"

	"pgregory.net/rapid"
)

// msgStream exercises the node codec with opaque operation bytes. Both
// tags carry short values, so tag 2 is not a legal tree delete. The
// merged-run fixture uses tag 7 for key substitutions, including repeats.
// For tree writes and live deletes, use BenchmarkWriteScattered and
// BenchmarkBufferedFlushAndDelete in internal/tree.
func msgStream(n int) []Msg {
	c := dnsCorpus(n)
	msgs := make([]Msg, 0, len(c.Entries))
	for i, e := range c.Entries {
		msgs = append(msgs, Msg{Op: byte(1 + i%2), Key: e.Key, Val: e.Val[:min(12, len(e.Val))]})
	}
	return msgs
}

func sameMessage(a, b Msg) bool {
	return a.Op == b.Op && bytes.Equal(a.Key, b.Key) && bytes.Equal(a.Val, b.Val)
}

// A stable key sort preserves all equal-key arrivals, oldest first.
func checkMessageOrder(t rapid.TB, got, arrivals []Msg) {
	t.Helper()
	if len(got) != len(arrivals) {
		t.Fatalf("got %d messages, want %d", len(got), len(arrivals))
	}
	want := slices.Clone(arrivals)
	slices.SortStableFunc(want, func(a, b Msg) int { return bytes.Compare(a.Key, b.Key) })
	for i, m := range want {
		if !sameMessage(got[i], m) {
			t.Fatalf("message %d: got op %d key %x, want op %d key %x (values equal: %t)",
				i, got[i].Op, got[i].Key, m.Op, m.Key, bytes.Equal(got[i].Val, m.Val))
		}
	}
}

// fixtureSeps builds branch separators from the stream's sorted keys,
// stride-sampled.
func fixtureSeps(msgs []Msg, count int) []Sep {
	keys := make([][]byte, len(msgs))
	for i, m := range msgs {
		keys[i] = m.Key
	}
	sort.Slice(keys, func(i, j int) bool { return bytes.Compare(keys[i], keys[j]) < 0 })
	stride := len(keys) / (count + 1)
	var seps []Sep
	for i := stride; i < len(keys) && len(seps) < count; i += stride {
		seps = append(seps, Sep{Key: bytes.Clone(keys[i]), Ptr: UnitID(len(seps) + 1)})
	}
	return seps
}

func bufferedConfigs() []*Config {
	fenced := testConfig(0)
	fenced.BufferFence = true
	return []*Config{testConfig(0), fenced}
}

func cfgName(c *Config) string {
	if c.BufferFence {
		return "fenced"
	}
	return "plain"
}

// The third separator exactly meets the target. An extra byte (or a
// fourth separator) crosses it. Both build and splice charge the gap
// before the fence, not the space remaining after metadata.
func TestBufferedPackingBoundary(t *testing.T) {
	l := BranchBuffered{}
	cfg := &Config{PageSize: 4096, GroupTarget: 16, BufferFence: true, BufferReserve: 3072}
	page := make([]byte, cfg.PageSize)
	// 12 header + 8 ptr0 + 8 offsets + 24 pointers + 972 key bytes.
	seps := []Sep{
		{Key: bytes.Repeat([]byte{'a'}, 324), Ptr: 2},
		{Key: bytes.Repeat([]byte{'b'}, 324), Ptr: 3},
		{Key: bytes.Repeat([]byte{'c'}, 324), Ptr: 4},
		{Key: []byte("d"), Ptr: 5},
	}
	if n := l.BuildPacked(cfg, page, seps, 1); n != 3 {
		t.Fatalf("packed %d, want 3", n)
	}
	l.Build(cfg, page, seps[:2], 1)
	before := bytes.Clone(page)
	long := seps[2]
	long.Key = append(bytes.Clone(long.Key), 'x')
	if ok, err := l.InsertSep(cfg, page, long, nil); ok || err != nil || !bytes.Equal(page, before) {
		t.Fatalf("oversized splice changed the page: %v, %v", ok, err)
	}
	if ok, err := l.InsertSep(cfg, page, seps[2], nil); !ok || err != nil {
		t.Fatalf("exact splice: %v, %v", ok, err)
	}
	if n := l.Build(cfg, page, seps, 1); n != 4 {
		t.Fatalf("physical capacity reduced to %d", n)
	}
	if err := l.Validate(cfg, page); err != nil {
		t.Fatal(err)
	}
}

// TestBufferOracle: append until full, every buffered key reads back its
// newest message, absent keys miss (fences must never false-negative),
// drain yields the exact multiset in key order (arrival-stable within a
// key), the buffer is empty after, and refill works.
func TestBufferOracle(t *testing.T) {
	msgs := msgStream(600)
	seps := fixtureSeps(msgs, 60)
	l := BranchBuffered{}
	for _, cfg := range bufferedConfigs() {
		t.Run(cfgName(cfg), func(t *testing.T) {
			page := make([]byte, cfg.PageSize)
			if n := l.Build(cfg, page, seps, 0x0fff); n != len(seps) {
				t.Fatalf("only %d/%d separators fit", n, len(seps))
			}
			if _, ok := bufferRead(l, cfg, page, msgs[0].Key); ok {
				t.Fatal("hit on empty buffer")
			}
			var model []Msg
			newest := map[string]Msg{}
			add := func(m Msg) bool {
				if !appendMessage(l, cfg, page, m) {
					return false
				}
				model = append(model, m)
				newest[string(m.Key)] = m
				return true
			}
			// Duplicate keys early: newest-wins and per-key drain stability
			// must be pinned non-vacuously (stream keys are unique).
			add(msgs[0])
			add(Msg{Op: 9, Key: msgs[0].Key, Val: []byte("dup-v2")})
			add(Msg{Op: 9, Key: msgs[0].Key, Val: []byte("dup-v3")})
			for _, m := range msgs[1:] {
				if !add(m) {
					break
				}
			}
			if len(model) < 20 {
				t.Fatalf("only %d messages fit", len(model))
			}
			if got := bufferCount(l, cfg, page); got != len(model) {
				t.Fatalf("count %d, appended %d", got, len(model))
			}
			for k, want := range newest {
				got, ok := bufferRead(l, cfg, page, []byte(k))
				if !ok {
					t.Fatalf("miss on buffered key %x", k)
				}
				if !sameMessage(got, want) {
					t.Fatalf("key %x: stale message", k)
				}
			}
			for i := 0; i < len(model); i += 7 {
				probe := append(bytes.Clone(model[i].Key), 0x01)
				if _, dup := newest[string(probe)]; dup {
					continue
				}
				if _, ok := bufferRead(l, cfg, page, probe); ok {
					t.Fatalf("hit on absent key %x", probe)
				}
			}
			if _, ok := bufferRead(l, cfg, page, []byte{0x00}); ok {
				t.Fatal("hit below every key")
			}
			if _, ok := bufferRead(l, cfg, page, bytes.Repeat([]byte{0xff}, 30)); ok {
				t.Fatal("hit above every key")
			}
			var drained []Msg
			l.DrainBuffer(cfg, page, func(m Msg) {
				drained = append(drained, Msg{Op: m.Op, Key: bytes.Clone(m.Key), Val: bytes.Clone(m.Val)})
			})
			checkMessageOrder(t, drained, model)
			if bufferCount(l, cfg, page) != 0 {
				t.Fatal("buffer not empty after drain")
			}
			if _, ok := bufferRead(l, cfg, page, model[0].Key); ok {
				t.Fatal("hit after drain")
			}
			if !appendMessage(l, cfg, page, model[0]) {
				t.Fatal("append after drain failed")
			}
		})
	}
}

// TestBufferedDescendUntouched: the epsilon=1 identity — a buffered page
// (empty or loaded) descends identically to the plain segregated page,
// and every byte outside the buffer's legal window is byte-identical.
func TestBufferedDescendUntouched(t *testing.T) {
	msgs := msgStream(600)
	seg := BranchSegregated{}
	buf := BranchBuffered{}
	for _, load := range []int{50, 100, 150} {
		seps := fixtureSeps(msgs, load)
		for _, cfg := range bufferedConfigs() {
			plain := make([]byte, cfg.PageSize)
			nFit := seg.Build(cfg, plain, seps, 0x0fff)
			fitted := seps[:nFit]
			page := make([]byte, cfg.PageSize)
			if got := buf.Build(cfg, page, fitted, 0x0fff); got != nFit {
				t.Fatalf("%s/s%d: buffered build consumed %d, want %d", cfgName(cfg), load, got, nFit)
			}
			for _, m := range msgs[:200] {
				if !appendMessage(buf, cfg, page, m) {
					break
				}
			}
			for i := 0; i < len(msgs); i += 13 {
				k := msgs[i].Key
				if descend(buf, cfg, page, k, nil) != descend(seg, cfg, plain, k, nil) {
					t.Fatalf("%s/s%d: descend diverges from plain page for %x", cfgName(cfg), load, k)
				}
			}
			// Byte-identity outside the buffer's maximal legal region
			// [DataEnd, ptrBase): 0x05 omits 0x04's 4*n-byte SepHeads array,
			// so header [2:6], [8:branchStart], directory+heap (shifted by
			// head4Size*n), and [ptrBase:] must all match the plain 0x04 page
			// as well as a raw buffer-free 0x05 build.
			fresh := make([]byte, cfg.PageSize)
			segbBuildInto(cfg, fresh, fitted, 0x0fff, PageBranchSegBuffer, 0, 0)
			n := pageCount(page)
			p := pagePrefix(page)
			lo := pageDataEnd(page)
			hi := cfg.contentEnd() - p - 8*n
			bs := branchStart(cfg)
			if !bytes.Equal(page[2:lo], fresh[2:lo]) {
				t.Fatalf("%s/s%d: bytes below the buffer region differ from raw 0x05 build", cfgName(cfg), load)
			}
			if !bytes.Equal(page[bs:lo], plain[bs+head4Size*n:pageDataEnd(plain)]) {
				t.Fatalf("%s/s%d: directory+heap bytes differ from shifted plain 0x04 build", cfgName(cfg), load)
			}
			if !bytes.Equal(page[hi:], plain[hi:]) {
				t.Fatalf("%s/s%d: bytes above the buffer region differ from plain", cfgName(cfg), load)
			}
		}
	}
}

// TestBufferTightGapNoStomp pins the window guard deterministically: a
// synthetic separator set tuned so the gap cannot hold fenced
// bookkeeping, with 0xAA heap bytes so any stray write is visible —
// corpus-derived pages can have coincidental zeros at the stomp
// positions and hide the fault by luck.
func TestBufferTightGapNoStomp(t *testing.T) {
	buf := BranchBuffered{}
	// Largest fitting count of 24-byte 0xAA separators in 0x05's layout — the
	// brim-full page with the tightest gap this geometry produces, built into
	// ref via segbBuildInto (zero buffer bookkeeping) as the byte oracle.
	var seps []Sep
	var ref []byte
	baseCfg := testConfig(0)
	count := 160
	for ; count > 0; count-- {
		seps = seps[:0]
		for i := 0; i < count; i++ {
			k := bytes.Repeat([]byte{0xAA}, 24)
			k[0], k[1] = byte(i/10), byte('0'+i%10)
			seps = append(seps, Sep{Key: k, Ptr: UnitID(i + 1)})
		}
		ref = make([]byte, baseCfg.PageSize)
		if segbBuildInto(baseCfg, ref, seps, 1, PageBranchSegBuffer, 0, 0) == count {
			break
		}
	}
	n := pageCount(ref)
	p := pagePrefix(ref)
	gap := (baseCfg.contentEnd() - p - 8*n) - pageDataEnd(ref)
	// Premise: the gap cannot hold the FENCED bookkeeping; the fenced
	// config must therefore carry no buffer state at all.
	if gap >= fenceBlock+4 {
		t.Fatalf("fixture drift: gap %d holds fenced bookkeeping (%d)", gap, fenceBlock+4)
	}
	m := Msg{Op: 1, Key: []byte{0x30, 0x30, 0x01}, Val: []byte{0x7}}
	for _, cfg := range bufferedConfigs() {
		t.Run(cfgName(cfg), func(t *testing.T) {
			page := make([]byte, cfg.PageSize)
			buf.Build(cfg, page, seps, 1)
			_, _, ok, _ := windowOf(cfg, page)
			if appended := appendMessage(buf, cfg, page, m); !ok && appended {
				t.Fatal("append succeeded into a window that cannot exist")
			}
			if _, found := bufferRead(buf, cfg, page, m.Key); !ok && found {
				t.Fatal("BufferRead found a message in a window that cannot exist")
			}
			if cfg.BufferFence {
				if ok {
					t.Fatalf("fenced window reported ok with gap %d", gap)
				}
				buf.DrainBuffer(cfg, page, func(Msg) {})
				if bufferCount(buf, cfg, page) != 0 {
					t.Fatal("phantom buffered messages")
				}
				// No buffer state at all: everything but type and flags
				// matches the unbuffered 0x05 reference build byte for byte.
				if !bytes.Equal(page[2:], ref[2:]) {
					t.Fatal("fenced bookkeeping stomped page bytes")
				}
				return
			}
			// Unfenced: the tiny window is legal; whatever happened, the
			// 0xAA bytes outside [DataEnd, ptrBase) must be untouched and
			// descend must match the separator oracle. Drain and reset run
			// first: their bookkeeping is bounded by the window, and on
			// a gap too narrow for a fence block a misfired fence reset
			// would land below lo — inside the suffix heap.
			buf.DrainBuffer(cfg, page, func(Msg) {})
			resetBuffer(buf, cfg, page)
			lo := pageDataEnd(page)
			if !bytes.Equal(page[2:lo], ref[2:lo]) {
				t.Fatal("bytes below the buffer window differ from raw 0x05 build")
			}
			ptrBase := cfg.contentEnd() - p - 8*n
			if !bytes.Equal(page[ptrBase:], ref[ptrBase:]) {
				t.Fatal("bytes above the buffer window differ from raw 0x05 build")
			}
			for i := 0; i < len(seps); i += 7 {
				if descend(buf, cfg, page, seps[i].Key, nil) != sepOracle(seps, 1, seps[i].Key) {
					t.Fatal("descend diverges on the tight-gap page")
				}
			}
		})
	}
}

// TestBufferedSpliceDrainFirst: separator splice refuses while messages
// are buffered, works after a drain, and the buffer window re-initializes
// at the post-splice geometry.
func TestBufferedSpliceDrainFirst(t *testing.T) {
	msgs := msgStream(600)
	seps := fixtureSeps(msgs, 60)
	l := BranchBuffered{}
	for _, cfg := range bufferedConfigs() {
		t.Run(cfgName(cfg), func(t *testing.T) {
			page := make([]byte, cfg.PageSize)
			if n := l.Build(cfg, page, seps, 0x0fff); n != len(seps) {
				t.Fatalf("only %d separators fit", n)
			}
			for _, m := range msgs[:10] {
				if !appendMessage(l, cfg, page, m) {
					t.Fatal("seed append failed")
				}
			}
			extra := Sep{Key: append(bytes.Clone(seps[0].Key), 0x01), Ptr: 999}
			if insertSep(l, cfg, page, extra, nil) {
				t.Fatal("separator insert accepted with a non-empty buffer")
			}
			l.DrainBuffer(cfg, page, func(Msg) {})
			if !insertSep(l, cfg, page, extra, nil) {
				t.Fatal("separator insert failed after drain")
			}
			// The re-initialized buffer at the new geometry works.
			if !appendMessage(l, cfg, page, msgs[0]) {
				t.Fatal("append after splice failed")
			}
			got, ok := bufferRead(l, cfg, page, msgs[0].Key)
			if !ok || !bytes.Equal(got.Val, msgs[0].Val) {
				t.Fatal("buffered read after splice wrong")
			}
			if got := descend(l, cfg, page, extra.Key, nil); got != 999 {
				t.Fatalf("post-splice descend routed to %#x", got)
			}
		})
	}
}

// TestBufferGoldenEncoding pins the message wire form and the fence block
// field by field.
func TestBufferGoldenEncoding(t *testing.T) {
	cfg := testConfig(0)
	cfg.BufferFence = true
	l := BranchBuffered{}
	seps := []Sep{
		{Key: []byte("k-aaa"), Ptr: 1},
		{Key: []byte("k-zzz"), Ptr: 2},
	}
	page := make([]byte, cfg.PageSize)
	if n := l.Build(cfg, page, seps, 7); n != 2 {
		t.Fatal("build failed")
	}
	if page[0] != PageBranchSegBuffer {
		t.Fatalf("type byte %#x", page[0])
	}
	if page[1]&flagBufferFence == 0 {
		t.Fatal("fence flag not recorded")
	}
	m := Msg{Op: 0x42, Key: []byte("k-mmm"), Val: []byte("VV")}
	if !appendMessage(l, cfg, page, m) {
		t.Fatal("append failed")
	}
	lo, hi, ok, _ := windowOf(cfg, page)
	if !ok {
		t.Fatal("window vanished")
	}
	// Message at the window base: [Op][KLen u16][VLen u16][key][val].
	if page[lo] != 0x42 || le.Uint16(page[lo+1:]) != 5 || le.Uint16(page[lo+3:]) != 2 {
		t.Fatalf("message header wrong: % x", page[lo:lo+5])
	}
	if string(page[lo+5:lo+10]) != "k-mmm" || string(page[lo+10:lo+12]) != "VV" {
		t.Fatalf("message bytes wrong")
	}
	// Run meta at the window top: [Count u16][Bytes u16].
	if le.Uint16(page[hi-4:]) != 1 || le.Uint16(page[hi-2:]) != 12 {
		t.Fatalf("run meta wrong: count %d bytes %d", le.Uint16(page[hi-4:]), le.Uint16(page[hi-2:]))
	}
	// Offset table below the meta: one u16 entry, offset 0.
	if le.Uint16(page[hi-6:]) != 0 {
		t.Fatalf("offset table entry = %d", le.Uint16(page[hi-6:]))
	}
	// Fence block at hi: [MinLen][MaxLen][min 24B][max 24B], both "k-mmm".
	if int(page[hi]) != 5 || int(page[hi+1]) != 5 {
		t.Fatalf("fence lengths %d/%d", page[hi], page[hi+1])
	}
	if string(page[hi+2:hi+7]) != "k-mmm" || string(page[hi+2+fenceLen:hi+7+fenceLen]) != "k-mmm" {
		t.Fatal("fence prefixes wrong")
	}
	// The reset wire form: emptying the buffer zeroes the band lengths,
	// clears the armed bit, and zeroes the run meta — the appended-state
	// assertions above would all hold under a stale fence, so the reset
	// bytes need their own pin.
	resetBuffer(l, cfg, page)
	if page[1]&flagFenceArmed != 0 {
		t.Fatal("fence still armed after reset")
	}
	if page[hi] != 0 || page[hi+1] != 0 {
		t.Fatalf("fence lengths after reset: %d/%d", page[hi], page[hi+1])
	}
	if le.Uint16(page[hi-4:]) != 0 || le.Uint16(page[hi-2:]) != 0 {
		t.Fatal("run meta not reset")
	}
}

// FuzzBufferOps drives append/read/drain/link/spill cycles against a
// two-run model: inRun and sideRun hold the in-page and spilled
// arrivals respectively. A spill moves the whole in-page run.
func FuzzBufferOps(f *testing.F) {
	f.Add([]byte{0x01, 0x42, 0x03, 0x80, 0x11, 0x22, 0xf0})
	f.Add([]byte{0xff, 0x00, 0xaa, 0x55, 0x10, 0x20, 0x30})
	f.Add([]byte{0x04, 0x01, 0x01, 0x05, 0x40, 0x09, 0x05, 0x41, 0x09, 0x03, 0x00, 0x00})
	// Link, fill a 4 KiB page with 25-byte messages including offsets, spill.
	f.Add(append([]byte{4, 0, 0}, bytes.Repeat([]byte{5, 16, 1}, 180)...))
	f.Fuzz(func(t *testing.T, data []byte) {
		l := BranchBuffered{}
		for _, cfg := range []*Config{sidecarConfig(false), sidecarConfig(true)} {
			page := make([]byte, cfg.PageSize)
			seps := []Sep{{Key: []byte{0x20}, Ptr: 1}, {Key: []byte{0x60}, Ptr: 2}}
			l.Build(cfg, page, seps, 9)
			var side []byte
			var sc Scratch
			linked := false
			var inRun, sideRun []Msg
			for i := 0; i+2 < len(data); i += 3 {
				op, a, v := data[i], data[i+1], data[i+2]
				switch op % 6 {
				case 0, 1:
					m := Msg{Op: op, Key: []byte{a & 0x7f, v}, Val: bytes.Repeat([]byte{v}, int(a%17))}
					if appendMessage(l, cfg, page, m) {
						inRun = append(inRun, m)
					}
				case 2:
					key := []byte{a & 0x7f, v}
					var want *Msg
					for i := range inRun {
						if bytes.Equal(inRun[i].Key, key) {
							want = &inRun[i]
						}
					}
					if want == nil && linked {
						for i := range sideRun {
							if bytes.Equal(sideRun[i].Key, key) {
								want = &sideRun[i]
							}
						}
					}
					got, ok := bufferRead(l, cfg, page, key)
					if !ok && linked {
						got, ok = sidecarRead(cfg, side, key)
					}
					if ok != (want != nil) {
						t.Fatalf("read(%x) presence %v, model %v", key, ok, want != nil)
					}
					if ok && !sameMessage(got, *want) {
						t.Fatalf("read(%x) wrong message", key)
					}
				case 3:
					var drained []Msg
					collect := func(m Msg) {
						drained = append(drained, Msg{Op: m.Op, Key: bytes.Clone(m.Key), Val: bytes.Clone(m.Val)})
					}
					if linked {
						l.DrainSpilled(cfg, page, side, &sc, collect)
					} else {
						l.DrainBuffer(cfg, page, collect)
					}
					checkMessageOrder(t, drained, append(sideRun, inRun...))
					sideRun = sideRun[:0]
					inRun = inRun[:0]
				case 4:
					if linked {
						if l.ClearSidecar(cfg, page, side) {
							if len(inRun) != 0 || len(sideRun) != 0 {
								t.Fatal("ClearSidecar accepted with modeled messages")
							}
							linked = false
						}
					} else {
						if side == nil {
							side = make([]byte, cfg.PageSize)
						}
						InitSidecar(cfg, side)
						if setSidecar(l, cfg, page, side, 0x51de) {
							if len(inRun) != 0 {
								t.Fatal("SetSidecar accepted with modeled messages")
							}
							linked = true
							sideRun = sideRun[:0]
						}
					}
				case 5:
					m := Msg{Op: op, Key: []byte{a & 0x7f, v}, Val: bytes.Repeat([]byte{v}, int(a%17))}
					if appendMessage(l, cfg, page, m) {
						inRun = append(inRun, m)
					} else if linked && spillMessage(l, cfg, page, side, &sc, m) {
						sideRun = append(sideRun, inRun...)
						inRun = append(inRun[:0], m)
					}
				}
			}
			wantIn := len(inRun)
			if got := bufferCount(l, cfg, page); got != wantIn {
				t.Fatalf("in-page count %d, model %d", got, wantIn)
			}
			if err := l.Validate(cfg, page); err != nil {
				t.Fatalf("Validate buffered branch: %v", err)
			}
			if linked {
				checkSidecarCount(t, cfg, side, len(sideRun))
				if err := ValidateSidecarMessages(cfg, side, nil); err != nil {
					t.Fatalf("ValidateSidecarMessages: %v", err)
				}
			}
			// Tight-gap buffer-window check (REQ-format-buffer-window): pack
			// separators until the free gap cannot hold buffer metadata, then
			// verify appendMessage refuses cleanly without encroaching on the
			// suffix heap or invalidating the page.
			tightPage := make([]byte, cfg.PageSize)
			var dense []Sep
			for s := 0; s < 140; s++ {
				k := append([]byte{'s', byte(s >> 8), byte(s)}, bytes.Repeat([]byte{byte('a' + s%23)}, 20)...)
				dense = append(dense, Sep{Key: k, Ptr: UnitID(s + 10)})
				if l.Build(cfg, tightPage, dense, 1) < len(dense) {
					dense = dense[:len(dense)-1]
					l.Build(cfg, tightPage, dense, 1)
					break
				}
			}
			for j := 0; j+2 < len(data) && j < 12; j += 3 {
				m := Msg{Op: data[j] & 1, Key: []byte{data[j+1], data[j+2]}, Val: []byte{data[j]}}
				_ = appendMessage(l, cfg, tightPage, m)
				if err := l.Validate(cfg, tightPage); err != nil {
					t.Fatalf("tight-gap buffered branch Validate failed: %v", err)
				}
			}
		}
	})
}

// TestBufferedBranchContract pins the full Branch-contract surface on a
// page carrying live buffer state (messages, armed fence, sidecar):
// DescendIdx, Ptr0, SetChild, and DecodeAll agree exactly with the
// plain segregated page built from the same separators — the descend
// identity across the whole navigation surface, not just Descend.
func TestBufferedBranchContract(t *testing.T) {
	msgs := msgStream(600)
	seg := BranchSegregated{}
	buf := BranchBuffered{}
	for _, load := range []int{20, 60, 100} {
		seps := fixtureSeps(msgs, load)
		for _, cfg := range append(bufferedConfigs(), sidecarConfig(false), sidecarConfig(true)) {
			plain := make([]byte, cfg.PageSize)
			if seg.Build(cfg, plain, seps, 0x0fff) != len(seps) {
				t.Fatalf("s%d: plain build refused", load)
			}
			page := make([]byte, cfg.PageSize)
			if buf.Build(cfg, page, seps, 0x0fff) != len(seps) {
				t.Fatalf("s%d: buffered build refused", load)
			}
			// Linking moves the run trailer, so link before the first append.
			var chain []ChainPage
			if cfg.SpillDepth > 0 {
				chain = []ChainPage{{ID: 0x77, Buf: newEmptySidecar(cfg)}}
				if !setSidecar(buf, cfg, page, chain[0].Buf, chain[0].ID) {
					t.Fatal("link refused on empty branch")
				}
			}
			appended := 0
			for _, m := range msgs[:150] {
				if !appendMessage(buf, cfg, page, m) {
					break
				}
				appended++
			}
			if appended == 0 {
				t.Fatal("no messages fit")
			}
			var sc Scratch
			if len(chain) > 0 {
				if !spillMessage(buf, cfg, page, chain[0].Buf, &sc, msgs[appended]) {
					t.Fatal("spill refused")
				}
				checkSidecarCount(t, cfg, chain[0].Buf, appended)
				appended++
			}
			checkBufferedRuns(t, cfg, page, chain, &sc, msgs[:appended])
			// DescendIdx and Ptr0 agree for probes around every separator.
			if buf.Ptr0(cfg, page) != seg.Ptr0(cfg, plain) {
				t.Fatalf("%s/s%d: Ptr0 diverges", cfgName(cfg), load)
			}
			for i := 0; i < len(msgs); i += 7 {
				k := msgs[i].Key
				bi, bc := descendIdx(buf, cfg, page, k, nil)
				si, sc := descendIdx(seg, cfg, plain, k, nil)
				if bi != si || bc != sc {
					t.Fatalf("%s/s%d: DescendIdx diverges for %x: (%d,%d) vs (%d,%d)",
						cfgName(cfg), load, k, bi, bc, si, sc)
				}
			}
			// DecodeAll walks identical separator sequences.
			var got, want []Sep
			var kb1, kb2 []byte
			decodeSeps(buf, cfg, page, &kb1, func(s Sep) {
				got = append(got, Sep{Key: bytes.Clone(s.Key), Ptr: s.Ptr})
			})
			decodeSeps(seg, cfg, plain, &kb2, func(s Sep) {
				want = append(want, Sep{Key: bytes.Clone(s.Key), Ptr: s.Ptr})
			})
			if len(got) != len(want) {
				t.Fatalf("%s/s%d: DecodeAll count %d vs %d", cfgName(cfg), load, len(got), len(want))
			}
			for i := range got {
				if !bytes.Equal(got[i].Key, want[i].Key) || got[i].Ptr != want[i].Ptr {
					t.Fatalf("%s/s%d: DecodeAll diverges at %d", cfgName(cfg), load, i)
				}
			}
			// SetChild re-points identically and leaves the buffer intact.
			lo, hi := pageDataEnd(page), cfg.contentEnd()-pagePrefix(page)-8*len(seps)
			before, flags := bytes.Clone(page[lo:hi]), page[1]
			wantIn := bufferCount(buf, cfg, page)
			buf.SetChild(cfg, page, -1, 0xABCD)
			seg.SetChild(cfg, plain, -1, 0xABCD)
			buf.SetChild(cfg, page, len(seps)/2, 0xBEEF)
			seg.SetChild(cfg, plain, len(seps)/2, 0xBEEF)
			if buf.Ptr0(cfg, page) != 0xABCD || seg.Ptr0(cfg, plain) != 0xABCD {
				t.Fatalf("%s/s%d: SetChild(-1) diverges", cfgName(cfg), load)
			}
			k := seps[len(seps)/2].Key
			if bc := descend(buf, cfg, page, k, nil); bc != 0xBEEF || bc != descend(seg, cfg, plain, k, nil) {
				t.Fatalf("%s/s%d: SetChild(mid) diverges", cfgName(cfg), load)
			}
			if page[1] != flags || !bytes.Equal(page[lo:hi], before) || bufferCount(buf, cfg, page) != wantIn {
				t.Fatalf("%s/s%d: SetChild disturbed the buffer", cfgName(cfg), load)
			}
			// The guard stays per-layout: crossing the family's types is
			// still a wiring bug that panics, both directions.
			mustPanic := func(name string, f func()) {
				defer func() {
					if recover() == nil {
						t.Fatalf("%s/s%d: %s did not panic", cfgName(cfg), load, name)
					}
				}()
				f()
			}
			mustPanic("plain SetChild on buffered page", func() { seg.SetChild(cfg, page, 0, 0x1) })
			mustPanic("buffered SetChild on plain page", func() { buf.SetChild(cfg, plain, 0, 0x1) })
		}
	}
}

// sidecarConfig derives the sidecar tests' config from the corpus
// default (checksums on, so the shifted contentEnd runs too).
func sidecarConfig(fence bool) *Config {
	c := testConfig(0)
	c.SpillDepth = 1
	c.BufferFence = fence
	return c
}

// newBufferedPage builds a one-separator buffered branch page with
// nonzero-byte pointers, so a stray zeroing write stays visible.
func newBufferedPage(t testing.TB, cfg *Config) []byte {
	t.Helper()
	page := make([]byte, cfg.PageSize)
	if (BranchBuffered{}).Build(cfg, page, []Sep{{Key: []byte("m"), Ptr: 0x0102030405060708}}, 0x2122232425262728) != 1 {
		t.Fatal("buffered build")
	}
	return page
}

func newEmptySidecar(cfg *Config) []byte {
	side := make([]byte, cfg.PageSize)
	InitSidecar(cfg, side)
	return side
}

// pageWithWindow searches separator counts and a one-key pad until a
// buffered build satisfies pred over its window and separator count;
// the predicate owns the geometry the caller needs.
func pageWithWindow(t *testing.T, cfg *Config, pred func(lo, hi, n int) bool) []byte {
	t.Helper()
	base := []byte("k-000000")
	for n := 1; n < 500; n++ {
		for pad := 0; pad < 16; pad++ {
			trial := make([]byte, cfg.PageSize)
			ps := make([]Sep, n)
			for i := range ps {
				k := append([]byte(nil), base...)
				k[3] = byte('0' + (i/1000)%10)
				k[4] = byte('0' + (i/100)%10)
				k[5] = byte('0' + (i/10)%10)
				k[6] = byte('0' + i%10)
				ps[i] = Sep{Key: k, Ptr: UnitID(0x6162636465666768)}
			}
			ps[n-1].Key = append(ps[n-1].Key, bytes.Repeat([]byte{'x'}, pad)...)
			if (BranchBuffered{}).Build(cfg, trial, ps, UnitID(0x7172737475767778)) != n {
				continue
			}
			lo, hi, ok, err := windowOf(cfg, trial)
			must(err)
			if ok && pred(lo, hi, n) {
				return trial
			}
		}
	}
	return nil
}

// dirtyWindow fills a BUILT page's whole buffer window with 0xAA and
// returns the window — the fixture for a page whose buffer region
// must show any stray or phantom write (the buffer APIs' bookkeeping
// writes are zeros, and a zeroed window hides them). Distinct from
// dirtyPage, which fills a fresh page before any build. ok is
// bufWindow's: false when the page has no buffer state, nothing
// filled.
func dirtyWindow(c *Config, page []byte) (lo, hi int, ok bool) {
	var err error
	lo, hi, ok, err = windowOf(c, page)
	must(err)
	if ok {
		for i := lo; i < hi; i++ {
			page[i] = 0xAA
		}
	}
	return lo, hi, ok
}

// dirtyRunGap fills a run's free gap — the bytes between its used
// content and its slot table over [lo, hi) — with 0xAA: the narrower
// fill, for a run whose messages and table must stay intact while a
// read one slot past the table meets a garbage offset — out of
// bounds on a page shorter than 0xAAAA bytes past lo, garbage bytes
// otherwise — rather than a zeroed phantom slot that decodes as
// message 0 again.
func dirtyRunGap(b []byte, lo, hi int) {
	cnt, used := runMeta(b, hi)
	for i := lo + used; i < hi-4-2*cnt; i++ {
		b[i] = 0xAA
	}
}

// poisonedSegregated builds a segregated page with dirty gap bytes
// and nonzero pointers — the buffer APIs' bookkeeping writes are
// zeros, and a zeroed fixture hides a stray write.
func poisonedSegregated(t *testing.T, cfg *Config) []byte {
	t.Helper()
	page := make([]byte, cfg.PageSize)
	if (BranchSegregated{}).Build(cfg, page, []Sep{{Key: []byte("m"), Ptr: 0x0102030405060708}}, 0x1112131415161718) != 1 {
		t.Fatal("segregated build")
	}
	dirtyWindow(cfg, page)
	return page
}

// TestResetBufferEmptiesAndUnlinks pins the copy-on-write drain's
// reset primitive: ResetBuffer empties the run in place and unlinks a
// sidecar, returning its id for the caller to retire; without a
// sidecar it still empties the run and reports none; a page of the
// wrong type is refused untouched.
func TestResetBufferEmptiesAndUnlinks(t *testing.T) {
	cfg := sidecarConfig(true)
	l := BranchBuffered{}
	page := make([]byte, cfg.PageSize)
	if l.Build(cfg, page, []Sep{{Key: []byte("m"), Ptr: 7}}, 3) != 1 {
		t.Fatal("branch build")
	}
	if !appendMessage(l, cfg, page, Msg{Op: 1, Key: []byte("k-aaa"), Val: []byte("v")}) {
		t.Fatal("append refused")
	}
	side, had := resetBuffer(l, cfg, page)
	if had || side != 0 {
		t.Fatalf("reset with no sidecar reported (%d, %v), want (0, false)", side, had)
	}
	if n := bufferCount(l, cfg, page); n != 0 {
		t.Fatalf("buffer holds %d messages after reset, want 0", n)
	}
	sideBuf := make([]byte, cfg.PageSize)
	InitSidecar(cfg, sideBuf)
	if !setSidecar(l, cfg, page, sideBuf, UnitID(0xC1C2C3C4C5C6C7C8)) {
		t.Fatal("SetSidecar refused an empty buffer")
	}
	if !appendMessage(l, cfg, page, Msg{Op: 1, Key: []byte("k-bbb"), Val: []byte("w")}) {
		t.Fatal("append over a linked sidecar refused")
	}
	id, had := resetBuffer(l, cfg, page)
	if !had || id != UnitID(0xC1C2C3C4C5C6C7C8) {
		t.Fatalf("reset reported sidecar (%#x, %v), want (0xc1c2c3c4c5c6c7c8, true)", id, had)
	}
	if _, ok := sidecar(l, cfg, page); ok {
		t.Fatal("sidecar still linked after reset")
	}
	if n := bufferCount(l, cfg, page); n != 0 {
		t.Fatalf("buffer holds %d messages after sidecar reset, want 0", n)
	}
	// The reset page is a working buffered branch again: it accepts and
	// serves a fresh append at the no-sidecar run position.
	if !appendMessage(l, cfg, page, Msg{Op: 1, Key: []byte("k-ccc"), Val: []byte("x")}) {
		t.Fatal("append refused after reset")
	}
	if n := bufferCount(l, cfg, page); n != 1 {
		t.Fatalf("buffer holds %d messages after post-reset append, want 1", n)
	}
	raw := make([]byte, cfg.PageSize)
	if id, had := resetBuffer(l, cfg, raw); had || id != 0 {
		t.Fatalf("reset accepted a non-buffered page: (%d, %v)", id, had)
	}
}

// TestRelinkSidecarRewritesID pins the copy-on-write shadow's relink:
// with a sidecar linked, RelinkSidecar rewrites the stored id in
// place — buffer window and run contents untouched — and refuses a
// page with no link or of the wrong type.
func TestRelinkSidecarRewritesID(t *testing.T) {
	cfg := sidecarConfig(false)
	l := BranchBuffered{}
	page := make([]byte, cfg.PageSize)
	if l.Build(cfg, page, []Sep{{Key: []byte("m"), Ptr: 7}}, 3) != 1 {
		t.Fatal("branch build")
	}
	if relinkSidecar(l, cfg, page, 99) {
		t.Fatal("relink accepted a page with no sidecar linked")
	}
	side := make([]byte, cfg.PageSize)
	InitSidecar(cfg, side)
	if !setSidecar(l, cfg, page, side, 42) {
		t.Fatal("SetSidecar refused an empty buffer")
	}
	if !appendMessage(l, cfg, page, Msg{Op: 1, Key: []byte("k-aaa"), Val: []byte("v")}) {
		t.Fatal("append refused")
	}
	if !relinkSidecar(l, cfg, page, 77) {
		t.Fatal("relink refused a linked page")
	}
	if id, ok := sidecar(l, cfg, page); !ok || id != 77 {
		t.Fatalf("sidecar after relink = (%d, %v), want (77, true)", id, ok)
	}
	if n := bufferCount(l, cfg, page); n != 1 {
		t.Fatalf("buffer holds %d messages after relink, want 1 (window untouched)", n)
	}
	if m, ok := bufferRead(l, cfg, page, []byte("k-aaa")); !ok || string(m.Val) != "v" {
		t.Fatalf("run content after relink = (%q, %v), want (\"v\", true)", m.Val, ok)
	}
	raw := make([]byte, cfg.PageSize)
	if relinkSidecar(l, cfg, raw, 5) {
		t.Fatal("relink accepted a non-buffered page")
	}
}

// TestBufferAPIsRefuseWrongTypeUntouched pins the type guards at the
// byte level: ResetBuffer and RelinkSidecar on a page of another
// branch layout refuse AND leave every byte intact — the guard's
// point is not the return value but never stomping a page whose
// layout only resembles the buffered one. A no-fence buffered page's
// reset is exercised the same way: only the run region may change.
func TestBufferAPIsRefuseWrongTypeUntouched(t *testing.T) {
	cfg := sidecarConfig(false)
	page := poisonedSegregated(t, cfg)
	// The buffered layouts share the segregated byte shape, so a
	// foreign flags byte with the sidecar bit set is representable;
	// the type guard alone must refuse it.
	page[1] |= flagBufferSidecar
	snap := append([]byte(nil), page...)
	l := BranchBuffered{}
	if id, had := resetBuffer(l, cfg, page); had || id != 0 {
		t.Fatalf("ResetBuffer accepted a segregated page: (%d, %v)", id, had)
	}
	if !bytes.Equal(page, snap) {
		t.Fatal("ResetBuffer mutated a segregated page it refused")
	}
	if relinkSidecar(l, cfg, page, UnitID(0xA1A2A3A4A5A6A7A8)) {
		t.Fatal("RelinkSidecar accepted a segregated page")
	}
	if !bytes.Equal(page, snap) {
		t.Fatal("RelinkSidecar mutated a segregated page it refused")
	}
	page[1] &^= flagBufferSidecar
	// No-fence buffered page: reset must not write a fence block that
	// is not there — the bytes it would land on stay intact (nonzero
	// pointers make a stray two-byte zeroing visible; the narrow-gap
	// arm of the tight-gap test covers the below-window landing).
	nf := make([]byte, cfg.PageSize)
	if l.Build(cfg, nf, []Sep{{Key: []byte("m"), Ptr: 0x2122232425262728}}, 0x3132333435363738) != 1 {
		t.Fatal("buffered build")
	}
	if !appendMessage(l, cfg, nf, Msg{Op: 1, Key: []byte("k-aaa"), Val: []byte("v")}) {
		t.Fatal("append refused")
	}
	if _, had := resetBuffer(l, cfg, nf); had {
		t.Fatal("phantom sidecar")
	}
	// Reset is bookkeeping, not a scrub: stale message bytes may
	// remain inside the buffer window, but everything OUTSIDE it —
	// header, separators, children — must match a fresh build.
	if !SubtreeBuffered(nf) {
		t.Fatal("ResetBuffer cleared conservative flagSubtreeBuffered")
	}
	fresh := make([]byte, cfg.PageSize)
	if l.Build(cfg, fresh, []Sep{{Key: []byte("m"), Ptr: 0x2122232425262728}}, 0x3132333435363738) != 1 {
		t.Fatal("buffered rebuild")
	}
	fresh[1] |= flagSubtreeBuffered
	lo, hi, ok, _ := windowOf(cfg, nf)
	if !ok {
		t.Fatal("no buffer window on the buffered page")
	}
	if !bytes.Equal(nf[:lo], fresh[:lo]) || !bytes.Equal(nf[hi:], fresh[hi:]) {
		t.Fatal("no-fence reset touched bytes outside the buffer window")
	}
	// Fence-carrying page: an append arms the fence; the reset must
	// disarm and zero it — outside the window the page returns to its
	// freshly built image, armed-flag byte cleared and subtree-buffered preserved.
	fcfg := sidecarConfig(true)
	fp := make([]byte, fcfg.PageSize)
	if l.Build(fcfg, fp, []Sep{{Key: []byte("m"), Ptr: 0x4142434445464748}}, 0x5152535455565758) != 1 {
		t.Fatal("fence build")
	}
	if !appendMessage(l, fcfg, fp, Msg{Op: 1, Key: []byte("k-aaa"), Val: []byte("v")}) {
		t.Fatal("fence append refused")
	}
	if _, had := resetBuffer(l, fcfg, fp); had {
		t.Fatal("phantom sidecar on the fence page")
	}
	if !SubtreeBuffered(fp) {
		t.Fatal("fence ResetBuffer cleared conservative flagSubtreeBuffered")
	}
	ffresh := make([]byte, fcfg.PageSize)
	if l.Build(fcfg, ffresh, []Sep{{Key: []byte("m"), Ptr: 0x4142434445464748}}, 0x5152535455565758) != 1 {
		t.Fatal("fence rebuild")
	}
	ffresh[1] |= flagSubtreeBuffered
	// DrainBuffer owes the same disarm ("cleared by every reset"): a
	// drained fence page returns to the fresh image outside its
	// window, armed bit cleared and subtree-buffered preserved.
	dp := make([]byte, fcfg.PageSize)
	if l.Build(fcfg, dp, []Sep{{Key: []byte("m"), Ptr: 0x4142434445464748}}, 0x5152535455565758) != 1 {
		t.Fatal("fence build")
	}
	if !appendMessage(l, fcfg, dp, Msg{Op: 1, Key: []byte("k-aaa"), Val: []byte("v")}) {
		t.Fatal("fence append refused")
	}
	drained := 0
	l.DrainBuffer(fcfg, dp, func(Msg) { drained++ })
	if drained != 1 {
		t.Fatalf("fence drain sank %d messages, want 1", drained)
	}
	if !SubtreeBuffered(dp) {
		t.Fatal("fence DrainBuffer cleared conservative flagSubtreeBuffered")
	}
	flo, fhi, fok, _ := windowOf(fcfg, fp)
	if !fok {
		t.Fatal("no buffer window on the fence page")
	}
	// The armed bit is the fence's validity source; a reset fence's
	// stale block bytes are bookkeeping residue like the run
	// window's. Everything else outside the window matches a fresh
	// build — the flags byte (armed bit cleared) included.
	fb := fenceOffOf(fcfg, fp)
	fpX := append([]byte(nil), fp...)
	copy(fpX[fb:fb+fenceBlock], ffresh[fb:fb+fenceBlock])
	if !bytes.Equal(fpX[:flo], ffresh[:flo]) || !bytes.Equal(fpX[fhi:], ffresh[fhi:]) {
		t.Fatal("fence reset left bytes outside the window (fence content aside) differing from a fresh build")
	}
	dlo, dhi, dok, _ := windowOf(fcfg, dp)
	dfb := fenceOffOf(fcfg, dp)
	if !dok {
		t.Fatal("no buffer window on the drained fence page")
	}
	dpX := append([]byte(nil), dp...)
	copy(dpX[dfb:dfb+fenceBlock], ffresh[dfb:dfb+fenceBlock])
	if !bytes.Equal(dpX[:dlo], ffresh[:dlo]) || !bytes.Equal(dpX[dhi:], ffresh[dhi:]) {
		t.Fatal("fence drain left bytes outside the window (fence content aside) differing from a fresh build")
	}
}

// TestSidecarLifecycleRefusals pins the sidecar link/read/unlink
// guards at the byte level: every refusal leaves the page image
// untouched and never half-arms the link flag, and each refusal case
// exercises exactly one invariant — foreign layout, double link,
// chained sidecar, strictly-newer (non-empty sidecar), undrained
// runs, and window legality after the 8-byte shrink.
func TestSidecarLifecycleRefusals(t *testing.T) {
	cfg := sidecarConfig(false)
	l := BranchBuffered{}

	// Foreign layout with the sidecar bit representable: refused with
	// nothing read and nothing written (poisoned gap, nonzero
	// pointers — the bookkeeping writes are zeros).
	seg := poisonedSegregated(t, cfg)
	seg[1] |= flagBufferSidecar
	segSnap := append([]byte(nil), seg...)
	clean := newEmptySidecar(cfg)
	if id, ok := sidecar(l, cfg, seg); ok || id != 0 {
		t.Fatalf("Sidecar read a segregated page: (%d, %v)", id, ok)
	}
	if setSidecar(l, cfg, seg, clean, 5) {
		t.Fatal("SetSidecar accepted a segregated page")
	}
	if !bytes.Equal(seg, segSnap) {
		t.Fatal("a refused sidecar API mutated the segregated page")
	}
	// The same foreign layout WITHOUT the sidecar bit: the TYPE guard
	// alone must refuse the link — nothing else in SetSidecar's
	// precondition chain fires on this page.
	seg[1] &^= flagBufferSidecar
	segSnap2 := append([]byte(nil), seg...)
	if setSidecar(l, cfg, seg, clean, 5) {
		t.Fatal("SetSidecar accepted a segregated page without the sidecar bit")
	}
	if !bytes.Equal(seg, segSnap2) {
		t.Fatal("the refused link mutated the segregated page")
	}

	// Unlinked buffered page: no sidecar to report or clear.
	page := newBufferedPage(t, cfg)
	if id, ok := sidecar(l, cfg, page); ok || id != 0 {
		t.Fatalf("Sidecar reported (%d, %v) on an unlinked page", id, ok)
	}

	// Double link refused; the original link stays intact.
	sideA := newEmptySidecar(cfg)
	if !setSidecar(l, cfg, page, sideA, UnitID(0xA1A2A3A4A5A6A7A8)) {
		t.Fatal("first link refused")
	}
	sideB := newEmptySidecar(cfg)
	if setSidecar(l, cfg, page, sideB, UnitID(0xB1B2B3B4B5B6B7B8)) {
		t.Fatal("double link accepted")
	}
	if id, ok := sidecar(l, cfg, page); !ok || id != UnitID(0xA1A2A3A4A5A6A7A8) {
		t.Fatalf("original link after refused double link = (%#x, %v)", id, ok)
	}

	// A chained sidecar never links (the tail would be invisible).
	pageC := newBufferedPage(t, cfg)
	sideC := newEmptySidecar(cfg)
	if !SetSidecarNext(sideC, 43) {
		t.Fatal("chain link refused")
	}
	if setSidecar(l, cfg, pageC, sideC, 7) {
		t.Fatal("SetSidecar accepted a chained sidecar")
	}
	if id, ok := sidecar(l, cfg, pageC); ok || id != 0 {
		t.Fatalf("refused link left a sidecar visible: (%d, %v)", id, ok)
	}

	// Strictly-newer: a sidecar holding messages links nowhere, and
	// its holder cannot unlink it either.
	pageD := newBufferedPage(t, cfg)
	sideD := newEmptySidecar(cfg)
	if !setSidecar(l, cfg, pageD, sideD, 9) {
		t.Fatal("link refused")
	}
	// The spill merges the IN-PAGE run into the sidecar, so seed the
	// in-page run first — the spill then leaves the sidecar non-empty.
	if !appendMessage(l, cfg, pageD, Msg{Op: 1, Key: []byte("k-aaa"), Val: []byte("v")}) {
		t.Fatal("append refused")
	}
	if !spillMessage(l, cfg, pageD, sideD, &Scratch{}, Msg{Op: 1, Key: []byte("k-ccc"), Val: []byte("u")}) {
		t.Fatal("spill refused")
	}
	if sidecarCount(cfg, sideD) == 0 {
		t.Fatal("spill left the sidecar empty — the refusal below would not be discriminating")
	}
	pageE := newBufferedPage(t, cfg)
	if setSidecar(l, cfg, pageE, sideD, 10) {
		t.Fatal("SetSidecar accepted a non-empty sidecar (strictly-newer violated)")
	}

	// Happy-path unlink re-initializes the widened window: the stale
	// id bytes (nonzero on purpose) sit exactly where the run meta
	// returns, so a skipped re-init leaves garbage bookkeeping.
	pageG := newBufferedPage(t, cfg)
	sideG := newEmptySidecar(cfg)
	if !setSidecar(l, cfg, pageG, sideG, UnitID(0xF1F2F3F4F5F6F7F8)) {
		t.Fatal("link refused")
	}
	if !l.ClearSidecar(cfg, pageG, sideG) {
		t.Fatal("unlink of drained runs refused")
	}
	if n := bufferCount(l, cfg, pageG); n != 0 {
		t.Fatalf("buffer reports %d messages after unlink, want 0", n)
	}
	if !appendMessage(l, cfg, pageG, Msg{Op: 1, Key: []byte("k-ddd"), Val: []byte("y")}) {
		t.Fatal("append refused after unlink")
	}
	if m, ok := bufferRead(l, cfg, pageG, []byte("k-ddd")); !ok || string(m.Val) != "y" {
		t.Fatalf("read after unlink+append = (%q, %v), want (\"y\", true)", m.Val, ok)
	}

	// Window legality: a page whose gap holds a run header but not
	// the 8-byte id shrink refuses the link and un-arms cleanly.
	wpage := pageWithWindow(t, cfg, func(lo, hi, _ int) bool { return hi-lo < 12 })
	if wpage == nil {
		t.Fatal("no page with a [4,12) window constructible")
	}
	wSnap := append([]byte(nil), wpage...)
	sideW := newEmptySidecar(cfg)
	if setSidecar(l, cfg, wpage, sideW, 13) {
		t.Fatal("SetSidecar accepted a window with no room for the id shrink")
	}
	if id, ok := sidecar(l, cfg, wpage); ok || id != 0 {
		t.Fatalf("refused link left the flag armed: (%d, %v)", id, ok)
	}
	if !bytes.Equal(wpage, wSnap) {
		t.Fatal("refused window-shrink link mutated the page")
	}
}

// TestSpillBoundaries pins SpillMessage's two refusal checks at their
// exact boundaries: a message that exactly fills the emptied in-page
// window spills, one byte more refuses; a sidecar that exactly
// absorbs the merge accepts, one byte over refuses — and every
// refusal leaves BOTH pages byte-identical.
func TestSpillBoundaries(t *testing.T) {
	cfg := sidecarConfig(false)
	l := BranchBuffered{}
	page := newBufferedPage(t, cfg)
	side := newEmptySidecar(cfg)
	if !setSidecar(l, cfg, page, side, 3) {
		t.Fatal("link refused")
	}
	lo, hi, ok, _ := windowOf(cfg, page)
	if !ok {
		t.Fatal("no window")
	}
	// The in-page fit bound: runAppend into the emptied window needs
	// msgSize plus the 2-byte directory slot; exact fit passes.
	fit := (hi - 4 - 2) - lo - msgSize(Msg{Op: 1, Key: []byte("k-big")})
	big := Msg{Op: 1, Key: []byte("k-big"), Val: bytes.Repeat([]byte{0x77}, fit)}
	over := Msg{Op: 1, Key: []byte("k-big"), Val: bytes.Repeat([]byte{0x77}, fit+1)}
	pSnap := append([]byte(nil), page...)
	sSnap := append([]byte(nil), side...)
	if spillMessage(l, cfg, page, side, &Scratch{}, over) {
		t.Fatal("spill accepted a message one byte past the window fit")
	}
	if !bytes.Equal(page, pSnap) || !bytes.Equal(side, sSnap) {
		t.Fatal("refused spill mutated a page")
	}
	if !spillMessage(l, cfg, page, side, &Scratch{}, big) {
		t.Fatal("spill refused an exactly fitting message")
	}
	if m, ok := bufferRead(l, cfg, page, []byte("k-big")); !ok || len(m.Val) != fit {
		t.Fatalf("exact-fit spill readback = (%d bytes, %v), want (%d, true)", len(m.Val), ok, fit)
	}
	// The sidecar absorb bound: keep spilling until the sidecar run
	// cannot absorb the merge (its region is far larger than the
	// in-page window, so it takes several) — the refusal must leave
	// both pages byte-identical.
	filler := bytes.Repeat([]byte{0x55}, 400)
	refused := false
	for i := 0; i < 64 && !refused; i++ {
		key := []byte("k-fill-..")
		key[7], key[8] = byte('a'+i/26), byte('a'+i%26)
		pSnap = append(pSnap[:0], page...)
		sSnap = append(sSnap[:0], side...)
		if !spillMessage(l, cfg, page, side, &Scratch{}, Msg{Op: 1, Key: key, Val: filler}) {
			refused = true
			if !bytes.Equal(page, pSnap) || !bytes.Equal(side, sSnap) {
				t.Fatal("refused absorb mutated a page")
			}
		}
	}
	if !refused {
		t.Fatal("the sidecar never refused a merge (fixture too small to fill it)")
	}
}

// TestSpillWidensFenceAndBounds pins the spill's two widen duties: the
// fence band must grow to cover the landed message (a stale band
// would make BufferRead skip a key that IS buffered — a wrong
// result, not a slowdown), and with a suffix width configured the
// page's suffix bounds must widen over the landed key too.
func TestSpillWidensFenceAndBounds(t *testing.T) {
	cfg := sidecarConfig(true)
	l := BranchBuffered{}
	// Two separators: the count byte's low bit is CLEAR, so a mutant
	// reading the fence-carry flag from the wrong header byte skips
	// the widen and the landed key goes dark.
	page := make([]byte, cfg.PageSize)
	if l.Build(cfg, page, []Sep{
		{Key: []byte("m"), Ptr: 0x0102030405060708},
		{Key: []byte("t"), Ptr: 0x1112131415161718},
	}, 0x2122232425262728) != 2 {
		t.Fatal("buffered build")
	}
	side := newEmptySidecar(cfg)
	if !setSidecar(l, cfg, page, side, 3) {
		t.Fatal("link refused")
	}
	// Arm the band well above the key the spill will land.
	if !appendMessage(l, cfg, page, Msg{Op: 1, Key: []byte("k-mmm"), Val: []byte("v")}) {
		t.Fatal("append refused")
	}
	if !spillMessage(l, cfg, page, side, &Scratch{}, Msg{Op: 1, Key: []byte("k-aaa"), Val: []byte("w")}) {
		t.Fatal("spill refused")
	}
	if m, ok := bufferRead(l, cfg, page, []byte("k-aaa")); !ok || string(m.Val) != "w" {
		t.Fatalf("spilled message invisible to BufferRead: (%q, %v) — the fence band did not widen", m.Val, ok)
	}
	// Suffix bounds: a landed key above the current max must widen it.
	wcfg := testConfig(8)
	wcfg.SpillDepth = 1
	wpage := make([]byte, wcfg.PageSize)
	if l.Build(wcfg, wpage, []Sep{{Key: []byte("m"), Ptr: 0x0102030405060708}}, 0x2122232425262728) != 1 {
		t.Fatal("buffered build")
	}
	wside := make([]byte, wcfg.PageSize)
	InitSidecar(wcfg, wside)
	if !setSidecar(l, wcfg, wpage, wside, 3) {
		t.Fatal("link refused")
	}
	if !appendMessage(l, wcfg, wpage, Msg{Op: 1, Key: []byte("b-low-aaaaaaaa"), Val: []byte("v")}) {
		t.Fatal("append refused")
	}
	_, mxBefore := SuffixBounds(wcfg, wpage)
	if !spillMessage(l, wcfg, wpage, wside, &Scratch{}, Msg{Op: 1, Key: []byte("z-high-zzzzzzzz"), Val: []byte("w")}) {
		t.Fatal("spill refused")
	}
	if _, mxAfter := SuffixBounds(wcfg, wpage); mxAfter == mxBefore {
		t.Fatal("suffix max did not widen over the spilled key")
	}
	// The widen is two-sided: a landed key below the current min must
	// pull the min down too.
	mnBefore, _ := SuffixBounds(wcfg, wpage)
	if !spillMessage(l, wcfg, wpage, wside, &Scratch{}, Msg{Op: 1, Key: []byte("a-low--00000000"), Val: []byte("u")}) {
		t.Fatal("low spill refused")
	}
	if mnAfter, _ := SuffixBounds(wcfg, wpage); mnAfter == mnBefore {
		t.Fatal("suffix min did not widen under the spilled key")
	}
}

// TestSpillScratchReuseAndMergeOrder pins the scratch's cross-call
// hygiene and the two merge tail branches: one Scratch serves
// successive spills without stale content bleeding in, and the
// merged drain yields the exact multiset in key order with the
// sidecar's entries first on ties — exercising both the
// side-exhausts-first and page-exhausts-first tails.
func TestSpillScratchReuseAndMergeOrder(t *testing.T) {
	cfg := sidecarConfig(false)
	l := BranchBuffered{}
	page := newBufferedPage(t, cfg)
	side := newEmptySidecar(cfg)
	if !setSidecar(l, cfg, page, side, 3) {
		t.Fatal("link refused")
	}
	sc := &Scratch{}
	// Spill 1: in-page {k-ccc} merges to the sidecar, k-eee lands.
	if !appendMessage(l, cfg, page, Msg{Op: 1, Key: []byte("k-ccc"), Val: []byte("c1")}) {
		t.Fatal("append refused")
	}
	if !spillMessage(l, cfg, page, side, sc, Msg{Op: 2, Key: []byte("k-eee"), Val: []byte("e1")}) {
		t.Fatal("spill refused")
	}
	// Spill 2, same scratch: {k-eee} merges after k-ccc, k-aaa lands.
	if !spillMessage(l, cfg, page, side, sc, Msg{Op: 3, Key: []byte("k-aaa"), Val: []byte("a1")}) {
		t.Fatal("second spill refused")
	}
	// Sidecar {k-ccc, k-eee}, in-page {k-aaa}: the in-page run
	// exhausts first (k-aaa lowest), so the side-only tail runs; the
	// exact multiset proves no stale scratch content leaked in.
	var got []string
	l.DrainSpilled(cfg, page, side, sc, func(m Msg) {
		got = append(got, string(m.Key)+"="+string(m.Val))
	})
	want := []string{"k-aaa=a1", "k-ccc=c1", "k-eee=e1"}
	if len(got) != len(want) {
		t.Fatalf("drain yielded %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("drain yielded %v, want %v", got, want)
		}
	}
	// Round 2 on the emptied pair: side {k-xxx}, page {k-ppp, k-qqq}
	// after one spill plus appends — the side exhausts first and the
	// page-only tail runs.
	if !appendMessage(l, cfg, page, Msg{Op: 1, Key: []byte("k-xxx"), Val: []byte("x1")}) {
		t.Fatal("append refused")
	}
	if !spillMessage(l, cfg, page, side, sc, Msg{Op: 1, Key: []byte("k-ppp"), Val: []byte("p1")}) {
		t.Fatal("spill refused")
	}
	if !appendMessage(l, cfg, page, Msg{Op: 1, Key: []byte("k-qqq"), Val: []byte("q1")}) {
		t.Fatal("append refused")
	}
	got = got[:0]
	l.DrainSpilled(cfg, page, side, sc, func(m Msg) {
		got = append(got, string(m.Key)+"="+string(m.Val))
	})
	want = []string{"k-ppp=p1", "k-qqq=q1", "k-xxx=x1"}
	if len(got) != len(want) {
		t.Fatalf("second drain yielded %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("second drain yielded %v, want %v", got, want)
		}
	}
	if bufferCount(l, cfg, page) != 0 || sidecarCount(cfg, side) != 0 {
		t.Fatal("drain left residue in a run")
	}
	// Round 3 exercises the SPILL merge's own tails: an in-page run
	// outlasting the sidecar run (in-tail), a sidecar run outlasting
	// the in-page run (side-tail), and an equal-key tie where the
	// sidecar's strictly older entry must come first.
	if !appendMessage(l, cfg, page, Msg{Op: 1, Key: []byte("k-ccc"), Val: []byte("c2")}) {
		t.Fatal("append refused")
	}
	if !spillMessage(l, cfg, page, side, sc, Msg{Op: 1, Key: []byte("k-bbb"), Val: []byte("b2")}) {
		t.Fatal("spill refused")
	}
	if !appendMessage(l, cfg, page, Msg{Op: 1, Key: []byte("k-yyy"), Val: []byte("y2")}) {
		t.Fatal("append refused")
	}
	// Merge {k-bbb, k-yyy} with side {k-ccc}: in-tail after the side
	// exhausts mid-run.
	if !spillMessage(l, cfg, page, side, sc, Msg{Op: 1, Key: []byte("k-zzz"), Val: []byte("z2")}) {
		t.Fatal("spill refused")
	}
	// Landing a LOW key leaves the in-page run {k-zzz} outlasted by
	// the side run at the next merge: the side-tail arm runs.
	if !spillMessage(l, cfg, page, side, sc, Msg{Op: 2, Key: []byte("k-bbb"), Val: []byte("b3")}) {
		t.Fatal("spill refused")
	}
	// The tie: k-bbb now exists in the sidecar (older, "b2") and
	// lands again in-page ("b3"); a further spill merges them and the
	// older side entry must precede the newer one.
	if !spillMessage(l, cfg, page, side, sc, Msg{Op: 1, Key: []byte("k-aaa"), Val: []byte("a3")}) {
		t.Fatal("spill refused")
	}
	got = got[:0]
	l.DrainSpilled(cfg, page, side, sc, func(m Msg) {
		got = append(got, string(m.Key)+"="+string(m.Val))
	})
	want = []string{"k-aaa=a3", "k-bbb=b2", "k-bbb=b3", "k-ccc=c2", "k-yyy=y2", "k-zzz=z2"}
	if len(got) != len(want) {
		t.Fatalf("round-3 drain yielded %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("round-3 drain yielded %v, want %v", got, want)
		}
	}
}

// TestSpilledDrainRestoresLinkedImage pins the reset every emptying
// path runs, through the spilled-drain oracle over a fenced, linked
// pair: outside the window (fence block carved out), the drained
// page matches a freshly built-and-linked image, armed bit included.
func TestSpilledDrainRestoresLinkedImage(t *testing.T) {
	l := BranchBuffered{}
	fcfg := sidecarConfig(true)
	fp := make([]byte, fcfg.PageSize)
	if l.Build(fcfg, fp, []Sep{{Key: []byte("m"), Ptr: 0x4142434445464748}}, 0x5152535455565758) != 1 {
		t.Fatal("fence build")
	}
	fside := make([]byte, fcfg.PageSize)
	InitSidecar(fcfg, fside)
	if !setSidecar(l, fcfg, fp, fside, 5) {
		t.Fatal("link refused")
	}
	if !appendMessage(l, fcfg, fp, Msg{Op: 1, Key: []byte("k-aaa"), Val: []byte("v")}) {
		t.Fatal("append refused")
	}
	// The drain disarms the fence: outside the window (fence block
	// carved out), the page matches a freshly built-and-linked image.
	drainSank := 0
	l.DrainSpilled(fcfg, fp, fside, &Scratch{}, func(Msg) { drainSank++ })
	if drainSank != 1 {
		t.Fatalf("fence drain sank %d messages, want 1", drainSank)
	}
	fresh := make([]byte, fcfg.PageSize)
	if l.Build(fcfg, fresh, []Sep{{Key: []byte("m"), Ptr: 0x4142434445464748}}, 0x5152535455565758) != 1 {
		t.Fatal("fence rebuild")
	}
	freshSide := make([]byte, fcfg.PageSize)
	InitSidecar(fcfg, freshSide)
	if !setSidecar(l, fcfg, fresh, freshSide, 5) {
		t.Fatal("fresh link refused")
	}
	flo, fhi, fok, _ := windowOf(fcfg, fp)
	if !fok {
		t.Fatal("no window on the drained page")
	}
	fb := fenceOffOf(fcfg, fp)
	fpX := append([]byte(nil), fp...)
	copy(fpX[fb:fb+fenceBlock], fresh[fb:fb+fenceBlock])
	if !bytes.Equal(fpX[:flo], fresh[:flo]) || !bytes.Equal(fpX[fhi:], fresh[fhi:]) {
		t.Fatal("spilled drain left bytes outside the window (fence block aside) differing from a fresh linked build")
	}
}

// TestSpillAbsorbExactBoundary pins the sidecar absorb check at its
// exact edge, constructed from live counter reads: a merge landing
// exactly on the capacity line spills, and the same construction one
// byte heavier refuses with both pages untouched.
func TestSpillAbsorbExactBoundary(t *testing.T) {
	cfg := sidecarConfig(false)
	l := BranchBuffered{}
	build := func(extra int) (page, side []byte) {
		page = newBufferedPage(t, cfg)
		side = newEmptySidecar(cfg)
		if !setSidecar(l, cfg, page, side, 3) {
			t.Fatal("link refused")
		}
		filler := bytes.Repeat([]byte{0x55}, 300)
		for i := 0; ; i++ {
			key := []byte("k-fill-..")
			key[7], key[8] = byte('a'+i/26), byte('a'+i%26)
			SL, SH := sidecarRunLo, cfg.contentEnd()
			cnt, sB := runMeta(side, SH)
			// Stop while two more filler merges still fit comfortably.
			if SH-4-2*(cnt+4)-SL-sB < 3*(len(filler)+16) {
				break
			}
			if !spillMessage(l, cfg, page, side, &Scratch{}, Msg{Op: 1, Key: key, Val: filler}) {
				t.Fatal("fill spill refused early")
			}
		}
		// Tune the landing so the NEXT merge (of exactly this landing)
		// sits `extra` bytes past the exact absorb capacity; the fill
		// loop always leaves exactly ONE in-page message, matching
		// the cnt+1+1 directory model below. All
		// quantities are live counter reads: the tuned spill first
		// merges the current in-page run (iB bytes) into the side,
		// then the landing (5+len(key)+vlen) becomes the in-page run
		// the final merge must absorb.
		SL, SH := sidecarRunLo, cfg.contentEnd()
		cnt, sB := runMeta(side, SH)
		_, hi, _, _ := windowOf(cfg, page)
		_, iB := runMeta(page, hi)
		key := []byte("k-tune")
		vlen := (SH - 4 - 2*(cnt+1+1)) - SL - sB - iB - (5 + len(key)) + extra
		if vlen <= 0 || vlen > 2000 {
			t.Fatalf("boundary construction off: vlen %d", vlen)
		}
		// The tuned landing spills in (merging the last filler first).
		if !spillMessage(l, cfg, page, side, &Scratch{}, Msg{Op: 1, Key: key, Val: bytes.Repeat([]byte{0x66}, vlen)}) {
			t.Fatal("tuned spill refused")
		}
		return page, side
	}
	// extra=0: the tuned landing's merge exactly fills — accepted.
	page, side := build(0)
	if !spillMessage(l, cfg, page, side, &Scratch{}, Msg{Op: 1, Key: []byte("k-last"), Val: []byte("v")}) {
		t.Fatal("exact-capacity merge refused")
	}
	// extra=1: one byte over — refused, both pages untouched.
	page, side = build(1)
	pSnap := append([]byte(nil), page...)
	sSnap := append([]byte(nil), side...)
	if spillMessage(l, cfg, page, side, &Scratch{}, Msg{Op: 1, Key: []byte("k-last"), Val: []byte("v")}) {
		t.Fatal("over-capacity merge accepted")
	}
	if !bytes.Equal(page, pSnap) || !bytes.Equal(side, sSnap) {
		t.Fatal("refused merge mutated a page")
	}
}

// TestSpillDrainForeignRunAndNarrowWindow pins the guards with a
// discriminating foreign fixture — a segregated page whose gap holds
// a VALID-looking run and the sidecar flag bit — and the drain's
// fence-guard misfire class on a narrow linked window, where a reset
// aimed at an absent fence block lands below the window inside the
// suffix heap.
func TestSpillDrainForeignRunAndNarrowWindow(t *testing.T) {
	cfg := sidecarConfig(false)
	l := BranchBuffered{}
	// Foreign page with a well-formed run: zero the poison off the
	// run's meta words, append a real message into the gap, set the
	// sidecar bit. Every guard operand now has consequences: without
	// the type test, the spill lands here and the drain sinks from
	// here.
	seg := poisonedSegregated(t, cfg)
	// The bit is set BEFORE the window derives: with it set, bufWindow
	// shifts hi by the id field, and the crafted run must sit where a
	// guard-less spill or drain would actually read it.
	seg[1] |= flagBufferSidecar
	slo, shi, sok, _ := geometryOf(cfg, seg) // the run meta is poison until zeroed below
	if !sok {
		t.Fatal("no gap window on the segregated page")
	}
	for i := shi - 4; i < shi; i++ {
		seg[i] = 0
	}
	if !runAppend(seg, slo, shi, Msg{Op: 1, Key: []byte("k-foreign"), Val: []byte("f")}) {
		t.Fatal("crafted run append failed")
	}
	clean := newEmptySidecar(cfg)
	segSnap := append([]byte(nil), seg...)
	if spillMessage(l, cfg, seg, clean, &Scratch{}, Msg{Op: 1, Key: []byte("k-x"), Val: []byte("v")}) {
		t.Fatal("SpillMessage accepted a segregated page")
	}
	if !bytes.Equal(seg, segSnap) {
		t.Fatal("refused spill mutated the segregated page")
	}
	// Narrow linked window: post-link width in [12, 42), so an absent
	// fence block's offset sits BELOW the window — a misfired fence
	// reset during the drain would stomp the suffix heap.
	// Odd separator count: the header count byte's low bit is SET, so
	// a mutant reading the fence flag from that byte fires the
	// misdirected reset here. The pre-link gap cap of 49 keeps the
	// post-link width under 41, so BOTH bytes of a misfired fence
	// reset land below the window.
	np := pageWithWindow(t, cfg, func(lo, hi, n int) bool {
		return hi-lo >= 20 && hi-lo < 49 && n%2 == 1
	})
	if np == nil {
		t.Fatal("no page with a [20,49) window constructible")
	}
	nside := newEmptySidecar(cfg)
	if !setSidecar(l, cfg, np, nside, 3) {
		t.Fatal("narrow link refused")
	}
	nSnap := append([]byte(nil), np...)
	nlo, _, _, _ := windowOf(cfg, np)
	l.DrainSpilled(cfg, np, nside, &Scratch{}, func(Msg) {})
	if !bytes.Equal(np[:nlo], nSnap[:nlo]) {
		t.Fatal("drain on a narrow no-fence window wrote below the window (suffix-heap stomp)")
	}
}

// TestBufferedAPIsForeignPageSweep pins every buffered-branch API's
// type guard against one discriminating foreign fixture: a segregated
// page carrying a valid-looking crafted run, an extent-backed
// separator, and nonzero pointers. Each API returns its zero result
// and leaves every byte in place — reads enumerate nothing, writes
// land nothing. The buffered control page proves each callback zero
// and the remap zero come from the guard, not the fixture.
func TestBufferedAPIsForeignPageSweep(t *testing.T) {
	cfg := sidecarConfig(false)
	cfg.InlineT = 24
	l := BranchBuffered{}
	long := bytes.Repeat([]byte{0xBB}, 90)
	seps := []Sep{
		{Key: []byte("m-inline"), Ptr: 0x0102030405060708},
		{Key: long[:24], Ptr: 0x1112131415161718, KeyExt: &KeyExtentRef{Page: UnitID(0xE1E2E3E4E5E6E7E8), Len: uint32(len(long))}},
	}
	seg := make([]byte, cfg.PageSize)
	if (BranchSegregated{}).Build(cfg, seg, seps, 0x2122232425262728) != 2 {
		t.Fatal("segregated build")
	}
	lo, hi, ok := dirtyWindow(cfg, seg)
	if !ok {
		t.Fatal("no gap window on the segregated page")
	}
	// LOAD-BEARING: the run meta words are re-zeroed out of the
	// poison so runAppend builds a VALID run — with 0xAAAA counts the
	// crafted run is unreachable and every guard-drop below would go
	// unobserved.
	for i := hi - 4; i < hi; i++ {
		seg[i] = 0
	}
	if !runAppend(seg, lo, hi, Msg{Op: 1, Key: []byte("k-foreign"), Val: []byte("f")}) {
		t.Fatal("crafted run append failed")
	}
	snap := append([]byte(nil), seg...)

	if appendMessage(l, cfg, seg, Msg{Op: 1, Key: []byte("k-x"), Val: []byte("v")}) {
		t.Fatal("AppendMessage accepted a segregated page")
	}
	if n := bufferCount(l, cfg, seg); n != 0 {
		t.Fatalf("BufferCount %d on a segregated page, want 0", n)
	}
	if _, found := bufferRead(l, cfg, seg, []byte("k-foreign")); found {
		t.Fatal("BufferRead served a segregated page's crafted run")
	}
	if insertSep(l, cfg, seg, Sep{Key: []byte("q"), Ptr: 5}, nil) {
		t.Fatal("InsertSep accepted a segregated page")
	}
	if n := remapSepExtents(l, cfg, seg, func(UnitID) (UnitID, bool) { return 1, true }); n != 0 {
		t.Fatalf("RemapSepExtents rewrote %d refs on a segregated page", n)
	}
	refs := 0
	sepExtentRefs(l, cfg, seg, func(KeyExtentRef) { refs++ })
	if refs != 0 {
		t.Fatalf("SepExtentRefs enumerated %d refs on a segregated page", refs)
	}
	kids := 0
	children(l, cfg, seg, func(UnitID) { kids++ })
	if kids != 0 {
		t.Fatalf("Children walked %d pointers on a segregated page", kids)
	}
	if !bytes.Equal(seg, snap) {
		t.Fatal("a refused buffered API mutated the segregated page")
	}
	// A CLEAN foreign page — no poison, no extents, no shared key
	// prefix — so the splice bodies WOULD succeed on the shared byte
	// layout and the type operand is the one deciding reason each
	// refusal has.
	cseg := make([]byte, cfg.PageSize)
	if (BranchSegregated{}).Build(cfg, cseg, []Sep{
		{Key: []byte("a-key"), Ptr: 0x0102030405060708},
		{Key: []byte("z-key"), Ptr: 0x1112131415161718},
	}, 0x2122232425262728) != 2 {
		t.Fatal("segregated build")
	}
	cSnap := append([]byte(nil), cseg...)
	if insertSep(l, cfg, cseg, Sep{Key: []byte("q-key"), Ptr: 5}, nil) {
		t.Fatal("InsertSep accepted a clean segregated page")
	}
	if !bytes.Equal(cseg, cSnap) {
		t.Fatal("a refused splice mutated the clean segregated page")
	}
	// The control: the same separators on a buffered page enumerate
	// the extent ref and all three children.
	bp := make([]byte, cfg.PageSize)
	if l.Build(cfg, bp, seps, 0x2122232425262728) != 2 {
		t.Fatal("buffered build")
	}
	refs = 0
	sepExtentRefs(l, cfg, bp, func(KeyExtentRef) { refs++ })
	if refs != 1 {
		t.Fatalf("control SepExtentRefs enumerated %d refs, want 1", refs)
	}
	kids = 0
	children(l, cfg, bp, func(UnitID) { kids++ })
	if kids != 3 {
		t.Fatalf("control Children walked %d pointers, want 3", kids)
	}
	if n := remapSepExtents(l, cfg, bp, func(id UnitID) (UnitID, bool) { return id + 1, true }); n != 1 {
		t.Fatalf("control RemapSepExtents rewrote %d refs, want 1", n)
	}
}

// TestSepSpliceSidecarRefusalAndReinit pins the splice guards the
// spliced-drain test leaves open: a LINKED page refuses both splices
// with the link intact, and after a legal unlink-and-splice sequence
// the buffer window re-initializes at the post-splice geometry — a
// skipped re-init leaves stale run bookkeeping where the window
// moved.
func TestSepSpliceSidecarRefusalAndReinit(t *testing.T) {
	cfg := sidecarConfig(false)
	l := BranchBuffered{}
	page := newBufferedPage(t, cfg)
	side := newEmptySidecar(cfg)
	if !setSidecar(l, cfg, page, side, UnitID(0xD1D2D3D4D5D6D7D8)) {
		t.Fatal("link refused")
	}
	if insertSep(l, cfg, page, Sep{Key: []byte("q"), Ptr: 0x3132333435363738}, nil) {
		t.Fatal("InsertSep accepted a linked page")
	}
	if id, ok := sidecar(l, cfg, page); !ok || id != UnitID(0xD1D2D3D4D5D6D7D8) {
		t.Fatalf("link disturbed by refused splices: (%#x, %v)", id, ok)
	}
	if !l.ClearSidecar(cfg, page, side) {
		t.Fatal("unlink refused")
	}
	// Unlinked but undrained: the buffered message alone blocks both
	// splices and survives the refusals.
	if !appendMessage(l, cfg, page, Msg{Op: 1, Key: []byte("k-bbb"), Val: []byte("b")}) {
		t.Fatal("append refused")
	}
	if insertSep(l, cfg, page, Sep{Key: []byte("q"), Ptr: 0x3132333435363738}, nil) {
		t.Fatal("InsertSep accepted an undrained buffer")
	}
	if m, ok := bufferRead(l, cfg, page, []byte("k-bbb")); !ok || string(m.Val) != "b" {
		t.Fatalf("buffered message lost to a refused splice: (%q, %v)", m.Val, ok)
	}
	l.DrainBuffer(cfg, page, func(Msg) {})
	// A splice moves the window: stale run bookkeeping at the old
	// geometry would corrupt the count or the served bytes.
	if !insertSep(l, cfg, page, Sep{Key: []byte("q"), Ptr: 0x3132333435363738}, nil) {
		t.Fatal("InsertSep refused a drained unlinked page")
	}
	if n := bufferCount(l, cfg, page); n != 0 {
		t.Fatalf("buffer reports %d messages after a splice, want 0", n)
	}
	if !appendMessage(l, cfg, page, Msg{Op: 1, Key: []byte("k-ccc"), Val: []byte("c")}) {
		t.Fatal("append refused after insert splice")
	}
	if m, ok := bufferRead(l, cfg, page, []byte("k-ccc")); !ok || string(m.Val) != "c" {
		t.Fatalf("read after insert splice = (%q, %v)", m.Val, ok)
	}
	l.DrainBuffer(cfg, page, func(Msg) {})
	// A page with no room refuses the splice through the BODY: the
	// dense fixture's window cannot absorb another separator.
	wp := pageWithWindow(t, cfg, func(lo, hi, _ int) bool { return hi-lo < 12 })
	if wp == nil {
		t.Fatal("no dense page constructible")
	}
	wSnap := append([]byte(nil), wp...)
	if insertSep(l, cfg, wp, Sep{Key: []byte("k-x"), Ptr: 5}, nil) {
		t.Fatal("InsertSep accepted a page with no room")
	}
	if !bytes.Equal(wp, wSnap) {
		t.Fatal("the refused full-page splice mutated the page")
	}
}

// TestFenceDisarmsOnEveryReset pins REQ-format-buffer-fence's reset
// clause on the wire: the armed bit clears and the band lengths zero on
// every path that empties the buffer — ResetBuffer, and the test
// oracles' drains over the same reset. A stale armed fence after a
// drain is conservative for
// reads (the band only over-covers) which is exactly why nothing but
// the encoding can pin it.
func TestFenceDisarmsOnEveryReset(t *testing.T) {
	l := BranchBuffered{}
	assertDisarmed := func(t *testing.T, cfg *Config, page []byte, when string) {
		t.Helper()
		if page[1]&flagFenceArmed != 0 {
			t.Fatalf("%s: fence still armed", when)
		}
		fb := fenceOffOf(cfg, page)
		if page[fb] != 0 || page[fb+1] != 0 {
			t.Fatalf("%s: band lengths (%d, %d) not reset", when, page[fb], page[fb+1])
		}
		if n := bufferCount(l, cfg, page); n != 0 {
			t.Fatalf("%s: buffer holds %d messages", when, n)
		}
	}
	arm := func(t *testing.T, cfg *Config, page []byte) {
		t.Helper()
		if !appendMessage(l, cfg, page, Msg{Op: 1, Key: []byte("k-fence"), Val: []byte("v")}) {
			t.Fatal("append refused")
		}
		if page[1]&flagFenceArmed == 0 {
			t.Fatal("append did not arm the fence")
		}
	}

	t.Run("ResetBuffer", func(t *testing.T) {
		cfg := sidecarConfig(true)
		page := newBufferedPage(t, cfg)
		arm(t, cfg, page)
		resetBuffer(l, cfg, page)
		assertDisarmed(t, cfg, page, "after ResetBuffer")
	})
	t.Run("DrainBuffer", func(t *testing.T) {
		cfg := sidecarConfig(true)
		page := newBufferedPage(t, cfg)
		arm(t, cfg, page)
		drained := 0
		l.DrainBuffer(cfg, page, func(Msg) { drained++ })
		if drained != 1 {
			t.Fatalf("drained %d messages, want 1", drained)
		}
		assertDisarmed(t, cfg, page, "after DrainBuffer")
	})
	t.Run("DrainSpilled", func(t *testing.T) {
		cfg := sidecarConfig(true)
		page := newBufferedPage(t, cfg)
		side := newEmptySidecar(cfg)
		if !setSidecar(l, cfg, page, side, UnitID(0xA1)) {
			t.Fatal("SetSidecar refused")
		}
		// One message in each run, so the drain walks the merged path.
		if !runAppend(side, sidecarRunLo, cfg.contentEnd(), Msg{Op: 1, Key: []byte("k-aaa"), Val: []byte("s")}) {
			t.Fatal("sidecar append refused")
		}
		arm(t, cfg, page)
		drained := 0
		l.DrainSpilled(cfg, page, side, &Scratch{}, func(Msg) { drained++ })
		if drained != 2 {
			t.Fatalf("drained %d messages, want 2", drained)
		}
		assertDisarmed(t, cfg, page, "after DrainSpilled")
	})
}

// TestDrainSpilledNeverReadsPastARun pins the drain's exact sequence
// over pages whose free gaps — the bytes between a run's used
// content and its slot table — hold garbage: a drain that decoded
// one slot past a run's table meets them. On a zeroed gap the
// phantom slot decodes as offset 0 and message 0 comes out twice —
// the sequence check catches that; on the poisoned gap the phantom
// offset is out of bounds and the over-read crashes instead, the
// louder failure. Each run is made to exhaust first in turn.
func TestDrainSpilledNeverReadsPastARun(t *testing.T) {
	cfg := sidecarConfig(false)
	l := BranchBuffered{}
	dirtyGaps := func(t *testing.T, page, side []byte) {
		t.Helper()
		lo, hi, ok, _ := windowOf(cfg, page)
		if !ok {
			t.Fatal("no buffer window")
		}
		dirtyRunGap(page, lo, hi)
		dirtyRunGap(side, sidecarRunLo, cfg.contentEnd())
	}
	for _, tc := range []struct {
		name       string
		side, page []string
		want       []string
	}{
		{"sidecar exhausts first", []string{"k-aaa"}, []string{"k-mmm", "k-zzz"}, []string{"k-aaa", "k-mmm", "k-zzz"}},
		{"page exhausts first", []string{"k-mmm", "k-zzz"}, []string{"k-aaa"}, []string{"k-aaa", "k-mmm", "k-zzz"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			page := newBufferedPage(t, cfg)
			side := newEmptySidecar(cfg)
			if !setSidecar(l, cfg, page, side, 3) {
				t.Fatal("link refused")
			}
			sc := &Scratch{}
			// The sidecar's run arrives through a spill: its keys are
			// appended in-page, the spill on the page's first key moves
			// them to the sidecar and lands that key in the emptied
			// window, and the page's remaining keys append after it.
			for _, k := range tc.side {
				if !appendMessage(l, cfg, page, Msg{Op: 1, Key: []byte(k), Val: []byte("v")}) {
					t.Fatal("append refused")
				}
			}
			if !spillMessage(l, cfg, page, side, sc, Msg{Op: 1, Key: []byte(tc.page[0]), Val: []byte("v")}) {
				t.Fatal("spill refused")
			}
			for _, k := range tc.page[1:] {
				if !appendMessage(l, cfg, page, Msg{Op: 1, Key: []byte(k), Val: []byte("v")}) {
					t.Fatal("append refused")
				}
			}
			dirtyGaps(t, page, side)
			var got []string
			l.DrainSpilled(cfg, page, side, &Scratch{}, func(m Msg) { got = append(got, string(m.Key)) })
			if len(got) != len(tc.want) {
				t.Fatalf("drain yielded %v, want %v", got, tc.want)
			}
			for i := range tc.want {
				if got[i] != tc.want[i] {
					t.Fatalf("drain yielded %v, want %v", got, tc.want)
				}
			}
		})
	}
}

// TestFenceCarryingRequiresBufferedType: the exported fence flag reads
// only through the buffered type — a segregated page whose flags byte
// carries the bit is not fence-carrying; a fenced buffered page is.
func TestFenceCarryingRequiresBufferedType(t *testing.T) {
	cfg := testConfig(0)
	seg := make([]byte, cfg.PageSize)
	if (BranchSegregated{}).Build(cfg, seg, []Sep{{Key: []byte("m"), Ptr: 1}}, 7) != 1 {
		t.Fatal("segregated build")
	}
	seg[1] |= flagBufferFence
	if FenceCarrying(seg) {
		t.Fatal("a segregated page with the fence bit set reported fence-carrying")
	}
	fenced := testConfig(0)
	fenced.BufferFence = true
	if !FenceCarrying(newBufferedPage(t, fenced)) {
		t.Fatal("control: a fenced buffered page is not fence-carrying")
	}
	if FenceCarrying(newBufferedPage(t, cfg)) {
		t.Fatal("control: an unfenced buffered page reported fence-carrying")
	}
}

func TestArmSidecarLinkedWindowSplitAndRefusals(t *testing.T) {
	cfg := &Config{PageSize: 4096, GroupTarget: 16, BufferFence: true, SuffixWidth: 4, SpillDepth: 2}
	l := BranchBuffered{}
	seps := []Sep{{Key: []byte("m0000"), Ptr: 7}}

	// Compute exact unlinked and linked buffer windows on this branch shape.
	probe := make([]byte, cfg.PageSize)
	if l.Build(cfg, probe, seps, 3) != 1 {
		t.Fatal("probe build")
	}
	g, ok, err := bufWindow(cfg, probe)
	if !ok || err != nil {
		t.Fatalf("bufWindow: ok=%v err=%v", ok, err)
	}
	unlinkedMax := g.hi - 4 - 2 - g.lo
	linkedAvail := (g.hi - 8) - 4 - g.lo
	linkedMax := linkedAvail - 2

	// 1. Single message in [linkedMax+1 .. unlinkedMax] (shrink 0 and 7) refuses
	// with zero page/side mutation; shrink 8 (exact linkedMax) succeeds.
	for _, shrink := range []int{0, 7, 8} {
		page := make([]byte, cfg.PageSize)
		l.Build(cfg, page, seps, 3)
		key := []byte("k0001")
		valLen := (unlinkedMax - shrink) - 5 - len(key)
		if ok, err := l.AppendMessage(cfg, page, Msg{Op: 1, Key: key, Val: bytes.Repeat([]byte{'x'}, valLen)}); err != nil || !ok {
			t.Fatalf("shrink=%d initial append: ok=%v err=%v", shrink, ok, err)
		}
		side := make([]byte, cfg.PageSize)
		InitSidecar(cfg, side)
		pageBefore := slices.Clone(page)
		sideBefore := slices.Clone(side)
		sc := &Scratch{}
		armed, err := l.ArmSidecar(cfg, page, side, 42, sc, Msg{Op: 1, Key: []byte("n0002"), Val: []byte("v")})
		if err != nil {
			t.Fatalf("shrink=%d ArmSidecar err: %v", shrink, err)
		}
		want := shrink == 8
		if armed != want {
			t.Fatalf("shrink=%d ArmSidecar = %v, want %v", shrink, armed, want)
		}
		if !want {
			if !bytes.Equal(page, pageBefore) || !bytes.Equal(side, sideBefore) {
				t.Fatalf("shrink=%d refused ArmSidecar mutated page or side", shrink)
			}
		} else {
			sid, has, err := l.Sidecar(cfg, page)
			if err != nil || !has || sid != 42 {
				t.Fatalf("shrink=%d Sidecar = (%d, %v, %v)", shrink, sid, has, err)
			}
			if scCnt, _ := SidecarCount(cfg, side); scCnt != 1 {
				t.Fatalf("shrink=%d SidecarCount = %d, want 1", shrink, scCnt)
			}
			if inCnt, _ := l.BufferCount(cfg, page); inCnt != 1 {
				t.Fatalf("shrink=%d BufferCount = %d, want 1", shrink, inCnt)
			}
		}
	}

	// 1b. Trigger message m exceeding linkedMax by 1 byte (linkedMax+1) refuses unmutated,
	// AND a 2-message unlinked run [7B empty msg, (linkedMax+1) payload msg] (summing to
	// 7 + (linkedAvail+1) = linkedAvail+8 = exact unlinked window!) ALSO refuses unmutated
	// because msg[1] alone exceeds linkedMax even though k=1 fits linkedAvail!
	{
		page := make([]byte, cfg.PageSize)
		l.Build(cfg, page, seps, 3)
		_, _ = l.AppendMessage(cfg, page, Msg{Op: 1, Key: []byte("k0001"), Val: []byte("v")})
		side := make([]byte, cfg.PageSize)
		InitSidecar(cfg, side)
		pageBefore, sideBefore := slices.Clone(page), slices.Clone(side)
		oversizeTrig := Msg{Op: 1, Key: []byte("t0001"), Val: bytes.Repeat([]byte{'z'}, (linkedMax+1)-5-5)}
		if armed, err := l.ArmSidecar(cfg, page, side, 43, &Scratch{}, oversizeTrig); err != nil || armed {
			t.Fatalf("oversize trigger (linkedMax+1) ArmSidecar = (%v, %v), want (false, nil)", armed, err)
		}
		if !bytes.Equal(page, pageBefore) || !bytes.Equal(side, sideBefore) {
			t.Fatal("refused oversize trigger ArmSidecar mutated page or side")
		}

		page2 := make([]byte, cfg.PageSize)
		l.Build(cfg, page2, seps, 3)
		if ok, _ := l.AppendMessage(cfg, page2, Msg{Op: 2, Key: nil, Val: nil}); !ok {
			t.Fatal("append 7B msg0")
		}
		m1Oversize := Msg{Op: 1, Key: []byte("z0009"), Val: bytes.Repeat([]byte{'w'}, (linkedMax+1)-5-5)}
		if ok, _ := l.AppendMessage(cfg, page2, m1Oversize); !ok {
			t.Fatal("append (linkedMax+1) msg1 in unlinked window")
		}
		side2 := make([]byte, cfg.PageSize)
		InitSidecar(cfg, side2)
		p2Before, s2Before := slices.Clone(page2), slices.Clone(side2)
		bigTrig := Msg{Op: 1, Key: []byte("m0005"), Val: bytes.Repeat([]byte{'T'}, linkedMax-5-5)}
		if armed, err := l.ArmSidecar(cfg, page2, side2, 44, &Scratch{}, bigTrig); err != nil || armed {
			t.Fatalf("2-msg [7B, linkedMax+1] ArmSidecar = (%v, %v), want (false, nil)", armed, err)
		}
		if !bytes.Equal(page2, p2Before) || !bytes.Equal(side2, s2Before) {
			t.Fatal("refused 2-msg [7B, linkedMax+1] ArmSidecar mutated page or side")
		}
	}

	// 2. Multi-message window shrink (remCnt == 1 fitting alongside m, remCnt == 1
	// spilled by large m, and remCnt == 2 with two 7-byte empty messages at tail).
	for _, bigTrigger := range []bool{false, true} {
		// remCnt == 1: 2 messages filling unlinked window (avail + 8 bytes total).
		// With m0 = 30 B (28 payload + 2 slot), m1 = avail - 22 B, so small trig (17 B)
		// fits alongside m1 in avail (avail - 5 <= avail -> side=1, in=2), whereas
		// bigTrigger overflows avail and spills both m0 and m1 to side (side=2, in=1).
		page := make([]byte, cfg.PageSize)
		l.Build(cfg, page, seps, 3)
		m0 := Msg{Op: 1, Key: []byte("a0001"), Val: []byte("123456789012345678")} // 5+5+18 = 28 (+2 = 30)
		m1ValLen := (linkedAvail + 8) - 30 - 2 - 5 - 5
		m1 := Msg{Op: 1, Key: []byte("z0009"), Val: bytes.Repeat([]byte{'b'}, m1ValLen)}
		if ok, _ := l.AppendMessage(cfg, page, m0); !ok {
			t.Fatal("append m0")
		}
		if ok, _ := l.AppendMessage(cfg, page, m1); !ok {
			t.Fatal("append m1")
		}
		trigVal := []byte("small")
		if bigTrigger {
			trigVal = bytes.Repeat([]byte{'T'}, linkedMax-5-5)
		}
		// Alias trigger key slice into page when !bigTrigger to test staging safety.
		inM0, _ := l.BufferAt(cfg, page, 0)
		trig := Msg{Op: 1, Key: inM0.Key, Val: trigVal}
		if bigTrigger {
			trig.Key = []byte("m0005")
		}
		side := make([]byte, cfg.PageSize)
		InitSidecar(cfg, side)
		sc := &Scratch{}
		if ok, err := l.ArmSidecar(cfg, page, side, 77, sc, trig); err != nil || !ok {
			t.Fatalf("remCnt=1 big=%v ArmSidecar: ok=%v err=%v", bigTrigger, ok, err)
		}
		scCnt, _ := SidecarCount(cfg, side)
		inCnt, _ := l.BufferCount(cfg, page)
		if bigTrigger {
			if scCnt != 2 || inCnt != 1 {
				t.Fatalf("remCnt=1 big=true counts = (side=%d, in=%d), want (2, 1)", scCnt, inCnt)
			}
		} else {
			if scCnt != 1 || inCnt != 2 {
				t.Fatalf("remCnt=1 big=false counts = (side=%d, in=%d), want (1, 2)", scCnt, inCnt)
			}
		}
		merged, err := l.MergedRun(cfg, page, []ChainPage{{ID: 77, Buf: side}}, sc, nil)
		if err != nil || len(merged) != 3 {
			t.Fatalf("remCnt=1 big=%v MergedRun: len=%d err=%v", bigTrigger, len(merged), err)
		}

		// remCnt == 2 with small tail ([linkedAvail-6, 7B, 7B], all Key: nil arrival-stable):
		// k = 1, remCnt = 2, remBytes+4 = 14 <= avail -> small trigger fits (side=1, in=3)
		// and bigTrigger overflows into default (side=3, in=1).
		page3 := make([]byte, cfg.PageSize)
		l.Build(cfg, page3, seps, 3)
		m0EmptyVal := bytes.Repeat([]byte{'q'}, (linkedAvail-6)-2-5)
		if ok, _ := l.AppendMessage(cfg, page3, Msg{Op: 1, Key: nil, Val: m0EmptyVal}); !ok {
			t.Fatal("remCnt=2 append idx0")
		}
		if ok, _ := l.AppendMessage(cfg, page3, Msg{Op: 2, Key: nil, Val: nil}); !ok {
			t.Fatal("remCnt=2 append idx1")
		}
		if ok, _ := l.AppendMessage(cfg, page3, Msg{Op: 2, Key: nil, Val: nil}); !ok {
			t.Fatal("remCnt=2 append idx2")
		}
		side3 := make([]byte, cfg.PageSize)
		InitSidecar(cfg, side3)
		trig3 := Msg{Op: 1, Key: []byte("b0002"), Val: trigVal}
		if ok, err := l.ArmSidecar(cfg, page3, side3, 88, sc, trig3); err != nil || !ok {
			t.Fatalf("remCnt=2 big=%v ArmSidecar: ok=%v err=%v", bigTrigger, ok, err)
		}
		scCnt3, _ := SidecarCount(cfg, side3)
		inCnt3, _ := l.BufferCount(cfg, page3)
		if bigTrigger {
			if scCnt3 != 3 || inCnt3 != 1 {
				t.Fatalf("remCnt=2 big=true counts = (side=%d, in=%d), want (3, 1)", scCnt3, inCnt3)
			}
		} else {
			if scCnt3 != 1 || inCnt3 != 3 {
				t.Fatalf("remCnt=2 big=false counts = (side=%d, in=%d), want (1, 3)", scCnt3, inCnt3)
			}
		}

		// remCnt == 2 with large middle ([7B, linkedAvail-6, 7B], all Key: nil arrival-stable):
		// k = 1, remCnt = 2, remBytes+4 = linkedAvail+1 > avail! Under small trigger,
		// idx0+idx1 spill to sidecar and idx2+trig stay in-page (arm 3 -> side=2, in=2).
		page4 := make([]byte, cfg.PageSize)
		l.Build(cfg, page4, seps, 3)
		if ok, _ := l.AppendMessage(cfg, page4, Msg{Op: 2, Key: nil, Val: nil}); !ok {
			t.Fatal("arm3 append idx0")
		}
		if ok, _ := l.AppendMessage(cfg, page4, Msg{Op: 1, Key: nil, Val: m0EmptyVal}); !ok {
			t.Fatal("arm3 append idx1")
		}
		if ok, _ := l.AppendMessage(cfg, page4, Msg{Op: 2, Key: nil, Val: nil}); !ok {
			t.Fatal("arm3 append idx2")
		}
		side4 := make([]byte, cfg.PageSize)
		InitSidecar(cfg, side4)
		if ok, err := l.ArmSidecar(cfg, page4, side4, 89, sc, trig3); err != nil || !ok {
			t.Fatalf("arm3 big=%v ArmSidecar: ok=%v err=%v", bigTrigger, ok, err)
		}
		scCnt4, _ := SidecarCount(cfg, side4)
		inCnt4, _ := l.BufferCount(cfg, page4)
		if bigTrigger {
			if scCnt4 != 3 || inCnt4 != 1 {
				t.Fatalf("arm3 big=true counts = (side=%d, in=%d), want (3, 1)", scCnt4, inCnt4)
			}
		} else {
			if scCnt4 != 2 || inCnt4 != 2 {
				t.Fatalf("arm3 big=false counts = (side=%d, in=%d), want (2, 2)", scCnt4, inCnt4)
			}
		}
		merged4, err := l.MergedRun(cfg, page4, []ChainPage{{ID: 89, Buf: side4}}, sc, nil)
		if err != nil || len(merged4) != 4 || len(merged4[1].Val) != len(m0EmptyVal) || string(merged4[3].Key) != "b0002" {
			t.Fatalf("arm3 big=%v MergedRun mismatch: len=%d err=%v", bigTrigger, len(merged4), err)
		}
	}

	// 3. Negative controls: empty in-page buffer, already-linked branch,
	// non-empty sidecar, and sidecar carrying non-zero Next.
	sc := &Scratch{}
	emptyBranch := make([]byte, cfg.PageSize)
	l.Build(cfg, emptyBranch, seps, 3)
	cleanSide := make([]byte, cfg.PageSize)
	InitSidecar(cfg, cleanSide)
	if ok, err := l.ArmSidecar(cfg, emptyBranch, cleanSide, 9, sc, Msg{Op: 1, Key: []byte("k")}); err != nil || ok {
		t.Fatalf("empty branch ArmSidecar = (%v, %v), want (false, nil)", ok, err)
	}
	fullBranch := make([]byte, cfg.PageSize)
	l.Build(cfg, fullBranch, seps, 3)
	_, _ = l.AppendMessage(cfg, fullBranch, Msg{Op: 1, Key: []byte("k"), Val: []byte("v")})
	linkedSide := make([]byte, cfg.PageSize)
	InitSidecar(cfg, linkedSide)
	SetSidecarNext(linkedSide, 5)
	if ok, err := l.ArmSidecar(cfg, fullBranch, linkedSide, 9, sc, Msg{Op: 1, Key: []byte("k2")}); err != nil || ok {
		t.Fatalf("non-zero SidecarNext ArmSidecar = (%v, %v), want (false, nil)", ok, err)
	}
}

// The node tier's mutating drains and the sidecar unlink are test
// oracles: the tree drains through read-only collection plus
// ResetBuffer (its delivery splices separators into the page
// mid-drain, which an in-place drain cannot survive, and a committed
// sidecar is never rewritten), so these have no production caller.
// They read back a page's buffer — merged with a depth-1 sidecar's
// through the production merged run, the one the tree reads — and
// empty the runs for the next round.

// DrainBuffer yields every buffered message in key order, arrival-stable
// within a key, then empties the buffer and resets the fence. With a
// sidecar linked it is a no-op: draining the newer in-page run alone
// would apply writes below out of order against the older sidecar run —
// DrainSpilled is the only legal drain then.
func (l BranchBuffered) DrainBuffer(c *Config, page []byte, sink func(Msg)) {
	if !owns(page, l.Type()) || linked(page) {
		return
	}
	lo, hi, ok, _ := windowOf(c, page)
	if !ok {
		return
	}
	cnt := runCount(page, hi)
	for i := 0; i < cnt; i++ {
		m, ok := runAt(page, lo, hi, i)
		if !ok {
			panic("oracle drain: message outside its run")
		}
		sink(m)
	}
	initBuffer(c, page)
}

// DrainSpilled yields both runs merged in key order — the sidecar's
// entries first on equal keys (they are strictly older), arrival-stable
// overall — then empties both and resets the fence. The sink receives
// views into the two pages and must not write either while the
// drain runs. The merge is the tree's own: MergedRun over the
// one-page chain. The sidecar stays linked and its chain is depth 1
// (the oracle refuses chains — the tree tier drains them);
// ClearSidecar unlinks it.
func (l BranchBuffered) DrainSpilled(c *Config, page []byte, side []byte, sc *Scratch, sink func(Msg)) {
	if !owns(page, l.Type()) || !linked(page) {
		return
	}
	_, sideHi, ok, _ := sidecarRun(c, side)
	if !ok {
		return
	}
	if SidecarNext(side) != 0 {
		// Chain-blind by construction: draining through this API at
		// depth >= 2 would silently lose the tail.
		return
	}
	if _, _, ok, _ := windowOf(c, page); !ok {
		return
	}
	// At depth 1 (len(chain) == 1), MergedRun performs a single two-run
	// merge directly into dst without touching sc.mergedBuf, so sc.merged
	// serves as the warm caller-owned destination buffer with zero globals.
	chain := [1]ChainPage{{Buf: side}}
	sc.merged = mergedRun(l, c, page, chain[:], sc, sc.merged[:0])
	for _, m := range sc.merged {
		sink(m)
	}
	runReset(side, sideHi)
	initBuffer(c, page)
}

// ClearSidecar unlinks the sidecar. Both runs must be empty (drained);
// the caller owns retiring the sidecar page.
func (l BranchBuffered) ClearSidecar(c *Config, page []byte, side []byte) bool {
	if !owns(page, l.Type()) || !linked(page) {
		return false
	}
	if SidecarNext(side) != 0 {
		return false // chain-blind: unlinking the head would orphan the tail
	}
	if bufferCount(l, c, page) != 0 || sidecarCount(c, side) != 0 {
		return false
	}
	page[1] &^= flagBufferSidecar
	initBuffer(c, page)
	return true
}
