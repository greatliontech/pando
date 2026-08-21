package node

import (
	"bytes"
	"sort"
	"testing"
)

// msgStream derives a deterministic message stream from a corpus: keys
// with alternating op bytes and short values (buffered messages are
// small writes; the gap is a scarce region).
func msgStream(n int) []Msg {
	c := dnsCorpus(n)
	msgs := make([]Msg, 0, len(c.Entries))
	for i, e := range c.Entries {
		msgs = append(msgs, Msg{Op: byte(1 + i%2), Key: e.Key, Val: e.Val[:min(12, len(e.Val))]})
	}
	return msgs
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
		seps = append(seps, Sep{Key: bytes.Clone(keys[i]), Ptr: PageID(len(seps) + 1)})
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
			if _, ok := l.BufferRead(cfg, page, msgs[0].Key); ok {
				t.Fatal("hit on empty buffer")
			}
			var model []Msg
			newest := map[string]Msg{}
			add := func(m Msg) bool {
				if !l.AppendMessage(cfg, page, m) {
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
			if got := l.BufferCount(cfg, page); got != len(model) {
				t.Fatalf("count %d, appended %d", got, len(model))
			}
			for k, want := range newest {
				got, ok := l.BufferRead(cfg, page, []byte(k))
				if !ok {
					t.Fatalf("miss on buffered key %x", k)
				}
				if got.Op != want.Op || !bytes.Equal(got.Val, want.Val) {
					t.Fatalf("key %x: stale message", k)
				}
			}
			for i := 0; i < len(model); i += 7 {
				probe := append(bytes.Clone(model[i].Key), 0x01)
				if _, dup := newest[string(probe)]; dup {
					continue
				}
				if _, ok := l.BufferRead(cfg, page, probe); ok {
					t.Fatalf("hit on absent key %x", probe)
				}
			}
			if _, ok := l.BufferRead(cfg, page, []byte{0x00}); ok {
				t.Fatal("hit below every key")
			}
			if _, ok := l.BufferRead(cfg, page, bytes.Repeat([]byte{0xff}, 30)); ok {
				t.Fatal("hit above every key")
			}
			var drained []Msg
			l.DrainBuffer(cfg, page, func(m Msg) {
				drained = append(drained, Msg{Op: m.Op, Key: bytes.Clone(m.Key), Val: bytes.Clone(m.Val)})
			})
			if len(drained) != len(model) {
				t.Fatalf("drained %d, appended %d", len(drained), len(model))
			}
			want := append([]Msg(nil), model...)
			sort.SliceStable(want, func(i, j int) bool { return bytes.Compare(want[i].Key, want[j].Key) < 0 })
			for i := range want {
				if want[i].Op != drained[i].Op || !bytes.Equal(drained[i].Key, want[i].Key) || !bytes.Equal(drained[i].Val, want[i].Val) {
					t.Fatalf("drain order/content mismatch at %d", i)
				}
			}
			if l.BufferCount(cfg, page) != 0 {
				t.Fatal("buffer not empty after drain")
			}
			if _, ok := l.BufferRead(cfg, page, model[0].Key); ok {
				t.Fatal("hit after drain")
			}
			if !l.AppendMessage(cfg, page, model[0]) {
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
			seg.Build(cfg, plain, seps, 0x0fff)
			page := make([]byte, cfg.PageSize)
			buf.Build(cfg, page, seps, 0x0fff)
			for _, m := range msgs[:200] {
				if !buf.AppendMessage(cfg, page, m) {
					break
				}
			}
			for i := 0; i < len(msgs); i += 13 {
				k := msgs[i].Key
				if buf.Descend(cfg, page, k, nil) != seg.Descend(cfg, plain, k, nil) {
					t.Fatalf("%s/s%d: descend diverges from plain page for %x", cfgName(cfg), load, k)
				}
			}
			// Byte-identity outside the buffer's maximal legal region
			// [DataEnd, ptrBase): the type and flags bytes legitimately
			// differ, nothing else below the region may.
			n := pageCount(page)
			p := pagePrefix(page)
			lo := pageDataEnd(page)
			hi := cfg.contentEnd() - p - 8*n
			if !bytes.Equal(page[2:lo], plain[2:lo]) {
				t.Fatalf("%s/s%d: bytes below the buffer region differ from plain", cfgName(cfg), load)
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
	seg := BranchSegregated{}
	buf := BranchBuffered{}
	// Largest fitting count of 24-byte 0xAA separators — the brim-full
	// page with the tightest gap this geometry produces.
	var seps []Sep
	var plain []byte
	baseCfg := testConfig(0)
	count := 135
	for ; count > 0; count-- {
		seps = seps[:0]
		for i := 0; i < count; i++ {
			k := bytes.Repeat([]byte{0xAA}, 24)
			k[0], k[1] = byte(i/10), byte('0'+i%10)
			seps = append(seps, Sep{Key: k, Ptr: PageID(i + 1)})
		}
		plain = make([]byte, baseCfg.PageSize)
		if seg.Build(baseCfg, plain, seps, 1) == count {
			break
		}
	}
	n := pageCount(plain)
	p := pagePrefix(plain)
	gap := (baseCfg.contentEnd() - p - 8*n) - pageDataEnd(plain)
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
			_, _, ok := bufWindow(cfg, page)
			if appended := buf.AppendMessage(cfg, page, m); !ok && appended {
				t.Fatal("append succeeded into a window that cannot exist")
			}
			buf.BufferRead(cfg, page, m.Key)
			if cfg.BufferFence {
				if ok {
					t.Fatalf("fenced window reported ok with gap %d", gap)
				}
				buf.DrainBuffer(cfg, page, func(Msg) {})
				if buf.BufferCount(cfg, page) != 0 {
					t.Fatal("phantom buffered messages")
				}
				// No buffer state at all: everything but type and flags
				// matches the plain build byte for byte.
				if !bytes.Equal(page[2:], plain[2:]) {
					t.Fatal("fenced bookkeeping stomped page bytes")
				}
				return
			}
			// Unfenced: the tiny window is legal; whatever happened, the
			// 0xAA bytes outside [DataEnd, ptrBase) must be untouched and
			// descend must match the plain page.
			lo := pageDataEnd(page)
			if !bytes.Equal(page[2:lo], plain[2:lo]) {
				t.Fatal("bytes below the buffer window differ from plain")
			}
			ptrBase := cfg.contentEnd() - p - 8*n
			if !bytes.Equal(page[ptrBase:], plain[ptrBase:]) {
				t.Fatal("bytes above the buffer window differ from plain")
			}
			for i := 0; i < len(seps); i += 7 {
				if buf.Descend(cfg, page, seps[i].Key, nil) != seg.Descend(baseCfg, plain, seps[i].Key, nil) {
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
				if !l.AppendMessage(cfg, page, m) {
					t.Fatal("seed append failed")
				}
			}
			extra := Sep{Key: append(bytes.Clone(seps[0].Key), 0x01), Ptr: 999}
			if l.InsertSep(cfg, page, extra, nil) {
				t.Fatal("separator insert accepted with a non-empty buffer")
			}
			if _, ok := l.DeleteSep(cfg, page, seps[1].Key, nil); ok {
				t.Fatal("separator delete accepted with a non-empty buffer")
			}
			l.DrainBuffer(cfg, page, func(Msg) {})
			if !l.InsertSep(cfg, page, extra, nil) {
				t.Fatal("separator insert failed after drain")
			}
			if _, ok := l.DeleteSep(cfg, page, seps[1].Key, nil); !ok {
				t.Fatal("separator delete failed after drain")
			}
			// The re-initialized buffer at the new geometry works.
			if !l.AppendMessage(cfg, page, msgs[0]) {
				t.Fatal("append after splice failed")
			}
			got, ok := l.BufferRead(cfg, page, msgs[0].Key)
			if !ok || !bytes.Equal(got.Val, msgs[0].Val) {
				t.Fatal("buffered read after splice wrong")
			}
			if got := l.Descend(cfg, page, extra.Key, nil); got != 999 {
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
	if !l.AppendMessage(cfg, page, m) {
		t.Fatal("append failed")
	}
	lo, hi, ok := bufWindow(cfg, page)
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
}

// FuzzBufferOps drives append/read/drain/link/spill cycles against a
// two-run model: inRun mirrors the in-page run, sideRun the sidecar
// (kept in drain order — merging side-first-on-ties equals a stable
// key-sort of side-then-in concatenation).
func FuzzBufferOps(f *testing.F) {
	f.Add([]byte{0x01, 0x42, 0x03, 0x80, 0x11, 0x22, 0xf0})
	f.Add([]byte{0xff, 0x00, 0xaa, 0x55, 0x10, 0x20, 0x30})
	f.Add([]byte{0x04, 0x01, 0x01, 0x05, 0x40, 0x09, 0x05, 0x41, 0x09, 0x03, 0x00, 0x00})
	f.Fuzz(func(t *testing.T, data []byte) {
		l := BranchBuffered{}
		for _, cfg := range bufferedConfigs() {
			page := make([]byte, cfg.PageSize)
			seps := []Sep{{Key: []byte{0x20}, Ptr: 1}, {Key: []byte{0x60}, Ptr: 2}}
			l.Build(cfg, page, seps, 9)
			var side []byte
			var sc Scratch
			linked := false
			var inRun, sideRun []Msg
			mergeModel := func() []Msg {
				all := append(append([]Msg(nil), sideRun...), inRun...)
				sort.SliceStable(all, func(i, j int) bool { return bytes.Compare(all[i].Key, all[j].Key) < 0 })
				return all
			}
			checkDrain := func(drained, want []Msg) {
				if len(drained) != len(want) {
					t.Fatalf("drained %d, model %d", len(drained), len(want))
				}
				for i := range want {
					if want[i].Op != drained[i].Op || !bytes.Equal(want[i].Key, drained[i].Key) || !bytes.Equal(want[i].Val, drained[i].Val) {
						t.Fatalf("drain mismatch at %d", i)
					}
				}
			}
			for i := 0; i+2 < len(data); i += 3 {
				op, a, v := data[i], data[i+1], data[i+2]
				switch op % 6 {
				case 0, 1:
					m := Msg{Op: op, Key: []byte{a & 0x7f, v}, Val: bytes.Repeat([]byte{v}, int(a%17))}
					if l.AppendMessage(cfg, page, m) {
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
					got, ok := l.BufferRead(cfg, page, key)
					if !ok && linked {
						got, ok = SidecarRead(cfg, side, key)
					}
					if ok != (want != nil) {
						t.Fatalf("read(%x) presence %v, model %v", key, ok, want != nil)
					}
					if ok && (got.Op != want.Op || !bytes.Equal(got.Val, want.Val)) {
						t.Fatalf("read(%x) wrong message", key)
					}
				case 3:
					var drained []Msg
					collect := func(m Msg) {
						drained = append(drained, Msg{Op: m.Op, Key: bytes.Clone(m.Key), Val: bytes.Clone(m.Val)})
					}
					if linked {
						l.DrainSpilled(cfg, page, side, collect)
						checkDrain(drained, mergeModel())
						sideRun = sideRun[:0]
					} else {
						l.DrainBuffer(cfg, page, collect)
						checkDrain(drained, mergeModel())
					}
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
						if l.SetSidecar(cfg, page, side, 0x51de) {
							if len(inRun) != 0 {
								t.Fatal("SetSidecar accepted with modeled messages")
							}
							linked = true
							sideRun = sideRun[:0]
						}
					}
				case 5:
					m := Msg{Op: op, Key: []byte{a & 0x7f, v}, Val: bytes.Repeat([]byte{v}, int(a%17))}
					if l.AppendMessage(cfg, page, m) {
						inRun = append(inRun, m)
					} else if linked && l.SpillMessage(cfg, page, side, &sc, m) {
						sideRun = mergeModel()
						inRun = append(inRun[:0], m)
					}
				}
			}
			wantIn := len(inRun)
			if got := l.BufferCount(cfg, page); got != wantIn {
				t.Fatalf("in-page count %d, model %d", got, wantIn)
			}
			if linked {
				if got := SidecarCount(cfg, side); got != len(sideRun) {
					t.Fatalf("sidecar count %d, model %d", got, len(sideRun))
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
	for _, load := range []int{20, 60, 120} {
		seps := fixtureSeps(msgs, load)
		for _, cfg := range bufferedConfigs() {
			plain := make([]byte, cfg.PageSize)
			if seg.Build(cfg, plain, seps, 0x0fff) != len(seps) {
				t.Fatalf("s%d: plain build refused", load)
			}
			page := make([]byte, cfg.PageSize)
			if buf.Build(cfg, page, seps, 0x0fff) != len(seps) {
				t.Fatalf("s%d: buffered build refused", load)
			}
			// Live buffer state: in-page messages, then a sidecar spill.
			appended := 0
			for _, m := range msgs[:150] {
				if !buf.AppendMessage(cfg, page, m) {
					break
				}
				appended++
			}
			side := make([]byte, cfg.PageSize)
			if appended > 0 {
				if buf.SetSidecar(cfg, page, side, 0x77) {
					buf.SpillMessage(cfg, page, side, &Scratch{}, msgs[appended%len(msgs)])
				}
			}
			// DescendIdx and Ptr0 agree for probes around every separator.
			if buf.Ptr0(cfg, page) != seg.Ptr0(cfg, plain) {
				t.Fatalf("%s/s%d: Ptr0 diverges", cfgName(cfg), load)
			}
			for i := 0; i < len(msgs); i += 7 {
				k := msgs[i].Key
				bi, bc := buf.DescendIdx(cfg, page, k, nil)
				si, sc := seg.DescendIdx(cfg, plain, k, nil)
				if bi != si || bc != sc {
					t.Fatalf("%s/s%d: DescendIdx diverges for %x: (%d,%d) vs (%d,%d)",
						cfgName(cfg), load, k, bi, bc, si, sc)
				}
			}
			// DecodeAll walks identical separator sequences.
			var got, want []Sep
			var kb1, kb2 []byte
			buf.DecodeAll(cfg, page, &kb1, func(s Sep) {
				got = append(got, Sep{Key: bytes.Clone(s.Key), Ptr: s.Ptr})
			})
			seg.DecodeAll(cfg, plain, &kb2, func(s Sep) {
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
			before := buf.BufferCount(cfg, page)
			buf.SetChild(cfg, page, -1, 0xABCD)
			seg.SetChild(cfg, plain, -1, 0xABCD)
			buf.SetChild(cfg, page, len(seps)/2, 0xBEEF)
			seg.SetChild(cfg, plain, len(seps)/2, 0xBEEF)
			if buf.Ptr0(cfg, page) != 0xABCD || seg.Ptr0(cfg, plain) != 0xABCD {
				t.Fatalf("%s/s%d: SetChild(-1) diverges", cfgName(cfg), load)
			}
			k := seps[len(seps)/2].Key
			if bc := buf.Descend(cfg, page, k, nil); bc != 0xBEEF || bc != seg.Descend(cfg, plain, k, nil) {
				t.Fatalf("%s/s%d: SetChild(mid) diverges", cfgName(cfg), load)
			}
			if buf.BufferCount(cfg, page) != before {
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

// TestChainBlindAPIsRefuseChains pins the depth-1-only contract of the
// node-tier drain surface: with a two-page chain linked, DrainSpilled
// sinks nothing (draining through it would silently lose the tail)
// and ClearSidecar refuses (unlinking the head would orphan the
// tail). The tree tier owns chain drains.
func TestChainBlindAPIsRefuseChains(t *testing.T) {
	cfg := &Config{PageSize: 4096, GroupTarget: 16, SpillDepth: 2}
	l := BranchBuffered{}
	page := make([]byte, cfg.PageSize)
	if l.Build(cfg, page, []Sep{{Key: []byte("m"), Ptr: 7}}, 3) != 1 {
		t.Fatal("branch build")
	}
	head := make([]byte, cfg.PageSize)
	InitSidecar(cfg, head)
	tail := make([]byte, cfg.PageSize)
	InitSidecar(cfg, tail)
	if !l.SetSidecar(cfg, page, head, 42) {
		t.Fatal("arming failed")
	}
	if !SetSidecarNext(head, 43) {
		t.Fatal("chain link refused")
	}
	// A real message in the in-page run makes the drain assertion
	// discriminating: over an empty buffer, sank == 0 holds with or
	// without the guard.
	if !l.AppendMessage(cfg, page, Msg{Op: 1, Key: []byte("k-aaa"), Val: []byte("v")}) {
		t.Fatal("append refused")
	}
	sank := 0
	l.DrainSpilled(cfg, page, head, func(Msg) { sank++ })
	if sank != 0 {
		t.Fatalf("DrainSpilled sank %d messages through a chained head", sank)
	}
	// Depth 1 (link cleared): the drain sinks the message — the guard
	// is the chain, not the API — and empties both runs.
	if !SetSidecarNext(head, 0) {
		t.Fatal("link clear refused")
	}
	l.DrainSpilled(cfg, page, head, func(Msg) { sank++ })
	if sank != 1 {
		t.Fatalf("depth-1 DrainSpilled sank %d messages, want 1", sank)
	}
	// Re-link over the now-empty runs so the ClearSidecar refusal can
	// refuse for ONE reason only (a resident message would explain it
	// too, leaving the chain guard unenforced).
	if !SetSidecarNext(head, 43) {
		t.Fatal("re-link refused")
	}
	if l.ClearSidecar(cfg, page, head) {
		t.Fatal("ClearSidecar accepted a chained head — the tail would orphan")
	}
	if !SetSidecarNext(head, 0) {
		t.Fatal("link clear refused")
	}
	if !l.ClearSidecar(cfg, page, head) {
		t.Fatal("ClearSidecar refused a depth-1 sidecar")
	}
}
