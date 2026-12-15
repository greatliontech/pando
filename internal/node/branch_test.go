package node

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"slices"
	"sort"
	"strings"
	"testing"
)

// sepCorpus is a named set of sorted minimized separators plus the full
// key population that routes through them — the descend workload.
type sepCorpus struct {
	Name string
	Seps []Sep
	Keys [][]byte
}

func segbHeapBase(c *Config, n int) int { return branchStart(c) + head4Size*n + 2*(n+1) }

// minSeparator returns the shortest key s with left < s <= right: right's
// prefix one byte past the divergence point. Real branches store these,
// and their shortness is what makes per-cell overhead dominate.
func minSeparator(left, right []byte) []byte {
	l := 0
	n := min(len(left), len(right))
	for l < n && left[l] == right[l] {
		l++
	}
	return bytes.Clone(right[:min(l+1, len(right))])
}

// sepCorpora derives separator sets from the key corpora: every
// stride-th adjacent key pair contributes the separator a leaf split at
// that boundary would push up. The population is sized so separators
// saturate a page.
func sepCorpora() []sepCorpus {
	const stride = 40
	big := []Corpus{dnsCorpus(26000), hlcCorpus(26000), randomCorpus(26000)}
	var out []sepCorpus
	for _, c := range big {
		sc := sepCorpus{Name: c.Name}
		for i := stride; i < len(c.Entries); i += stride {
			sc.Seps = append(sc.Seps, Sep{
				Key: minSeparator(c.Entries[i-1].Key, c.Entries[i].Key),
				Ptr: UnitID(0x1000 + i),
			})
		}
		for _, e := range c.Entries {
			sc.Keys = append(sc.Keys, e.Key)
		}
		out = append(out, sc)
	}
	return out
}

func branchLayouts() []branch {
	return []branch{BranchPlain{}, BranchSegregated{}}
}

func branchName(b branch) string {
	switch b.(type) {
	case BranchPlain:
		return "plain"
	case BranchBuffered:
		return "segbuf"
	case BranchSegregated:
		return "segb"
	}
	return "?"
}

// sepOracle returns the expected child for key over the fitted separators.
func sepOracle(seps []Sep, p0 UnitID, key []byte) UnitID {
	idx := sort.Search(len(seps), func(i int) bool {
		return bytes.Compare(seps[i].Key, key) > 0
	})
	if idx == 0 {
		return p0
	}
	return seps[idx-1].Ptr
}

// TestBranchDescend pins both layouts against the oracle for: every
// corpus key (the real routing workload), every stored separator
// (equality edges), and synthetic probes below, between, and above the
// separator range.
func TestBranchDescend(t *testing.T) {
	const p0 = UnitID(0x0fff)
	for _, b := range branchLayouts() {
		for _, c := range sepCorpora() {
			cfg := testConfig(0)
			t.Run(branchName(b)+"/"+c.Name, func(t *testing.T) {
				page := make([]byte, cfg.PageSize)
				n := b.Build(cfg, page, c.Seps, p0)
				if n < 8 {
					t.Fatalf("only %d separators fit", n)
				}
				if page[0] != b.Type() {
					t.Fatalf("page type byte %#x, want %#x", page[0], b.Type())
				}
				fitted := c.Seps[:n]
				for _, k := range c.Keys {
					want := sepOracle(fitted, p0, k)
					if got := descend(b, cfg, page, k, nil); got != want {
						t.Fatalf("key %x: got %#x want %#x", k, got, want)
					}
				}
				for i, s := range fitted {
					if got := descend(b, cfg, page, s.Key, nil); got != s.Ptr {
						t.Fatalf("separator %d self-route: got %#x want %#x", i, got, s.Ptr)
					}
					m := bytes.Clone(s.Key)
					m[len(m)-1] ^= 0x77
					want := sepOracle(fitted, p0, m)
					if got := descend(b, cfg, page, m, nil); got != want {
						t.Fatalf("mutated separator %d: got %#x want %#x", i, got, want)
					}
					pre := s.Key[:len(s.Key)-1]
					want = sepOracle(fitted, p0, pre)
					if got := descend(b, cfg, page, pre, nil); got != want {
						t.Fatalf("prefix of separator %d: got %#x want %#x", i, got, want)
					}
					suf := append(bytes.Clone(s.Key), 0x01)
					want = sepOracle(fitted, p0, suf)
					if got := descend(b, cfg, page, suf, nil); got != want {
						t.Fatalf("suffixed separator %d: got %#x want %#x", i, got, want)
					}
				}
				if got := descend(b, cfg, page, []byte{}, nil); got != p0 {
					t.Fatalf("empty key: got %#x want ptr0", got)
				}
				if got := descend(b, cfg, page, bytes.Repeat([]byte{0xff}, 64), nil); got != fitted[n-1].Ptr {
					t.Fatalf("max key: got %#x want last child", got)
				}
			})
		}
	}
}

// TestBranchSplice drives shuffled separator inserts into a page built
// short of its fit against a model, verifying after every op that the
// page routes a probe set exactly like the model, that self-routing
// holds for every resident separator, and that a refused insert — no
// fit, or a key outside the segregated page's established prefix —
// leaves the page untouched.
func TestBranchSplice(t *testing.T) {
	const p0 = UnitID(0x0fff)
	prefixGates := 0
	for _, b := range branchLayouts() {
		for _, c := range sepCorpora() {
			cfg := testConfig(0)
			t.Run(branchName(b)+"/"+c.Name, func(t *testing.T) {
				var half, pool []Sep
				for i, s := range c.Seps {
					if i%2 == 1 {
						half = append(half, s)
					} else {
						pool = append(pool, s)
					}
				}
				page := make([]byte, cfg.PageSize)
				n := b.Build(cfg, page, half, p0)
				if n < 16 {
					t.Fatalf("only %d separators fit", n)
				}
				maxKey := half[n-1].Key
				pool = slices.DeleteFunc(slices.Clone(pool), func(s Sep) bool {
					return bytes.Compare(s.Key, maxKey) > 0
				})
				pr := rnd(19)
				pr.Shuffle(len(pool), func(i, j int) { pool[i], pool[j] = pool[j], pool[i] })
				// Slack: build six short of the fit so the first inserts land.
				page = make([]byte, cfg.PageSize)
				if b.Build(cfg, page, half[:n-6], p0) != n-6 {
					t.Fatal("slack build failed")
				}
				model := slices.Clone(half[:n-6])
				verifyBranch(t, cfg, b, page, model, p0, c.Keys, -1)
				// The prefix gate, on the page with room: a key outside
				// the established prefix is refused byte-untouched. Byte
				// 0 flipped puts the key outside the prefix every
				// resident shares; the appended byte keeps its suffix
				// off every stored one (checked — a resident equal to
				// the first key plus 0x00 would collide), so without the
				// gate the splice would accept it.
				if p := pagePrefix(page); p > 0 {
					prefixGates++
					k := append(bytes.Clone(model[0].Key), 0x00)
					k[0] ^= 0x80
					for _, m := range model {
						if bytes.Equal(m.Key[p:], k[p:]) {
							t.Fatalf("test premise broken: suffix %x resident", k[p:])
						}
					}
					snap := bytes.Clone(page)
					if insertSep(b, cfg, page, Sep{Key: k, Ptr: 0x5151}, nil) {
						t.Fatalf("insert of a key outside the page prefix accepted: %x", k)
					}
					if !bytes.Equal(page, snap) {
						t.Fatal("the prefix-gate refusal mutated the page")
					}
				}

				for op := 0; op < 400 && len(pool) > 0; op++ {
					s := pool[0]
					pool = pool[1:]
					if insertSep(b, cfg, page, s, nil) {
						i, _ := slices.BinarySearchFunc(model, s, func(a, x Sep) int {
							return bytes.Compare(a.Key, x.Key)
						})
						model = slices.Insert(model, i, s)
					} else {
						// Legal refusal: no fit, or a key outside the
						// established prefix (these corpora's pools hold
						// none). The page must be untouched.
						verifyBranch(t, cfg, b, page, model, p0, c.Keys, op)
					}
					verifyBranch(t, cfg, b, page, model, p0, c.Keys, op)
				}
			})
		}
	}
	if prefixGates == 0 {
		t.Fatal("no corpus established a page prefix: the prefix gate went unexercised")
	}
}

func verifyBranch(t *testing.T, cfg *Config, b branch, page []byte, model []Sep, p0 UnitID, probes [][]byte, op int) {
	t.Helper()
	if pageCount(page) != len(model) {
		t.Fatalf("op %d: page count %d, model %d", op, pageCount(page), len(model))
	}
	for i, s := range model {
		if got := descend(b, cfg, page, s.Key, nil); got != s.Ptr {
			t.Fatalf("op %d: separator %d self-route: got %#x want %#x", op, i, got, s.Ptr)
		}
	}
	for i := 0; i < len(probes); i += 97 {
		k := probes[i]
		want := sepOracle(model, p0, k)
		if got := descend(b, cfg, page, k, nil); got != want {
			t.Fatalf("op %d: key %x: got %#x want %#x", op, k, got, want)
		}
	}
	auditBranch(t, cfg, b, page, len(model), op)
}

// auditBranch recomputes structural invariants from independent walks —
// DataEnd and region bookkeeping must be read by something or mutations
// to them are vacuously green.
func auditBranch(t *testing.T, cfg *Config, b branch, page []byte, want int, op int) {
	t.Helper()
	bs := branchStart(cfg)
	ce := cfg.contentEnd()
	n := pageCount(page)
	if n != want {
		t.Fatalf("op %d: count %d want %d", op, n, want)
	}
	de := pageDataEnd(page)
	p := pagePrefix(page)
	switch b.(type) {
	case BranchPlain:
		if de != bs+plainDirEntry*n {
			t.Fatalf("op %d: plain DataEnd %d want %d", op, de, bs+plainDirEntry*n)
		}
		top, minOff, cellSum := cellTop(page), ce, 0
		for i := 0; i < n; i++ {
			if o := int(le.Uint16(page[bs+plainDirEntry*i:])); o < minOff {
				minOff = o
			}
			cellSum += int(le.Uint16(page[bs+plainDirEntry*i+2:])) + 8
		}
		if n > 0 && top != minOff {
			t.Fatalf("op %d: cellTop %d, min cell offset %d", op, top, minOff)
		}
		// Backward packing: cells fill [top, contentEnd) with no gaps.
		if n > 0 && cellSum != ce-top {
			t.Fatalf("op %d: cell bytes sum %d, region [top, ce) is %d — interior gap", op, cellSum, ce-top)
		}
		if n == 0 && top != 0 {
			t.Fatalf("op %d: empty plain branch CellTop %d, want 0 by convention", op, top)
		}
	case BranchSegregated:
		dirBase := segbDirBase(cfg, n)
		hb := segbHeapBase(cfg, n)
		sentinel := int(le.Uint16(page[dirBase+2*n:]))
		if de != hb+sentinel {
			t.Fatalf("op %d: seg DataEnd %d want heapBase %d + sentinel %d", op, de, hb, sentinel)
		}
		prev := -1
		for i := 0; i <= n; i++ {
			o := int(le.Uint16(page[dirBase+2*i:]))
			if o < prev {
				t.Fatalf("op %d: directory offsets not monotone at %d: %d < %d", op, i, o, prev)
			}
			prev = o
		}
		for i := 0; i < n; i++ {
			off := int(le.Uint16(page[dirBase+2*i:]))
			end := int(le.Uint16(page[dirBase+2*(i+1):]))
			if got, want := getHead4At(page[bs:], i), head4(page[hb+off:hb+end]); got != want {
				t.Fatalf("op %d: SepHeads[%d] = %#08x, want %#08x", op, i, got, want)
			}
		}
		if de > ce-p-8*n {
			t.Fatalf("op %d: heap end %d overlaps ptr array %d", op, de, ce-p-8*n)
		}
	}
}

// TestBranchEmptyAndSingle pins the fresh-branch edges: an empty build
// routes everything to ptr0; the first and second inserts route.
func TestBranchEmptyAndSingle(t *testing.T) {
	for _, b := range branchLayouts() {
		cfg := testConfig(0)
		t.Run(branchName(b), func(t *testing.T) {
			page := make([]byte, cfg.PageSize)
			if n := b.Build(cfg, page, nil, 7); n != 0 {
				t.Fatalf("empty build consumed %d", n)
			}
			if got := descend(b, cfg, page, []byte("anything"), nil); got != 7 {
				t.Fatalf("empty branch routed to %#x, want ptr0", got)
			}
			if !insertSep(b, cfg, page, Sep{Key: []byte("mm"), Ptr: 11}, nil) {
				t.Fatal("insert into empty branch failed")
			}
			if got := descend(b, cfg, page, []byte("zz"), nil); got != 11 {
				t.Fatalf("routed to %#x, want 11", got)
			}
			if got := descend(b, cfg, page, []byte("aa"), nil); got != 7 {
				t.Fatalf("routed to %#x, want ptr0", got)
			}
			if !insertSep(b, cfg, page, Sep{Key: []byte("qq"), Ptr: 13}, nil) {
				t.Fatal("second insert failed")
			}
			if got := descend(b, cfg, page, []byte("qq"), nil); got != 13 {
				t.Fatalf("routed to %#x, want 13", got)
			}
		})
	}
}

// TestBranchEmptyCellTop64K: the plain branch at the 64 KiB/no-checksum
// geometry — CellTop would be 65536 on an empty page; the 0 convention
// must hold through build-empty and the first insert.
func TestBranchEmptyCellTop64K(t *testing.T) {
	cfg := &Config{PageSize: 65536, GroupTarget: 6, Checksums: false}
	b := BranchPlain{}
	page := make([]byte, cfg.PageSize)
	if n := b.Build(cfg, page, nil, 5); n != 0 {
		t.Fatalf("empty build consumed %d", n)
	}
	if cellTop(page) != 0 {
		t.Fatalf("empty build CellTop %d, want 0", cellTop(page))
	}
	if !insertSep(b, cfg, page, Sep{Key: []byte("kk"), Ptr: 3}, nil) {
		t.Fatal("insert into empty 64K branch failed")
	}
	if got := descend(b, cfg, page, []byte("kk"), nil); got != 3 {
		t.Fatalf("routed to %#x, want 3", got)
	}
}

// TestBranchSpliceRefusesUnbuiltPage: splice on a zeroed, never-Built
// page is refused, never fabricated — a distinct input class from the
// other-layout pages TestBranchLayoutForeignSweep drives (which
// subsumed this test's old cross-layout arms with strictly stronger
// assertions than they carried).
func TestBranchSpliceRefusesUnbuiltPage(t *testing.T) {
	cfg := testConfig(0)
	zero := make([]byte, cfg.PageSize)
	for _, b := range branchLayouts() {
		if insertSep(b, cfg, bytes.Clone(zero), Sep{Key: []byte("k"), Ptr: 1}, nil) {
			t.Fatalf("%s: insert into zeroed page fabricated a page", branchName(b))
		}
	}
}

// TestBranchGoldenEncoding pins the wire forms field by field per the
// file-format spec's branch requirements.
func TestBranchGoldenEncoding(t *testing.T) {
	cfg := &Config{PageSize: 4096, GroupTarget: 6, Checksums: true}
	seps := []Sep{
		{Key: []byte("shared-aa"), Ptr: 0x1111},
		{Key: []byte("shared-mm"), Ptr: 0x2222},
		{Key: []byte("shared-zz"), Ptr: 0x3333},
	}

	t.Run("plain", func(t *testing.T) {
		b := BranchPlain{}
		page := make([]byte, cfg.PageSize)
		if n := b.Build(cfg, page, seps, 0xabcd); n != 3 {
			t.Fatalf("built %d", n)
		}
		if page[0] != PageBranchPlain {
			t.Fatalf("type byte %#x", page[0])
		}
		if ptr0(cfg, page) != 0xabcd {
			t.Fatalf("ptr0 = %#x", ptr0(cfg, page))
		}
		bs := branchStart(cfg)
		// Directory record 0: offset + KeyLen of "shared-aa".
		off := int(le.Uint16(page[bs:]))
		kl := int(le.Uint16(page[bs+2:]))
		if kl != 9 || string(page[off:off+kl]) != "shared-aa" {
			t.Fatalf("record 0: off %d kl %d key %q", off, kl, page[off:off+kl])
		}
		// Cell: full separator bytes then the 8-byte child pointer.
		if got := UnitID(le.Uint64(page[off+kl:])); got != 0x1111 {
			t.Fatalf("cell 0 pointer %#x", got)
		}
		if pagePrefix(page) != 0 {
			t.Fatalf("plain branch stores no prefix, header says %d", pagePrefix(page))
		}
	})

	t.Run("segregated", func(t *testing.T) {
		b := BranchSegregated{}
		page := make([]byte, cfg.PageSize)
		if n := b.Build(cfg, page, seps, 0xabcd); n != 3 {
			t.Fatalf("built %d", n)
		}
		if page[0] != PageBranchSegBase {
			t.Fatalf("type byte %#x", page[0])
		}
		ce := cfg.contentEnd()
		p := pagePrefix(page)
		if p != 7 { // "shared-"
			t.Fatalf("prefix length %d, want 7", p)
		}
		if string(page[ce-p:ce]) != "shared-" {
			t.Fatalf("prefix bytes %q", page[ce-p:ce])
		}
		bs := branchStart(cfg)
		// Contiguous 4-byte post-prefix SepHeads immediately after child 0.
		wantHeads := []uint32{head4([]byte("aa")), head4([]byte("mm")), head4([]byte("zz"))}
		for i, w := range wantHeads {
			if got := getHead4At(page[bs:], i); got != w {
				t.Fatalf("SepHeads[%d] = %#08x, want %#08x", i, got, w)
			}
		}
		// Heap-relative directory with sentinel directly after SepHeads: offsets 0,2,4 then 6.
		dirBase := segbDirBase(cfg, 3)
		wantOffs := []int{0, 2, 4, 6}
		for i, w := range wantOffs {
			if got := int(le.Uint16(page[dirBase+2*i:])); got != w {
				t.Fatalf("dir slot %d = %d, want %d", i, got, w)
			}
		}
		// Suffix heap packed in key order after the directory.
		hb := segbHeapBase(cfg, 3)
		if string(page[hb:hb+6]) != "aammzz" {
			t.Fatalf("heap = %q", page[hb:hb+6])
		}
		// Pointer array below the prefix: 3 children then prefix.
		ptrBase := ce - p - 8*3
		for i, w := range []UnitID{0x1111, 0x2222, 0x3333} {
			if got := UnitID(le.Uint64(page[ptrBase+8*i:])); got != w {
				t.Fatalf("ptr %d = %#x, want %#x", i, got, w)
			}
		}
	})
}

// FuzzBranchSplice drives the plain and segregated layouts through an
// op stream of inserts and routing probes against a model of
// separators: every probe op checks one key's routing mid-stream, and
// the end of the stream checks every resident key and a probe set.
func FuzzBranchSplice(f *testing.F) {
	f.Add([]byte{0x02, 0x41, 0x11, 0x03, 0x42, 0x22})
	f.Add([]byte{0x2a, 0x55, 0x01, 0x10, 0x20, 0x30, 0x40, 0x50, 0x60})
	// The large-node grammar: a leading byte with bit 7 set selects a
	// 64 KiB page and long keys, so splices drive the segregated heap
	// to its offset-domain bound (REQ-format-segregated-heap-bound).
	big := []byte{0x80}
	for i := 0; i < 90; i++ {
		big = append(big, 0x00, byte(i), byte(i*7))
	}
	f.Add(big)
	f.Fuzz(func(t *testing.T, data []byte) {
		const p0 = UnitID(0x0fff)
		cfg, tail := testConfig(0), 0
		if len(data) > 0 && data[0]&0x80 != 0 {
			cfg = &Config{PageSize: 65536, GroupTarget: 16, Checksums: true}
			tail, data = 600, data[1:]
		}
		for _, b := range branchLayouts() {
			page := make([]byte, cfg.PageSize)
			b.Build(cfg, page, nil, p0)
			var model []Sep
			for i := 0; i+2 < len(data); i += 3 {
				op, a, v := data[i], data[i+1], data[i+2]
				key := append([]byte{a & 0x1f, v & 0x3f}, bytes.Repeat([]byte{v}, tail)...)
				idx, exact := slices.BinarySearchFunc(model, Sep{Key: key}, func(x, y Sep) int {
					return bytes.Compare(x.Key, y.Key)
				})
				switch {
				case op&1 == 0:
					if exact {
						continue
					}
					s := Sep{Key: key, Ptr: UnitID(0x100 + int(a)<<8 + int(v))}
					if insertSep(b, cfg, page, s, nil) {
						model = slices.Insert(model, idx, s)
					}
				default:
					if got, want := descend(b, cfg, page, key, nil), sepOracle(model, p0, key); got != want {
						t.Fatalf("%s: probe %x routes to %#x, want %#x", branchName(b), key, got, want)
					}
				}
			}
			if pageCount(page) != len(model) {
				t.Fatalf("%s: count %d, model %d", branchName(b), pageCount(page), len(model))
			}
			for _, s := range model {
				if got := descend(b, cfg, page, s.Key, nil); got != s.Ptr {
					t.Fatalf("%s: separator %x routes to %#x, want %#x", branchName(b), s.Key, got, s.Ptr)
				}
			}
			// Probe between-keys routing against the oracle.
			for a := byte(0); a < 0x20; a += 3 {
				k := []byte{a, 0x21}
				want := sepOracle(model, p0, k)
				if got := descend(b, cfg, page, k, nil); got != want {
					t.Fatalf("%s: probe %x: got %#x want %#x", branchName(b), k, got, want)
				}
			}
		}
	})
}

// TestSegregatedHeapBoundAt64K: a segregated (and buffered) branch
// directory record spends bit 15 on the overflow marker, so its heap
// offsets have a 15-bit domain; at a 64 KiB node, separators whose
// suffixes would carry the heap past 32 KiB must stop the build there,
// and every separator the page holds must route exactly as the model
// does — a heap offset aliasing the marker would read a plain
// separator as an overflow form from 32 KiB too low.
func TestSegregatedHeapBoundAt64K(t *testing.T) {
	const p0 = UnitID(0x0fff)
	cfg := &Config{PageSize: 65536, GroupTarget: 16, Checksums: true}
	// Two corpora: long suffixes that run the heap far past the bound,
	// and 256-byte spans with no shared prefix, whose heap lands on
	// 32 KiB exactly at the 128th separator — the boundary where the
	// sentinel alone would carry bit 15.
	var long, edge []Sep
	for i := 0; i < 400; i++ {
		long = append(long, Sep{
			Key: []byte(fmt.Sprintf("%03d/%s", i, strings.Repeat("x", 250))),
			Ptr: UnitID(0x1000 + i),
		})
	}
	for i := 0; i < 160; i++ {
		edge = append(edge, Sep{
			Key: append([]byte{byte(0x20 + i)}, bytes.Repeat([]byte{'e'}, 255)...),
			Ptr: UnitID(0x1000 + i),
		})
	}
	for _, b := range []branch{BranchSegregated{}, BranchBuffered{}} {
		for _, corpus := range []struct {
			name string
			seps []Sep
		}{{"long", long}, {"edge", edge}} {
			seps := corpus.seps
			t.Run(branchName(b)+"/"+corpus.name, func(t *testing.T) {
				page := make([]byte, cfg.PageSize)
				n := b.Build(cfg, page, seps, p0)
				if n < 64 {
					t.Fatalf("only %d separators fit", n)
				}
				if end := le.Uint16(page[segbPageDirBase(cfg, page)+2*n:]); end&ovfMark != 0 {
					t.Fatalf("heap end %d reaches the marker bit", end)
				}
				fitted := seps[:n]
				for i, s := range fitted {
					if got := descend(b, cfg, page, s.Key, nil); got != s.Ptr {
						t.Fatalf("separator %d self-route: got %#x want %#x", i, got, s.Ptr)
					}
					m := bytes.Clone(s.Key)
					m[len(m)-1] ^= 0x77
					if got, want := descend(b, cfg, page, m, nil), sepOracle(fitted, p0, m); got != want {
						t.Fatalf("mutated separator %d: got %#x want %#x", i, got, want)
					}
				}
				// The splice honors the same bound: inserting past a full
				// heap refuses rather than aliasing.
				for i := n; i < len(seps); i++ {
					if insertSep(b, cfg, page, seps[i], nil) {
						dirBase := segbPageDirBase(cfg, page)
						if cnt := pageCount(page); le.Uint16(page[dirBase+2*cnt:])&ovfMark != 0 {
							t.Fatalf("splice of separator %d carried the heap end to %d", i, le.Uint16(page[dirBase+2*cnt:]))
						}
					}
				}
			})
		}
	}
}

// TestBranchOverflowMarkerGolden pins the overflow separator's wire
// form in both branch layouts against literal bytes: bit 15 of the
// directory record marks it, the resident bytes cover the separator
// from the page prefix's end to T, and the 12-byte key-extent
// reference (ExtPage u64, TotalLen u32) follows them — between the
// resident bytes and the child pointer in the plain branch, as the
// trailing 12 bytes of the entry's heap span in the segregated branch.
func TestBranchOverflowMarkerGolden(t *testing.T) {
	cfg := testConfig(0)
	cfg.InlineT = 64
	tt := cfg.inlineT()
	long := bytes.Repeat([]byte{0x42}, tt+30)
	ref := KeyExtentRef{Page: UnitID(0x0123456789ab), Len: uint32(len(long))}
	seps := []Sep{
		{Key: []byte("aaa"), Ptr: 0x1fff},
		{Key: long, Ptr: 0x2fff, KeyExt: &ref},
	}
	wantRef := func(t *testing.T, b []byte) {
		t.Helper()
		if got := UnitID(le.Uint64(b)); got != ref.Page {
			t.Fatalf("ExtPage = %#x, want %#x", got, ref.Page)
		}
		if got := le.Uint32(b[8:]); got != ref.Len {
			t.Fatalf("TotalLen = %d, want %d", got, ref.Len)
		}
	}

	t.Run("plain", func(t *testing.T) {
		page := make([]byte, cfg.PageSize)
		if n := (BranchPlain{}).Build(cfg, page, seps, 0xabcd); n != 2 {
			t.Fatalf("built %d", n)
		}
		bs := branchStart(cfg)
		// Record 1: offset then KeyLen with bit 15 set; the plain
		// branch stores no prefix, so the resident bytes are key[0:T].
		off := int(le.Uint16(page[bs+4:]))
		raw := le.Uint16(page[bs+6:])
		if raw&0x8000 == 0 {
			t.Fatalf("KeyLen %#x: overflow bit 15 clear", raw)
		}
		if kl := int(raw &^ 0x8000); kl != tt {
			t.Fatalf("resident length %d, want T=%d", kl, tt)
		}
		if !bytes.Equal(page[off:off+tt], long[:tt]) {
			t.Fatal("resident bytes differ from key[0:T]")
		}
		wantRef(t, page[off+tt:])
		if got := UnitID(le.Uint64(page[off+tt+12:])); got != 0x2fff {
			t.Fatalf("child pointer after the reference = %#x", got)
		}
		if raw0 := le.Uint16(page[bs+2:]); raw0&0x8000 != 0 {
			t.Fatalf("inline separator's KeyLen %#x carries the overflow bit", raw0)
		}
	})

	t.Run("segregated", func(t *testing.T) {
		page := make([]byte, cfg.PageSize)
		if n := (BranchSegregated{}).Build(cfg, page, seps, 0xabcd); n != 2 {
			t.Fatalf("built %d", n)
		}
		dirBase := segbDirBase(cfg, 2)
		p := pagePrefix(page)
		hb := segbHeapBase(cfg, 2)
		raw := le.Uint16(page[dirBase+2:])
		if raw&0x8000 == 0 {
			t.Fatalf("offset %#x: overflow bit 15 clear", raw)
		}
		off := int(raw &^ 0x8000)
		end := int(le.Uint16(page[dirBase+4:]) &^ 0x8000) // the sentinel
		span := page[hb+off : hb+end]
		// The resident bytes cover prefix-end..T; the reference is the
		// span's trailing 12 bytes, excluded from resident arithmetic.
		res := tt - p
		if len(span) != res+12 {
			t.Fatalf("heap span %d bytes, want %d resident + 12", len(span), res)
		}
		if !bytes.Equal(span[:res], long[p:tt]) {
			t.Fatal("resident bytes differ from key[prefix:T]")
		}
		wantRef(t, span[res:])
		if raw0 := le.Uint16(page[dirBase:]); raw0&0x8000 != 0 {
			t.Fatalf("inline separator's offset %#x carries the overflow bit", raw0)
		}
	})

	t.Run("segregated-with-prefix", func(t *testing.T) {
		// A shared page prefix: the resident bytes run from the
		// prefix's end to T, so the heap span shrinks by the prefix.
		pre := []byte("shared-")
		longP := append(bytes.Clone(pre), long[len(pre):]...)
		refP := KeyExtentRef{Page: 0x4242, Len: uint32(len(longP))}
		ps := []Sep{
			{Key: append(bytes.Clone(pre), "aaa"...), Ptr: 0x1fff},
			{Key: longP, Ptr: 0x2fff, KeyExt: &refP},
		}
		page := make([]byte, cfg.PageSize)
		if n := (BranchSegregated{}).Build(cfg, page, ps, 0xabcd); n != 2 {
			t.Fatalf("built %d", n)
		}
		p := pagePrefix(page)
		if p != len(pre) {
			t.Fatalf("page prefix %d, want %d", p, len(pre))
		}
		dirBase := segbDirBase(cfg, 2)
		hb := segbHeapBase(cfg, 2)
		off := int(le.Uint16(page[dirBase+2:]) &^ 0x8000)
		end := int(le.Uint16(page[dirBase+4:]) &^ 0x8000)
		span := page[hb+off : hb+end]
		res := tt - p
		if len(span) != res+12 {
			t.Fatalf("heap span %d bytes, want %d resident + 12", len(span), res)
		}
		if !bytes.Equal(span[:res], longP[p:tt]) {
			t.Fatal("resident bytes differ from key[prefix:T]")
		}
		if got := UnitID(le.Uint64(span[res:])); got != refP.Page {
			t.Fatalf("ExtPage = %#x, want %#x", got, refP.Page)
		}
		if got := le.Uint32(span[res+8:]); got != refP.Len {
			t.Fatalf("TotalLen = %d, want %d", got, refP.Len)
		}
		// Overflow prefix cap: two overflow separators sharing >= T bytes must
		// cap PrefixLen at T - 4 so at least 4 resident bytes survive for head4.
		ovf1 := append(bytes.Repeat([]byte{'Q'}, tt), 'a', '1')
		ovf2 := append(bytes.Repeat([]byte{'Q'}, tt), 'a', '2')
		r1 := KeyExtentRef{Page: 0x5151, Len: uint32(len(ovf1))}
		r2 := KeyExtentRef{Page: 0x5252, Len: uint32(len(ovf2))}
		page2 := make([]byte, cfg.PageSize)
		if n := (BranchSegregated{}).Build(cfg, page2, []Sep{
			{Key: ovf1, Ptr: 0x11, KeyExt: &r1},
			{Key: ovf2, Ptr: 0x22, KeyExt: &r2},
		}, 0x01); n != 2 {
			t.Fatalf("ovf cap build = %d, want 2", n)
		}
		if gotP := pagePrefix(page2); gotP != tt-head4Size {
			t.Fatalf("ovf cap prefix = %d, want %d", gotP, tt-head4Size)
		}
		if err := (BranchSegregated{}).Validate(cfg, page2); err != nil {
			t.Fatalf("ovf cap Validate: %v", err)
		}
	})
}

// segbRefFits is the test's own reading of the segregated layout's
// capacity for a front fill: the fill's prefix (its ends' common
// prefix, clamped to the resident length when an overflow separator
// is in), every span under it, the directory with its sentinel, the
// pointer array and the prefix within the content, and the heap
// within its offsets' domain (REQ-format-segregated-branch,
// REQ-format-segregated-heap-bound).
func segbRefFits(c *Config, ps []Sep) bool {
	k := len(ps)
	p := 0
	if k >= 2 {
		p = lcp(ps[0].Key, ps[k-1].Key)
	}
	heap := 0
	ovfCap := max(0, c.inlineT()-head4Size)
	for _, s := range ps {
		if s.KeyExt != nil {
			p = min(p, min(ovfCap, max(0, min(len(s.Key), c.inlineT())-head4Size)))
		}
	}
	for _, s := range ps {
		if s.KeyExt != nil {
			heap += min(len(s.Key), c.inlineT()) - p + keyExtSize
		} else {
			heap += len(s.Key) - p
		}
	}
	return branchStart(c)+head4Size*k+2*(k+1)+heap+8*k+p <= c.contentEnd() && heap <= segbHeapMax
}

// TestSegregatedBuildFillIsLargest pins Build's contract for all
// sorted separator sets the generator reaches: the count it returns is
// a fill that fits by the layout's own arithmetic, one more does not,
// and the page decodes back exactly that fill. The sets carry prefix
// groups that break at the front, in the middle and at the end, and
// overflow separators whose residents clamp the prefix.
func TestSegregatedBuildFillIsLargest(t *testing.T) {
	cfg := testConfig(0)
	l := BranchSegregated{}
	rng := rand.New(rand.NewPCG(0xB0A7, 0x5E9B))
	page := make([]byte, cfg.PageSize)
	for set := 0; set < 400; set++ {
		var ps []Sep
		groups := 1 + rng.IntN(4)
		// Every fourth set is tiny — one to three separators — under a
		// prefix past the inline threshold, so the fills that store no
		// prefix and the clamp on a two-separator fill are reached.
		tiny := set%4 == 0
		if tiny {
			groups = 1
		}
		for g := 0; g < groups; g++ {
			prefix := make([]byte, rng.IntN(120))
			if tiny {
				prefix = make([]byte, cfg.inlineT()+1+rng.IntN(40))
			}
			for i := range prefix {
				prefix[i] = byte('a' + rng.IntN(3))
			}
			members := 1 + rng.IntN(120)
			if tiny {
				members = 1 + rng.IntN(3)
			}
			for i := 0; i < members; i++ {
				suffix := make([]byte, 1+rng.IntN(80))
				for j := range suffix {
					suffix[j] = byte(rng.IntN(256))
				}
				key := append(bytes.Clone(prefix), suffix...)
				s := Sep{Key: key, Ptr: UnitID(1 + len(ps))}
				if len(key) > cfg.inlineT() && rng.IntN(2) == 0 {
					s.KeyExt = &KeyExtentRef{Page: 0x1000 + UnitID(len(ps)), Len: uint32(len(key))}
				}
				ps = append(ps, s)
			}
		}
		sort.Slice(ps, func(i, j int) bool { return bytes.Compare(ps[i].Key, ps[j].Key) < 0 })
		uniq := ps[:0]
		for i, s := range ps {
			if i == 0 || !bytes.Equal(s.Key, ps[i-1].Key) {
				uniq = append(uniq, s)
			}
		}
		ps = uniq
		for i := range ps {
			ps[i].Ptr = UnitID(1 + i)
		}
		k := l.Build(cfg, page, ps, 7)
		if k > len(ps) {
			t.Fatalf("set %d: built %d of %d", set, k, len(ps))
		}
		if k > 0 && !segbRefFits(cfg, ps[:k]) {
			t.Fatalf("set %d: the built fill of %d does not fit by the layout's arithmetic", set, k)
		}
		if k < len(ps) && segbRefFits(cfg, ps[:k+1]) {
			t.Fatalf("set %d: a fill of %d fits by the layout's arithmetic, Build stopped at %d (of %d)", set, k+1, k, len(ps))
		}
		if got := pageCount(page); got != k {
			t.Fatalf("set %d: page holds %d, Build returned %d", set, got, k)
		}
		i := 0
		var kb []byte
		decodeSeps(l, cfg, page, &kb, func(s Sep) {
			want := ps[i]
			wantKey := want.Key
			if want.KeyExt != nil {
				wantKey = want.Key[:min(len(want.Key), cfg.inlineT())]
			}
			if !bytes.Equal(s.Key, wantKey) || s.Ptr != want.Ptr || (s.KeyExt != nil) != (want.KeyExt != nil) || (s.KeyExt != nil && *s.KeyExt != *want.KeyExt) {
				t.Fatalf("set %d: separator %d decodes as %q/%d/%v, want %q/%d/%v", set, i, s.Key, s.Ptr, s.KeyExt, wantKey, want.Ptr, want.KeyExt)
			}
			i++
		})
		if i != k {
			t.Fatalf("set %d: decoded %d separators, built %d", set, i, k)
		}
	}
}
