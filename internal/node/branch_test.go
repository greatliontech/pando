package node

import (
	"bytes"
	"fmt"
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
					if got := b.Descend(cfg, page, k, nil); got != want {
						t.Fatalf("key %x: got %#x want %#x", k, got, want)
					}
				}
				for i, s := range fitted {
					if got := b.Descend(cfg, page, s.Key, nil); got != s.Ptr {
						t.Fatalf("separator %d self-route: got %#x want %#x", i, got, s.Ptr)
					}
					m := bytes.Clone(s.Key)
					m[len(m)-1] ^= 0x77
					want := sepOracle(fitted, p0, m)
					if got := b.Descend(cfg, page, m, nil); got != want {
						t.Fatalf("mutated separator %d: got %#x want %#x", i, got, want)
					}
					pre := s.Key[:len(s.Key)-1]
					want = sepOracle(fitted, p0, pre)
					if got := b.Descend(cfg, page, pre, nil); got != want {
						t.Fatalf("prefix of separator %d: got %#x want %#x", i, got, want)
					}
					suf := append(bytes.Clone(s.Key), 0x01)
					want = sepOracle(fitted, p0, suf)
					if got := b.Descend(cfg, page, suf, nil); got != want {
						t.Fatalf("suffixed separator %d: got %#x want %#x", i, got, want)
					}
				}
				if got := b.Descend(cfg, page, []byte{}, nil); got != p0 {
					t.Fatalf("empty key: got %#x want ptr0", got)
				}
				if got := b.Descend(cfg, page, bytes.Repeat([]byte{0xff}, 64), nil); got != fitted[n-1].Ptr {
					t.Fatalf("max key: got %#x want last child", got)
				}
			})
		}
	}
}

// TestBranchSplice drives random separator delete/insert sequences
// against a model, verifying after every op that the page routes a probe
// set exactly like the model and that self-routing holds for every
// resident separator.
func TestBranchSplice(t *testing.T) {
	const p0 = UnitID(0x0fff)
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
				model := slices.Clone(half[:n])
				maxKey := model[len(model)-1].Key
				pool = slices.DeleteFunc(slices.Clone(pool), func(s Sep) bool {
					return bytes.Compare(s.Key, maxKey) > 0
				})
				pr := rnd(19)
				pr.Shuffle(len(pool), func(i, j int) { pool[i], pool[j] = pool[j], pool[i] })
				// Slack: delete last entries — phase-neutral on a full page.
				for i := 0; i < 6; i++ {
					v := model[len(model)-1]
					if _, ok := b.DeleteSep(cfg, page, v.Key, nil); !ok {
						t.Fatalf("slack delete failed: %x", v.Key)
					}
					model = model[:len(model)-1]
				}
				verifyBranch(t, cfg, b, page, model, p0, c.Keys, -1)

				r := rnd(43)
				for op := 0; op < 400; op++ {
					if r.IntN(2) == 0 && len(model) > 16 {
						i := r.IntN(len(model))
						k := model[i].Key
						if _, ok := b.DeleteSep(cfg, page, k, nil); !ok {
							t.Fatalf("op %d: delete of resident separator failed: %x", op, k)
						}
						model = slices.Delete(model, i, i+1)
					} else if len(pool) > 0 {
						s := pool[0]
						pool = pool[1:]
						if b.InsertSep(cfg, page, s, nil) {
							i, _ := slices.BinarySearchFunc(model, s, func(a, x Sep) int {
								return bytes.Compare(a.Key, x.Key)
							})
							model = slices.Insert(model, i, s)
						} else {
							// Legal refusal: no fit, or (segregated) a key
							// outside the established page prefix. The page
							// must be untouched.
							verifyBranch(t, cfg, b, page, model, p0, c.Keys, op)
						}
					}
					verifyBranch(t, cfg, b, page, model, p0, c.Keys, op)
				}
			})
		}
	}
}

func verifyBranch(t *testing.T, cfg *Config, b branch, page []byte, model []Sep, p0 UnitID, probes [][]byte, op int) {
	t.Helper()
	if pageCount(page) != len(model) {
		t.Fatalf("op %d: page count %d, model %d", op, pageCount(page), len(model))
	}
	for i, s := range model {
		if got := b.Descend(cfg, page, s.Key, nil); got != s.Ptr {
			t.Fatalf("op %d: separator %d self-route: got %#x want %#x", op, i, got, s.Ptr)
		}
	}
	for i := 0; i < len(probes); i += 97 {
		k := probes[i]
		want := sepOracle(model, p0, k)
		if got := b.Descend(cfg, page, k, nil); got != want {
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
		hb := segbHeapBase(cfg, n)
		sentinel := int(le.Uint16(page[bs+2*n:]))
		if de != hb+sentinel {
			t.Fatalf("op %d: seg DataEnd %d want heapBase %d + sentinel %d", op, de, hb, sentinel)
		}
		prev := -1
		for i := 0; i <= n; i++ {
			o := int(le.Uint16(page[bs+2*i:]))
			if o < prev {
				t.Fatalf("op %d: directory offsets not monotone at %d: %d < %d", op, i, o, prev)
			}
			prev = o
		}
		if de > ce-p-8*n {
			t.Fatalf("op %d: heap end %d overlaps ptr array %d", op, de, ce-p-8*n)
		}
	}
}

// TestBranchEmptyAndSingle pins the fresh-branch edges: an empty build
// routes everything to ptr0; splice down to zero and back up works.
func TestBranchEmptyAndSingle(t *testing.T) {
	for _, b := range branchLayouts() {
		cfg := testConfig(0)
		t.Run(branchName(b), func(t *testing.T) {
			page := make([]byte, cfg.PageSize)
			if n := b.Build(cfg, page, nil, 7); n != 0 {
				t.Fatalf("empty build consumed %d", n)
			}
			if got := b.Descend(cfg, page, []byte("anything"), nil); got != 7 {
				t.Fatalf("empty branch routed to %#x, want ptr0", got)
			}
			if !b.InsertSep(cfg, page, Sep{Key: []byte("mm"), Ptr: 11}, nil) {
				t.Fatal("insert into empty branch failed")
			}
			if got := b.Descend(cfg, page, []byte("zz"), nil); got != 11 {
				t.Fatalf("routed to %#x, want 11", got)
			}
			if got := b.Descend(cfg, page, []byte("aa"), nil); got != 7 {
				t.Fatalf("routed to %#x, want ptr0", got)
			}
			if _, ok := b.DeleteSep(cfg, page, []byte("mm"), nil); !ok {
				t.Fatal("delete failed")
			}
			if pageCount(page) != 0 {
				t.Fatalf("count %d after emptying", pageCount(page))
			}
			if got := b.Descend(cfg, page, []byte("zz"), nil); got != 7 {
				t.Fatalf("emptied branch routed to %#x, want ptr0", got)
			}
			if !b.InsertSep(cfg, page, Sep{Key: []byte("qq"), Ptr: 13}, nil) {
				t.Fatal("reinsert into emptied branch failed")
			}
			if got := b.Descend(cfg, page, []byte("qq"), nil); got != 13 {
				t.Fatalf("routed to %#x, want 13", got)
			}
		})
	}
}

// TestBranchEmptiedWithPrefix: deleting every separator from a page built
// with a shared prefix must leave a coherent empty branch — everything
// routes to ptr0, no stale prefix gates a key into dead pointer bytes,
// and inserts of arbitrary keys are accepted again.
func TestBranchEmptiedWithPrefix(t *testing.T) {
	cfg := testConfig(0)
	b := BranchSegregated{}
	page := make([]byte, cfg.PageSize)
	seps := []Sep{
		{Key: []byte("shared-aa"), Ptr: 1},
		{Key: []byte("shared-zz"), Ptr: 2},
	}
	if n := b.Build(cfg, page, seps, 7); n != 2 {
		t.Fatalf("built %d", n)
	}
	if pagePrefix(page) == 0 {
		t.Fatal("test premise broken: no shared prefix established")
	}
	if _, ok := b.DeleteSep(cfg, page, seps[0].Key, nil); !ok {
		t.Fatal("first delete failed")
	}
	if _, ok := b.DeleteSep(cfg, page, seps[1].Key, nil); !ok {
		t.Fatal("second delete failed")
	}
	// "t" sorts above "shared-": the stale-prefix bug routed this to the
	// deleted last separator's pointer bytes.
	if got := b.Descend(cfg, page, []byte("t"), nil); got != 7 {
		t.Fatalf("above-prefix key on emptied page routed to %#x, want ptr0", got)
	}
	if got := b.Descend(cfg, page, []byte("a"), nil); got != 7 {
		t.Fatalf("below-prefix key on emptied page routed to %#x, want ptr0", got)
	}
	if pagePrefix(page) != 0 {
		t.Fatalf("emptied page retains prefix length %d", pagePrefix(page))
	}
	// A key outside the old prefix space must be insertable again.
	if !b.InsertSep(cfg, page, Sep{Key: []byte("zzz"), Ptr: 9}, nil) {
		t.Fatal("insert of out-of-old-prefix key refused on emptied page")
	}
	if got := b.Descend(cfg, page, []byte("zzz"), nil); got != 9 {
		t.Fatalf("routed to %#x, want 9", got)
	}
}

// TestBranchEmptiedCellTop64K: the plain branch at the 64 KiB/no-checksum
// geometry — CellTop would be 65536 on an empty page; the 0 convention
// must hold through build-empty, delete-to-empty, and reinsert.
func TestBranchEmptiedCellTop64K(t *testing.T) {
	cfg := &Config{PageSize: 65536, GroupTarget: 6, Checksums: false}
	b := BranchPlain{}
	page := make([]byte, cfg.PageSize)
	if n := b.Build(cfg, page, nil, 5); n != 0 {
		t.Fatalf("empty build consumed %d", n)
	}
	if cellTop(page) != 0 {
		t.Fatalf("empty build CellTop %d, want 0", cellTop(page))
	}
	if !b.InsertSep(cfg, page, Sep{Key: []byte("kk"), Ptr: 3}, nil) {
		t.Fatal("insert into empty 64K branch failed")
	}
	if got := b.Descend(cfg, page, []byte("kk"), nil); got != 3 {
		t.Fatalf("routed to %#x, want 3", got)
	}
	if _, ok := b.DeleteSep(cfg, page, []byte("kk"), nil); !ok {
		t.Fatal("delete failed")
	}
	if cellTop(page) != 0 {
		t.Fatalf("delete-to-empty CellTop %d, want 0", cellTop(page))
	}
	if !b.InsertSep(cfg, page, Sep{Key: []byte("mm"), Ptr: 4}, nil) {
		t.Fatal("reinsert after delete-to-empty failed — the insert-dead-page bug")
	}
	if got := b.Descend(cfg, page, []byte("zz"), nil); got != 4 {
		t.Fatalf("routed to %#x, want 4", got)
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
		if b.InsertSep(cfg, bytes.Clone(zero), Sep{Key: []byte("k"), Ptr: 1}, nil) {
			t.Fatalf("%s: insert into zeroed page fabricated a page", branchName(b))
		}
		if _, ok := b.DeleteSep(cfg, bytes.Clone(zero), []byte("k"), nil); ok {
			t.Fatalf("%s: delete on zeroed page reported success", branchName(b))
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
		// Heap-relative directory with sentinel: offsets 0,2,4 then 6.
		wantOffs := []int{0, 2, 4, 6}
		for i, w := range wantOffs {
			if got := int(le.Uint16(page[bs+2*i:])); got != w {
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

// FuzzBranchSplice drives both layouts through an op stream against a
// model of separators, checking routing after every mutation.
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
					if b.InsertSep(cfg, page, s, nil) {
						model = slices.Insert(model, idx, s)
					}
				default:
					_, ok := b.DeleteSep(cfg, page, key, nil)
					if ok != exact {
						t.Fatalf("%s: delete(%x) = %v, model had %v", branchName(b), key, ok, exact)
					}
					if exact {
						model = slices.Delete(model, idx, idx+1)
					}
				}
			}
			if pageCount(page) != len(model) {
				t.Fatalf("%s: count %d, model %d", branchName(b), pageCount(page), len(model))
			}
			for _, s := range model {
				if got := b.Descend(cfg, page, s.Key, nil); got != s.Ptr {
					t.Fatalf("%s: separator %x routes to %#x, want %#x", branchName(b), s.Key, got, s.Ptr)
				}
			}
			// Probe between-keys routing against the oracle.
			for a := byte(0); a < 0x20; a += 3 {
				k := []byte{a, 0x21}
				want := sepOracle(model, p0, k)
				if got := b.Descend(cfg, page, k, nil); got != want {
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
				if end := le.Uint16(page[branchStart(cfg)+2*n:]); end&ovfMark != 0 {
					t.Fatalf("heap end %d reaches the marker bit", end)
				}
				fitted := seps[:n]
				for i, s := range fitted {
					if got := b.Descend(cfg, page, s.Key, nil); got != s.Ptr {
						t.Fatalf("separator %d self-route: got %#x want %#x", i, got, s.Ptr)
					}
					m := bytes.Clone(s.Key)
					m[len(m)-1] ^= 0x77
					if got, want := b.Descend(cfg, page, m, nil), sepOracle(fitted, p0, m); got != want {
						t.Fatalf("mutated separator %d: got %#x want %#x", i, got, want)
					}
				}
				// The splice honors the same bound: inserting past a full
				// heap refuses rather than aliasing.
				for i := n; i < len(seps); i++ {
					if b.InsertSep(cfg, page, seps[i], nil) {
						if end := le.Uint16(page[branchStart(cfg)+2*pageCount(page):]); end&ovfMark != 0 {
							t.Fatalf("splice of separator %d carried the heap end to %d", i, end)
						}
					}
				}
			})
		}
	}
}
