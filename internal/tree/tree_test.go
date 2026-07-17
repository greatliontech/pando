package tree

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"testing"

	"github.com/greatliontech/pando/internal/node"
)

// memPager is the tree tests' page seam: a fixed arena (mirroring the
// real mapping's map-once reservation, so borrowed slices never move),
// append allocation, an explicit committed frontier, and a retire
// multiset the conservation checks audit.
type memPager struct {
	ps        int
	arena     []byte
	next      node.PageID
	committed node.PageID // ids below are not writable (simulated durable state)
	retired   map[node.PageID]int
	runOK     map[node.PageID]bool  // extent-run digest dedup
	verifyErr map[node.PageID]error // injected digest failures
}

func newMemPager(ps int) *memPager {
	return &memPager{
		ps:        ps,
		arena:     make([]byte, 256<<20),
		next:      1, // id 0 is never valid
		committed: 1,
		retired:   map[node.PageID]int{},
		runOK:     map[node.PageID]bool{},
		verifyErr: map[node.PageID]error{},
	}
}

func (m *memPager) off(id node.PageID) int { return int(id) * m.ps }

func (m *memPager) Page(id node.PageID) []byte {
	if id == 0 || id >= m.next {
		return nil
	}
	return m.arena[m.off(id) : m.off(id)+m.ps]
}

func (m *memPager) Run(first node.PageID, n int) []byte {
	if first == 0 || first+node.PageID(n) > m.next {
		return nil
	}
	return m.arena[m.off(first) : m.off(first)+n*m.ps]
}

func (m *memPager) VerifyPage(id node.PageID) error { return m.verifyErr[id] }

func (m *memPager) Writable(id node.PageID) []byte {
	if id < m.committed || id >= m.next {
		return nil
	}
	return m.arena[m.off(id) : m.off(id)+m.ps]
}

func (m *memPager) Shadow(id node.PageID) (node.PageID, []byte, error) {
	src := m.Page(id)
	if src == nil {
		return 0, nil, fmt.Errorf("shadow of unreadable page %d", id)
	}
	nid, buf := m.AllocRun(1)
	copy(buf, src)
	return nid, buf, nil
}

func (m *memPager) AllocRun(n int) (node.PageID, []byte) {
	id := m.next
	m.next += node.PageID(n)
	buf := m.arena[m.off(id) : m.off(id)+n*m.ps]
	for i := range buf {
		buf[i] = 0xAA // recycled-buffer poison: initializers must overwrite
	}
	return id, buf
}

func (m *memPager) AllocExtent(contentLen uint64) (node.PageID, []byte, []byte) {
	pages := 1 + int((contentLen+uint64(m.ps)-1)/uint64(m.ps))
	id, buf := m.AllocRun(pages)
	return id, buf[:m.ps], buf[m.ps:]
}

func (m *memPager) Retire(ids ...node.PageID) {
	for _, id := range ids {
		m.retired[id]++
	}
}

// commitAll simulates a commit boundary: everything allocated becomes
// committed state, so the next transaction shadows instead of mutating.
func (m *memPager) commitAll() { m.committed = m.next }

type layoutCase struct {
	name   string
	leaf   Leaf
	branch Branch
}

func layoutCases() []layoutCase {
	return []layoutCase{
		{"ivl-plain", node.LeafInterleaved{}, node.BranchPlain{}},
		{"seg-segb", node.LeafSegregated{}, node.BranchSegregated{}},
		{"ivl-segb", node.LeafInterleaved{}, node.BranchSegregated{}},
		{"seg-plain", node.LeafSegregated{}, node.BranchPlain{}},
	}
}

// walk traverses the whole tree in order, materializing full keys and
// values (extent tails included), and hands owned copies to sink. It is
// the structural oracle: order, completeness, and reachability in one.
func walk(t *testing.T, tr *Tree, sink func(k, v []byte)) {
	t.Helper()
	if tr.root == 0 {
		return
	}
	var rec func(id node.PageID, depth int)
	rec = func(id node.PageID, depth int) {
		if depth > maxDepth {
			t.Fatalf("walk exceeded depth %d", maxDepth)
		}
		b := tr.r.Page(id)
		if b == nil {
			t.Fatalf("walk: unreadable page %d", id)
		}
		switch node.TypeOf(b) {
		case tr.leaf.Type():
			var kb []byte
			type ent struct{ k, v []byte }
			var ents []ent
			tr.leaf.DecodeAll(&tr.cfg, b, &kb, func(k, v []byte, ke *node.KeyExtentRef, ve *node.ExtentRef) {
				full := bytes.Clone(k)
				if ke != nil {
					tail, err := tr.keyTail(*ke)
					if err != nil {
						t.Fatalf("walk: key tail: %v", err)
					}
					full = append(full, tail...)
				}
				val := bytes.Clone(v)
				if ve != nil {
					ext, err := tr.extent(ve.Page, ve.Len)
					if err != nil {
						t.Fatalf("walk: value extent: %v", err)
					}
					val = bytes.Clone(ext)
				}
				ents = append(ents, ent{full, val})
			})
			for _, e := range ents {
				sink(e.k, e.v)
			}
		case tr.branch.Type():
			rec(tr.branch.Ptr0(&tr.cfg, b), depth+1)
			var kb []byte
			var kids []node.PageID
			tr.branch.DecodeAll(&tr.cfg, b, &kb, func(s node.Sep) {
				kids = append(kids, s.Ptr)
			})
			for _, kid := range kids {
				rec(kid, depth+1)
			}
		default:
			t.Fatalf("walk: page %d foreign type %#x", id, node.TypeOf(b))
		}
	}
	rec(tr.root, 0)
}

// checkAgainst walks the tree and requires exactly the oracle's
// contents in ascending key order, then point-checks every key through
// Get plus a batch of absent probes.
func checkAgainst(t *testing.T, tr *Tree, oracle map[string]string, rng *rand.Rand) {
	t.Helper()
	var prev []byte
	got := 0
	walk(t, tr, func(k, v []byte) {
		if prev != nil && bytes.Compare(prev, k) >= 0 {
			t.Fatalf("walk order violation: %q then %q", prev, k)
		}
		prev = bytes.Clone(k)
		want, ok := oracle[string(k)]
		if !ok {
			t.Fatalf("walk surfaced unknown key %q", k)
		}
		if string(v) != want {
			t.Fatalf("key %q: value %q, oracle %q", k, v, want)
		}
		got++
	})
	if got != len(oracle) {
		t.Fatalf("walk surfaced %d entries, oracle holds %d", got, len(oracle))
	}
	for k, want := range oracle {
		v, ok, err := tr.Get([]byte(k))
		if err != nil {
			t.Fatalf("Get(%q): %v", k, err)
		}
		if !ok || string(v) != want {
			t.Fatalf("Get(%q) = %q,%v want %q", k, v, ok, want)
		}
	}
	for i := 0; i < 32; i++ {
		probe := []byte(fmt.Sprintf("absent-%d-%d", rng.Int64(), i))
		if _, ok, err := tr.Get(probe); err != nil || ok {
			t.Fatalf("absent probe %q: ok=%v err=%v", probe, ok, err)
		}
	}
}

// opShape generates one workload's keys and values.
type opShape struct {
	name string
	cfg  func() node.Config
	key  func(rng *rand.Rand, i int) []byte
	val  func(rng *rand.Rand, i int) []byte
}

func shapes() []opShape {
	base := func() node.Config {
		return node.Config{PageSize: 4096, GroupTarget: 16}
	}
	small := func() node.Config {
		return node.Config{PageSize: 4096, GroupTarget: 16, InlineT: 64}
	}
	return []opShape{
		{
			name: "random",
			cfg:  base,
			key: func(rng *rand.Rand, i int) []byte {
				return []byte(fmt.Sprintf("%016x", rng.Uint64()))
			},
			val: func(rng *rand.Rand, i int) []byte {
				b := make([]byte, rng.IntN(60))
				for j := range b {
					b[j] = byte(rng.Uint32())
				}
				return b
			},
		},
		{
			name: "dnsish",
			cfg:  base,
			key: func(rng *rand.Rand, i int) []byte {
				return []byte(fmt.Sprintf("zone%02d.example.com/host-%05d/A", rng.IntN(8), rng.IntN(4000)))
			},
			val: func(rng *rand.Rand, i int) []byte {
				return []byte(fmt.Sprintf("rdata-%d", rng.Uint32()))
			},
		},
		{
			name: "ascending",
			cfg:  base,
			key: func(rng *rand.Rand, i int) []byte {
				return []byte(fmt.Sprintf("chg/%012d", i))
			},
			val: func(rng *rand.Rand, i int) []byte {
				return []byte(fmt.Sprintf("payload-%d", i))
			},
		},
		{
			name: "overflow", // keys and values beyond the inline threshold
			cfg:  small,
			key: func(rng *rand.Rand, i int) []byte {
				k := bytes.Repeat([]byte{'k'}, 64+rng.IntN(200))
				return append(k, []byte(fmt.Sprintf("/%08d", rng.IntN(3000)))...)
			},
			val: func(rng *rand.Rand, i int) []byte {
				n := rng.IntN(3 * 4096)
				b := make([]byte, n)
				for j := range b {
					b[j] = byte(j)
				}
				return b
			},
		},
	}
}

// TestTreeOracle runs randomized put/delete workloads against a map
// oracle across layout combinations, workload shapes, and commit
// boundaries, checking structure and contents after every batch.
func TestTreeOracle(t *testing.T) {
	for _, lc := range layoutCases() {
		for _, sh := range shapes() {
			t.Run(lc.name+"/"+sh.name, func(t *testing.T) {
				rng := rand.New(rand.NewPCG(0xB0BA, uint64(len(lc.name)+len(sh.name))))
				cfg := sh.cfg()
				m := newMemPager(cfg.PageSize)
				oracle := map[string]string{}
				root := node.PageID(0)
				seq := 0
				for batch := 0; batch < 6; batch++ {
					tr := NewWriter(cfg, lc.leaf, lc.branch, root, m)
					ops := 300
					for i := 0; i < ops; i++ {
						seq++
						if rng.IntN(100) < 25 && len(oracle) > 0 {
							// delete a known key (sampled via map iteration)
							for k := range oracle {
								ok, err := tr.Delete([]byte(k))
								if err != nil {
									t.Fatalf("Delete(%q): %v", k, err)
								}
								if !ok {
									t.Fatalf("Delete(%q): reported absent", k)
								}
								delete(oracle, k)
								break
							}
							continue
						}
						k, v := sh.key(rng, seq), sh.val(rng, seq)
						if err := tr.Put(k, v); err != nil {
							t.Fatalf("Put(%q): %v", k, err)
						}
						oracle[string(k)] = string(v)
					}
					checkAgainst(t, tr, oracle, rng)
					root = tr.Root()
					m.commitAll()
				}

				// Drain: delete everything, then audit page conservation.
				tr := NewWriter(cfg, lc.leaf, lc.branch, root, m)
				for k := range oracle {
					ok, err := tr.Delete([]byte(k))
					if err != nil || !ok {
						t.Fatalf("drain Delete(%q): ok=%v err=%v", k, ok, err)
					}
					delete(oracle, k)
				}
				if tr.Root() != 0 {
					t.Fatalf("drained tree root %d, want 0", tr.Root())
				}
				checkAgainst(t, tr, oracle, rng)
				// Page conservation: with the tree fully drained, every
				// page ever allocated was retired exactly once — a page
				// neither reachable nor retired is a leak, twice-retired
				// is a double free.
				for id := node.PageID(1); id < m.next; id++ {
					if n := m.retired[id]; n != 1 {
						t.Errorf("page %d retired %d times, want exactly 1", id, n)
					}
				}
				if t.Failed() {
					t.FailNow()
				}
			})
		}
	}
}

// TestAscendingDensity pins the right-edge split policy: ascending
// inserts must leave leaves near-full instead of stranding half-full
// pages behind balanced splits.
func TestAscendingDensity(t *testing.T) {
	for _, lc := range layoutCases()[:2] {
		t.Run(lc.name, func(t *testing.T) {
			cfg := node.Config{PageSize: 4096, GroupTarget: 16}
			m := newMemPager(cfg.PageSize)
			tr := NewWriter(cfg, lc.leaf, lc.branch, 0, m)
			const n = 20000
			for i := 0; i < n; i++ {
				k := []byte(fmt.Sprintf("chg/%012d", i))
				if err := tr.Put(k, []byte("0123456789abcdef")); err != nil {
					t.Fatal(err)
				}
			}
			leaves, entries := 0, 0
			var rec func(id node.PageID)
			rec = func(id node.PageID) {
				b := tr.r.Page(id)
				if node.TypeOf(b) == tr.leaf.Type() {
					leaves++
					entries += node.Count(b)
					return
				}
				rec(tr.branch.Ptr0(&tr.cfg, b))
				var kb []byte
				var kids []node.PageID
				tr.branch.DecodeAll(&tr.cfg, b, &kb, func(s node.Sep) { kids = append(kids, s.Ptr) })
				for _, kid := range kids {
					rec(kid)
				}
			}
			rec(tr.Root())
			if entries != n {
				t.Fatalf("tree holds %d entries, want %d", entries, n)
			}
			// A balanced-split tree under ascending inserts settles near
			// half fill (~50 entries/leaf at this geometry); the
			// right-edge policy must stay well above that baseline.
			perLeaf := float64(entries) / float64(leaves)
			if perLeaf < 70 {
				t.Fatalf("ascending fill %.1f entries/leaf — right-edge split policy not engaged", perLeaf)
			}
		})
	}
}

func testRNG() *rand.Rand { return rand.New(rand.NewPCG(7, 11)) }

func (m *memPager) RunVerified(head node.PageID) bool { return m.runOK[head] }
func (m *memPager) MarkRunVerified(head node.PageID)  { m.runOK[head] = true }
