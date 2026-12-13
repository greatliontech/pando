package tree

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/greatliontech/pando/internal/node"
)

// walkBuffered visits every non-leaf page of tr with its sidecar
// chain (nil when the branch has none) — the one recursive walk the
// buffer-side test observables fold over.
func walkBuffered(t *testing.T, tr *Tree, visit func(branch []byte, chain []node.ChainPage)) {
	t.Helper()
	if tr.root == 0 {
		return
	}
	var rec func(id node.UnitID, depth int)
	rec = func(id node.UnitID, depth int) {
		if depth > maxDepth {
			t.Fatal("depth")
		}
		b := tr.r.Run(id, tr.runUnits)
		if b == nil {
			t.Fatalf("unreadable page %d", id)
		}
		if node.TypeOf(b) == tr.leaf.Type() {
			return
		}
		var chain []node.ChainPage
		if sid, has := sidecar(tr.bb, &tr.cfg, b); has {
			pages, err := tr.chain(id, sid)
			if err != nil {
				t.Fatalf("chain walk from %d: %v", sid, err)
			}
			chain = pages
		}
		visit(b, chain)
		kids := []node.UnitID{tr.branch.Ptr0(&tr.cfg, b)}
		var kb []byte
		decodeSeps(tr.branch, &tr.cfg, b, &kb, func(s node.Sep) { kids = append(kids, s.Ptr) })
		for _, kid := range kids {
			rec(kid, depth+1)
		}
	}
	rec(tr.root, 0)
}

// bufferedMsgTotal counts the messages resident in every branch
// buffer and every page of every sidecar chain: the harness's proof
// that a workload actually left messages buffered.
func bufferedMsgTotal(t *testing.T, tr *Tree) int {
	t.Helper()
	total := 0
	walkBuffered(t, tr, func(b []byte, chain []node.ChainPage) {
		total += bufferCount(tr.bb, &tr.cfg, b)
		for _, cp := range chain {
			total += sidecarCount(&tr.cfg, cp.Buf)
		}
	})
	return total
}

// maxChainLen reports the longest sidecar chain hanging off any
// buffered branch — the observable the declared spill depth bounds.
func maxChainLen(t *testing.T, tr *Tree) int {
	t.Helper()
	longest := 0
	walkBuffered(t, tr, func(_ []byte, chain []node.ChainPage) {
		longest = max(longest, len(chain))
	})
	return longest
}

// TestSidecarChainReachesDeclaredDepth pins the wire half of
// REQ-format-buffer-sidecar that the differential cannot see: under
// a spill-heavy workload a chain declared at depth k actually GROWS
// to k pages before a drain is forced, and never past it. A tree
// that drained at one sidecar whatever the declaration would answer
// the differential identically while ignoring the bound.
func TestSidecarChainReachesDeclaredDepth(t *testing.T) {
	var deep diffShape
	for _, sh := range diffShapes() {
		if sh.name == "deep" {
			deep = sh
		}
	}
	if deep.name == "" {
		t.Fatal("the deep shape is missing from the differential set")
	}
	for _, depth := range []int{2, 4} {
		t.Run(fmt.Sprintf("depth=%d", depth), func(t *testing.T) {
			rng := rand.New(rand.NewPCG(0xBEEF, uint64(depth)))
			cfg := deep.cfg()
			cfg.SpillDepth = depth
			cfg.DrainFullest = false
			cfg.BufferFence = false
			mb := newMemPager()
			tr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchBuffered{}, 0, mb, nil)
			longest := 0
			for n := 0; n < 11000; n++ {
				if err := tr.Put(deep.key(rng, n), deep.val(rng, n)); err != nil {
					t.Fatalf("put: %v", err)
				}
				if n%50 == 0 {
					longest = max(longest, maxChainLen(t, tr))
				}
			}
			longest = max(longest, maxChainLen(t, tr))
			if longest != depth {
				t.Fatalf("longest sidecar chain observed = %d, want the declared depth %d", longest, depth)
			}
		})
	}
}

// treeDepth walks the leftmost spine.
func treeDepth(t *testing.T, tr *Tree) int {
	t.Helper()
	if tr.root == 0 {
		return 0
	}
	d, id := 0, tr.root
	for {
		d++
		b := tr.r.Run(id, tr.runUnits)
		if b == nil {
			t.Fatalf("unreadable page %d", id)
		}
		if node.TypeOf(b) == tr.leaf.Type() {
			return d
		}
		id = tr.branch.Ptr0(&tr.cfg, b)
	}
}

// diffShape is one workload shape for the differential harness.
type diffShape struct {
	name string
	cfg  func() node.Config
	key  func(rng *rand.Rand, i int) []byte
	val  func(rng *rand.Rand, i int) []byte
	dels bool
}

func diffShapes() []diffShape {
	base := func() node.Config { return node.Config{PageSize: 4096, GroupTarget: 16, BufferFence: true} }
	return []diffShape{
		{
			name: "scattered", // the shape buffering exists for
			cfg:  base,
			key: func(rng *rand.Rand, i int) []byte {
				return []byte(fmt.Sprintf("post/%08x", rng.Uint32()))
			},
			val:  func(rng *rand.Rand, i int) []byte { return []byte(fmt.Sprintf("v%d", i)) },
			dels: true,
		},
		{
			name: "hotspot", // updates concentrate on a hot band inside a
			// keyspace wide enough to grow branches — newest-wins through
			// levels is the property under test
			cfg: base,
			key: func(rng *rand.Rand, i int) []byte {
				if i < 1500 {
					// Seed phase: distinct keys guarantee the tree grows
					// branches; the hot band then updates through them.
					return []byte(fmt.Sprintf("hot/wide/%06d", i))
				}
				if rng.IntN(6) == 0 {
					return []byte(fmt.Sprintf("hot/wide/%06d", rng.IntN(30000)))
				}
				return []byte(fmt.Sprintf("hot/band/%03d", rng.IntN(48)))
			},
			val:  func(rng *rand.Rand, i int) []byte { return []byte(fmt.Sprintf("gen-%d", i)) },
			dels: true,
		},
		{
			name: "ascending",
			cfg:  base,
			key: func(rng *rand.Rand, i int) []byte {
				return []byte(fmt.Sprintf("chg/%012d", i))
			},
			val:  func(rng *rand.Rand, i int) []byte { return []byte(fmt.Sprintf("payload-%d", i)) },
			dels: false,
		},
		{
			name: "oversized", // values past any buffer window: the direct path
			cfg: func() node.Config {
				return node.Config{PageSize: 4096, GroupTarget: 16, BufferFence: true, InlineT: 64}
			},
			key: func(rng *rand.Rand, i int) []byte {
				return []byte(fmt.Sprintf("big/%06d", rng.IntN(2000)))
			},
			val: func(rng *rand.Rand, i int) []byte {
				n := 300 + rng.IntN(6000)
				b := make([]byte, n)
				for j := range b {
					b[j] = byte(j ^ i)
				}
				return b
			},
			dels: true,
		},
		{
			name: "deep", // enough distinct wide keys for depth >= 3:
			// root drains deliver into CHILD branch buffers, not leaves
			cfg: base,
			key: func(rng *rand.Rand, i int) []byte {
				return []byte(fmt.Sprintf("deep/%024d/%08x", i%40000, rng.Uint32()&0xff))
			},
			val:  func(rng *rand.Rand, i int) []byte { return []byte(fmt.Sprintf("v%d", i)) },
			dels: true,
		},
		{
			name: "fatsep", // fat shared-prefix pivots: band delivery
			// splices large separators into the draining page in place,
			// shrinking the buffer window mid-drain (the kept-run
			// re-fit class), while tiny churn keys keep drains frequent
			cfg: base,
			key: func(rng *rand.Rand, i int) []byte {
				g := i % 60
				if rng.IntN(3) == 0 {
					return []byte(fmt.Sprintf("%03d/%s%06d", g, strings.Repeat("x", 300), rng.IntN(400)))
				}
				return []byte(fmt.Sprintf("%03d/y%05d", g, rng.IntN(4000)))
			},
			val:  func(rng *rand.Rand, i int) []byte { return []byte(fmt.Sprintf("v%d", i)) },
			dels: true,
		},
		{
			name: "suffixed", // version suffix: bounds must cover messages
			cfg: func() node.Config {
				return node.Config{PageSize: 4096, GroupTarget: 16, BufferFence: true, SuffixWidth: 12}
			},
			key: func(rng *rand.Rand, i int) []byte {
				// Deterministic prefix-diverse seed phase: 251 distinct
				// sub-prefixes defeat separator prefix-sharing, so the
				// tree provably reaches depth 3 regardless of rng
				// drift — drains then deliver into mid-branch buffers,
				// making ancestor bounds widening load-bearing (a
				// message at the root has no ancestor above to widen).
				if i < 15000 {
					return hlcKey(fmt.Sprintf("row/%02x/%012d", i%251, i), uint64(i)<<20, 12)
				}
				return hlcKey(fmt.Sprintf("row/%02x/%012d", rng.IntN(251), rng.IntN(15000)), rng.Uint64(), 12)
			},
			val:  func(rng *rand.Rand, i int) []byte { return []byte("v") },
			dels: true,
		},
	}
}

// TestBufferedDifferential is the buffered tree's correctness harness:
// the unbuffered tree is the oracle. Identical operation sequences run
// against a buffered tree, its plain twin, and a map; after every
// batch, every live key and a band of absent probes answer identically
// on both trees, across commit boundaries and fresh read views.
func TestBufferedDifferential(t *testing.T) {
	for _, sh := range diffShapes() {
		t.Run(sh.name, func(t *testing.T) {
			runBufferedDifferential(t, sh)
		})
	}
}

// TestBufferedPolicyDifferential runs the same oracle harness across
// the flush-policy matrix: every combination of sidecar spilling,
// fullest-band drains, and the fence must answer identically to the
// unbuffered twin — policy moves messages, never meaning.
func TestBufferedPolicyDifferential(t *testing.T) {
	policies := []struct {
		name           string
		depth          int
		fullest, fence bool
	}{
		{"sidecar", 1, false, false},
		{"fullest", 0, true, false},
		{"sidecar+fullest", 1, true, false},
		{"all", 1, true, true},
		// The chain depths: the deep-buffering mechanism must answer
		// identically to the unbuffered twin at every depth — spill
		// chains move messages, never meaning.
		{"chain2", 2, false, false},
		{"chain4", 4, false, false},
		{"chain4+all", 4, true, true},
	}
	for _, sh := range diffShapes() {
		switch sh.name {
		case "scattered", "deep", "oversized", "suffixed", "fatsep", "hotspot":
		default:
			continue // the policy matrix targets the drain-heavy shapes
		}
		for _, pol := range policies {
			sh := sh
			base := sh.cfg
			sh.cfg = func() node.Config {
				c := base()
				c.SpillDepth = pol.depth
				c.DrainFullest = pol.fullest
				c.BufferFence = pol.fence
				return c
			}
			t.Run(sh.name+"/"+pol.name, func(t *testing.T) {
				runBufferedDifferential(t, sh)
			})
		}
	}
}

func runBufferedDifferential(t *testing.T, sh diffShape) {
	rng := rand.New(rand.NewPCG(0xBEEF, 42))
	cfg := sh.cfg()
	mb := newMemPager()
	mp := newMemPager()
	buffered := NewWriter(cfg, node.LeafInterleaved{}, node.BranchBuffered{}, 0, mb, nil)
	plain := NewWriter(cfg, node.LeafInterleaved{}, node.BranchSegregated{}, 0, mp, nil)
	oracle := map[string]string{}
	sawBuffered := false
	var rootB, rootP node.UnitID
	batchOps := 1200
	if sh.name == "deep" || sh.name == "suffixed" {
		batchOps = 11000 // right-edge-biased drains pack denser; depth 3 needs more keys
	}
	for batch := 0; batch < 5; batch++ {
		for i := 0; i < batchOps; i++ {
			n := batch*batchOps + i
			if sh.dels && rng.IntN(8) == 0 && len(oracle) > 0 {
				for dk := range oracle {
					okB, errB := buffered.Delete([]byte(dk))
					okP, errP := plain.Delete([]byte(dk))
					if errB != nil || errP != nil {
						t.Fatalf("delete %q: %v / %v", dk, errB, errP)
					}
					if okB != okP {
						t.Fatalf("delete %q: existed %v vs %v", dk, okB, okP)
					}
					delete(oracle, dk)
					// The deleted key must be gone THROUGH the
					// buffers — a buffered delete message is only
					// ever observable here.
					if _, ok, err := buffered.Get([]byte(dk)); ok || err != nil {
						t.Fatalf("deleted %q still readable: %v %v", dk, ok, err)
					}
					break
				}
				continue
			}
			k, v := sh.key(rng, n), sh.val(rng, n)
			if err := buffered.Put(k, v); err != nil {
				t.Fatalf("buffered put: %v", err)
			}
			if err := plain.Put(k, v); err != nil {
				t.Fatalf("plain put: %v", err)
			}
			oracle[string(k)] = string(v)
		}
		if bufferedMsgTotal(t, buffered) > 0 {
			sawBuffered = true
		}
		diffCheck(t, buffered, plain, oracle, rng)
		if cfg.SuffixWidth > 0 {
			checkBounds(t, buffered, cfg.SuffixWidth)
		}
		// Commit boundary: fresh read views over committed roots.
		rootB, rootP = buffered.Root(), plain.Root()
		mb.commitAll()
		mp.commitAll()
		rb := NewReader(cfg, node.LeafInterleaved{}, node.BranchBuffered{}, rootB, mb)
		rp := NewReader(cfg, node.LeafInterleaved{}, node.BranchSegregated{}, rootP, mp)
		diffCheck(t, rb, rp, oracle, rng)
		mergeScanCheck(t, rb, rp, rng)
		buffered = NewWriter(cfg, node.LeafInterleaved{}, node.BranchBuffered{}, rootB, mb, nil)
		plain = NewWriter(cfg, node.LeafInterleaved{}, node.BranchSegregated{}, rootP, mp, nil)
	}
	if !sawBuffered {
		t.Fatal("workload never left a message buffered; the harness exercised nothing")
	}
	// Final full verification, unsampled: a single lost write
	// (the stale-routing failure class) must not hide behind
	// the per-batch sampling floor.
	for k, want := range oracle {
		v, ok, err := buffered.Get([]byte(k))
		if err != nil || !ok || string(v) != want {
			t.Fatalf("final: %q = %q,%v,%v want %q", k, v, ok, err, want)
		}
	}
	if sh.name == "deep" || sh.name == "suffixed" {
		if d := treeDepth(t, buffered); d < 3 {
			t.Fatalf("%s shape only reached depth %d; the branch-to-branch delivery path went unexercised", sh.name, d)
		}
	}
}

// diffCheck compares the two trees against the oracle: every live key,
// then absent probes derived from live keys.
func diffCheck(t *testing.T, buffered, plain *Tree, oracle map[string]string, rng *rand.Rand) {
	t.Helper()
	checked := 0
	for k, want := range oracle {
		vb, okB, errB := buffered.Get([]byte(k))
		if errB != nil {
			t.Fatalf("buffered get %q: %v", k, errB)
		}
		vp, okP, errP := plain.Get([]byte(k))
		if errP != nil {
			t.Fatalf("plain get %q: %v", k, errP)
		}
		if !okB || !okP || string(vb) != want || string(vp) != want {
			t.Fatalf("get %q: buffered %q,%v plain %q,%v want %q", k, vb, okB, vp, okP, want)
		}
		if checked++; checked >= 400 && rng.IntN(4) != 0 {
			break // sampling past a floor keeps the harness fast
		}
	}
	probes := 0
	for k := range oracle {
		probe := append([]byte(k), '~')
		if _, exists := oracle[string(probe)]; exists {
			continue
		}
		_, okB, errB := buffered.Get(probe)
		_, okP, errP := plain.Get(probe)
		if errB != nil || errP != nil {
			t.Fatalf("absent probe %q: %v / %v", probe, errB, errP)
		}
		if okB || okP {
			t.Fatalf("absent probe %q: buffered %v plain %v", probe, okB, okP)
		}
		if probes++; probes >= 60 {
			break
		}
	}
}

// TestBufferedDrainSplitResidue drives the drain's rarest path: a
// branch split landing DURING a drain's delivery (raised through the
// oversized cascade of a saturated child), which forces the remaining
// undelivered messages to re-enter at the root. The geometry is tuned —
// a dense one-band fill keeps shortened separators short, so branch
// buffer windows stay alive right up to separator capacity and splits
// can co-occur with deliveries. A dropped residue is silent write loss;
// the full-content check is the net.
func TestBufferedDrainSplitResidue(t *testing.T) {
	cfg := node.Config{PageSize: 4096, GroupTarget: 16, BufferFence: true}
	m := newMemPager()
	tr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchBuffered{}, 0, m, nil)
	oracle := map[string]bool{}
	sawCascade := 0
	put := func(k string, track bool) {
		t.Helper()
		opBefore := tr.structGen
		if err := tr.Put([]byte(k), []byte("val-pad-pad-pad")); err != nil {
			t.Fatal(err)
		}
		if tr.structGen < opBefore {
			t.Fatalf("put %q moved structGen backwards: %d -> %d", k, opBefore, tr.structGen)
		}
		if track && tr.structGen > opBefore {
			sawCascade++
		}
		oracle[k] = true
	}
	for i := 0; i < 30000; i++ {
		put(fmt.Sprintf("band/%08d", i*4), false)
	}
	for i := 0; i < 60000; i++ {
		put(fmt.Sprintf("band/%08d.%03d", (i*37)%120000, i%997), true)
	}
	if d := treeDepth(t, tr); d < 3 {
		t.Fatalf("fixture depth %d; the cascade shape needs 3", d)
	}
	if sawCascade == 0 {
		t.Fatal("no operation ever triggered a structural drain cascade; the fixture exercised nothing")
	}
	for k := range oracle {
		if _, ok, err := tr.Get([]byte(k)); !ok || err != nil {
			t.Fatalf("lost %s: %v %v", k, ok, err)
		}
	}
	// Routing audit: a delivery through a stale (split) branch would
	// insert into an out-of-range leaf; the in-order walk surfaces it
	// as a key-order violation even when point gets still answer.
	var prev []byte
	walk(t, tr, func(k, v []byte) {
		if prev != nil && bytes.Compare(prev, k) >= 0 {
			t.Fatalf("leaf walk out of order: %q then %q", prev, k)
		}
		prev = append(prev[:0], k...)
	})
}

// TestBufferedNestedSplitResidue is the hand-assembled fixture for the
// one stale-routing shape organic workloads cannot reach at test
// scale: the page an outer drain frame is delivering from SPLITS
// through a nested cascade (child leaf split -> child branch split ->
// separator push overflows this page), while the frame still holds
// residue routing right of the new pivot. An outer frame blind to the
// nested structural change (a consumed-flag signal instead of the
// per-frame counter snapshot) delivers that residue through the left
// half's stale routing — a silently lost write.
//
// The geometry exploits the one gap the append/split exclusion leaves
// open: with FAT separators (60B, no shared prefix) and TINY messages
// (14B), a ~50-byte gap fails the separator rebuild (50 < 60) while
// the buffer window still holds two messages (4+2·(14+2) <= 50-4). The
// root is built to that gap; its first child is a full fat-separator
// branch over a full fat-key leaf, so one delivered message cascades:
// leaf split -> child split -> root split, all nested inside the
// root's delivery of message one, with messages two-plus as residue
// routing right of any pivot.
func TestBufferedNestedSplitResidue(t *testing.T) {
	cfg := node.Config{PageSize: 4096, GroupTarget: 16}
	m := newMemPager()
	bb := node.BranchBuffered{}
	leafL := node.LeafInterleaved{}
	oracle := map[string]string{}
	mkLeaf := func(keys []string, val string) node.UnitID {
		id, buf := m.AllocRun(1)
		ents := make([]node.Entry, len(keys))
		for i, k := range keys {
			ents[i] = node.Entry{Key: []byte(k), Val: []byte(val)}
			oracle[k] = val
		}
		if leafL.Build(&cfg, buf, ents) != len(ents) {
			t.Fatalf("leaf build refused %d entries", len(ents))
		}
		return id
	}
	// Divergence must be in the LEADING bytes: shared prefixes would be
	// compressed away by restart groups and separator heaps, deflating
	// the "fat" into a few stored bytes per key.
	fat := func(base byte, i int) string {
		return fmt.Sprintf("%c%c%046d", base+byte(i/26), 'a'+byte(i%26), i)
	}
	fatWide := func(base byte, i int) string {
		return fmt.Sprintf("%c%c%0598d", base+byte(i/26), 'a'+byte(i%26), i)
	}

	// The full leaf under B: keys sharing a LONG prefix, so the
	// separator a split pushes up (shortened to the minimal
	// distinguishing prefix) stays ~99 bytes — above B's packed slack.
	lshared := "A/" + string(bytes.Repeat([]byte{'q'}, 96))
	var lkeys []string
	for i := 0; i < 400; i++ {
		lkeys = append(lkeys, fmt.Sprintf("%s%04d", lshared, i*2))
	}
	// Build with as many as fit EXACTLY (probe, then rebuild full).
	probeID, probeBuf := m.AllocRun(1)
	ents := make([]node.Entry, len(lkeys))
	for i, k := range lkeys {
		ents[i] = node.Entry{Key: []byte(k), Val: []byte("lv")}
	}
	nfit := leafL.Build(&cfg, probeBuf, ents)
	if nfit < 10 || nfit >= len(lkeys) {
		t.Fatalf("leaf probe fit %d", nfit)
	}
	_ = probeID
	Lid := mkLeaf(lkeys[:nfit], "lv")

	// B: wide separators first ('F' leading), then narrow ones ('K')
	// packing the tail — ONE Build, so the fit is full-encode-tight
	// (a splice-filled page compacts on rebuild and absorbs the pushed
	// separator instead of splitting). The byte-balanced split pivot
	// lands among the wides, so B's promoted separator is ~600B — above
	// R's gap, failing R's rebuild too.
	var bseps []node.Sep
	for i := 0; i < 4; i++ {
		k := fatWide('F', i)
		sib := mkLeaf([]string{k + "/x"}, "sv")
		bseps = append(bseps, node.Sep{Key: []byte(k), Ptr: sib})
	}
	for i := 0; i < 120; i++ {
		k := fat('K', i)
		sib := mkLeaf([]string{k + "/y"}, "fv")
		bseps = append(bseps, node.Sep{Key: []byte(k), Ptr: sib})
	}
	Bid, Bbuf := m.AllocRun(1)
	bn := bb.Build(&cfg, Bbuf, bseps, Lid)
	if bn < 20 || bn >= len(bseps) {
		t.Fatalf("B build fit %d", bn)
	}
	for _, sp := range bseps[bn:] {
		delete(oracle, string(sp.Key)+"/x")
		delete(oracle, string(sp.Key)+"/y")
	}

	// R: fat separators until the gap is just under one separator's
	// rebuild size but still holds two tiny messages. Children beyond B
	// are single-key leaves.
	Rid, Rbuf := m.AllocRun(1)
	var rseps []node.Sep
	for i := 0; i < 120; i++ {
		k := fat('M', i) // 'M'..'Q' leading — above B's whole range
		sib := mkLeaf([]string{k + "/x"}, "rv")
		rseps = append(rseps, node.Sep{Key: []byte(k), Ptr: sib})
	}
	rn := bb.Build(&cfg, Rbuf, rseps, Bid)
	if rn < 5 || rn >= len(rseps) {
		t.Fatalf("R build fit %d", rn)
	}
	// One separator short of capacity: the gap then holds a couple of
	// tiny messages (window alive) while a wide incoming separator
	// still fails the rebuild — the exact coexistence the exclusion
	// argument says organic pages cannot reach.
	rn -= 9
	if rn < 3 {
		t.Fatalf("R capacity too small: %d", rn+9)
	}
	if bb.Build(&cfg, Rbuf, rseps[:rn], Bid) != rn {
		t.Fatal("R rebuild at rn-9 refused")
	}
	for _, s := range rseps[rn:] {
		delete(oracle, string(s.Key)+"/x")
	}
	// B's window must be dead for m1's size, or it absorbs the message
	// instead of cascading: probe destructively on a page copy.
	probe := bytes.Clone(Bbuf)
	if appendMessage(bb, &cfg, probe, node.Msg{Op: 1, Key: []byte(fmt.Sprintf("%s%04d", lshared, 241)), Val: bytes.Repeat([]byte{'x'}, 400)}) {
		t.Fatal("fixture drift: B's window absorbed an m1-sized message")
	}
	// Stage two messages: m1 cascades into B; m2 is the residue
	// routing right of every possible pivot.
	// m1 must be FAT: a tiny entry would fit the "full" leaf without
	// splitting and the cascade would fizzle.
	m1k, m2k := fmt.Sprintf("%s%04d", lshared, 241), "zz/m2"
	// A fat value makes m1's entry unfittable in the full leaf: the
	// apply MUST split.
	m1v := string(bytes.Repeat([]byte{'x'}, 400))
	if !appendMessage(bb, &cfg, Rbuf, node.Msg{Op: 1, Key: []byte(m1k), Val: []byte(m1v)}) {
		t.Fatal("fixture drift: R window cannot hold message one — retune, never retire (this is the lost-write regression net)")
	}
	oracle[m1k] = m1v
	if !appendMessage(bb, &cfg, Rbuf, node.Msg{Op: 1, Key: []byte(m2k), Val: []byte("y")}) {
		t.Fatal("fixture drift: R window cannot hold message two — retune, never retire")
	}
	oracle[m2k] = "y"

	tr := NewWriter(cfg, leafL, bb, Rid, m, nil)
	before := tr.structGen
	// The trigger: another tiny message that no longer fits forces the
	// drain whose first delivery cascades.
	trig := "zz/trigger-" + string(bytes.Repeat([]byte{'t'}, 200))
	if err := tr.Put([]byte(trig), []byte("t")); err != nil {
		t.Fatal(err)
	}
	oracle[trig] = "t"
	if tr.structGen == before {
		t.Fatal("fixture drift: the trigger did not cascade — retune, never retire")
	}
	for k, want := range oracle {
		v, ok, err := tr.Get([]byte(k))
		if err != nil || !ok || string(v) != want {
			t.Fatalf("lost %q: %q,%v,%v", k[:10], v, ok, err)
		}
	}
	var prev []byte
	walk(t, tr, func(k, v []byte) {
		if prev != nil && bytes.Compare(prev, k) >= 0 {
			t.Fatalf("leaf walk out of order: %q then %q", prev, k)
		}
		prev = append(prev[:0], k...)
	})
}

// mergeScanCheck locks the buffered tree's merge cursor step-for-step
// against the plain twin's cursor: full forward scan, backward scan,
// sampled seeks with direction flips, and NextLogical under a suffix.
func mergeScanCheck(t *testing.T, buffered, plain *Tree, rng *rand.Rand) {
	t.Helper()
	cb, cp := buffered.Cursor(), plain.Cursor()
	step := func(ok1, ok2 bool, tag string) bool {
		t.Helper()
		if ok1 != ok2 {
			t.Fatalf("%s: buffered %v plain %v (errs %v / %v)", tag, ok1, ok2, cb.Err(), cp.Err())
		}
		if !ok1 {
			return false
		}
		if !bytes.Equal(cb.Key(), cp.Key()) {
			t.Fatalf("%s: key %q vs %q", tag, cb.Key(), cp.Key())
		}
		vb, e1 := cb.Value()
		vp, e2 := cp.Value()
		if e1 != nil || e2 != nil {
			t.Fatalf("%s: value errs %v / %v", tag, e1, e2)
		}
		if !bytes.Equal(vb, vp) {
			t.Fatalf("%s at %q: value %q vs %q", tag, cb.Key(), vb, vp)
		}
		return true
	}
	// Forward, collecting sample keys for the seek phase.
	var samples [][]byte
	n := 0
	for ok := step(cb.First(), cp.First(), "First"); ok; ok = step(cb.Next(), cp.Next(), "Next") {
		if n%37 == 0 && len(samples) < 40 {
			samples = append(samples, bytes.Clone(cb.Key()))
		}
		n++
	}
	if cb.Err() != nil || cp.Err() != nil {
		t.Fatalf("forward errs: %v / %v", cb.Err(), cp.Err())
	}
	// Backward.
	m := 0
	for ok := step(cb.Last(), cp.Last(), "Last"); ok && m < 300; ok = step(cb.Prev(), cp.Prev(), "Prev") {
		m++
	}
	// Seeks with perturbations and direction flips.
	for _, k := range samples {
		for _, probe := range [][]byte{k, append(bytes.Clone(k), '~'), k[:len(k)/2]} {
			if step(cb.SeekGE(probe), cp.SeekGE(probe), "SeekGE") {
				step(cb.Next(), cp.Next(), "SeekGE+Next")
				step(cb.Prev(), cp.Prev(), "SeekGE+Next+Prev")
				step(cb.Next(), cp.Next(), "flip+Next")
			}
			step(cb.SeekLT(probe), cp.SeekLT(probe), "SeekLT")
		}
	}
	// NextLogical under a declared suffix.
	if buffered.cfg.SuffixWidth > 0 {
		if step(cb.First(), cp.First(), "NL-First") {
			for i := 0; i < 60; i++ {
				if !step(cb.NextLogical(), cp.NextLogical(), "NextLogical") {
					break
				}
			}
		}
	}
}

// TestMergeCursorLevelPriority pins newest-wins ACROSS LEVELS in the
// merge cursor: the same key with an older message in a mid-level
// buffer and a newer one at the root must scan as the root's value —
// shallower is newer, because messages only ever move down.
func TestMergeCursorLevelPriority(t *testing.T) {
	cfg := node.Config{PageSize: 4096, GroupTarget: 16}
	m := newMemPager()
	bb := node.BranchBuffered{}
	leafL := node.LeafInterleaved{}
	leaf := func(keys []string) node.UnitID {
		id, buf := m.AllocRun(1)
		ents := make([]node.Entry, len(keys))
		for i, k := range keys {
			ents[i] = node.Entry{Key: []byte(k), Val: []byte("leafv")}
		}
		if leafL.Build(&cfg, buf, ents) != len(ents) {
			t.Fatal("leaf build")
		}
		return id
	}
	l1 := leaf([]string{"a/1"})
	l2 := leaf([]string{"m/1"})
	Mid, Mbuf := m.AllocRun(1)
	if bb.Build(&cfg, Mbuf, []node.Sep{{Key: []byte("m/"), Ptr: l2}}, l1) != 1 {
		t.Fatal("mid build")
	}
	// The OLDER message for the contested key sits in the mid buffer.
	if !appendMessage(bb, &cfg, Mbuf, node.Msg{Op: 1, Key: []byte("b/k"), Val: []byte("old")}) {
		t.Fatal("mid append")
	}
	l3 := leaf([]string{"z/1"})
	Rid, Rbuf := m.AllocRun(1)
	if bb.Build(&cfg, Rbuf, []node.Sep{{Key: []byte("z/"), Ptr: l3}}, Mid) != 1 {
		t.Fatal("root build")
	}
	// The NEWER message for the same key at the root, plus a delete of
	// a leaf-resident key to pin cross-level delete masking too.
	if !appendMessage(bb, &cfg, Rbuf, node.Msg{Op: 1, Key: []byte("b/k"), Val: []byte("new")}) {
		t.Fatal("root append")
	}
	if !appendMessage(bb, &cfg, Rbuf, node.Msg{Op: 2, Key: []byte("m/1")}) {
		t.Fatal("root del append")
	}
	tr := NewWriter(cfg, leafL, bb, Rid, m, nil)
	want := []struct{ k, v string }{
		{"a/1", "leafv"}, {"b/k", "new"}, {"z/1", "leafv"},
	}
	c := tr.Cursor()
	i := 0
	for ok := c.First(); ok; ok = c.Next() {
		if i >= len(want) {
			t.Fatalf("extra entry %q", c.Key())
		}
		v, err := c.Value()
		if err != nil || string(c.Key()) != want[i].k || string(v) != want[i].v {
			t.Fatalf("entry %d: %q=%q (%v), want %q=%q", i, c.Key(), v, err, want[i].k, want[i].v)
		}
		i++
	}
	if c.Err() != nil || i != len(want) {
		t.Fatalf("scan ended at %d/%d: %v", i, len(want), c.Err())
	}
	// Backward agrees.
	c2 := tr.Cursor()
	i = len(want) - 1
	for ok := c2.Last(); ok; ok = c2.Prev() {
		v, _ := c2.Value()
		if string(c2.Key()) != want[i].k || string(v) != want[i].v {
			t.Fatalf("backward %d: %q=%q, want %q=%q", i, c2.Key(), v, want[i].k, want[i].v)
		}
		i--
	}
	if c2.Err() != nil || i != -1 {
		t.Fatalf("backward ended at %d: %v", i, c2.Err())
	}
}

// TestMergeBackwardSources pins the backward walk's candidate sources
// individually: the true predecessor living only in leaves (all
// messages below it), only in a buffer (a put above every drained
// key), and the empty-tree edge — plus loud sidecar refusal on the
// backward path.
func TestMergeBackwardSources(t *testing.T) {
	cfg := node.Config{PageSize: 4096, GroupTarget: 16}
	mb := newMemPager()
	tr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchBuffered{}, 0, mb, nil)

	// Empty tree: backward queries answer invalid, no error.
	c := tr.Cursor()
	if c.Last() || c.Err() != nil {
		t.Fatalf("empty Last: valid=%v err=%v", c.Valid(), c.Err())
	}
	if c.SeekLT([]byte("zzz")) || c.Err() != nil {
		t.Fatalf("empty SeekLT: valid=%v err=%v", c.Valid(), c.Err())
	}

	// Fill until the tree has interior buffers, then force a full drain
	// by reading everything (drains happen on puts; instead: enough
	// puts that leaves hold the bulk, buffers the recent tail).
	oracle := map[string]string{}
	for i := 0; i < 4000; i++ {
		k := fmt.Sprintf("k%06d", i)
		if err := tr.Put([]byte(k), []byte("v")); err != nil {
			t.Fatal(err)
		}
		oracle[k] = "v"
	}
	if treeDepth(t, tr) < 2 {
		t.Fatal("harness: tree too shallow for buffered levels")
	}
	// Case A: maximum lives in the leaves (the last puts drained or
	// not, Last must find the true max either way — pin by oracle).
	c = tr.Cursor()
	if !c.Last() {
		t.Fatalf("Last: %v", c.Err())
	}
	if got, want := string(c.Key()), "k003999"; got != want {
		t.Fatalf("Last = %q want %q", got, want)
	}
	// Case B: maximum lives only in a root buffer: one put above all.
	if err := tr.Put([]byte("zzz-top"), []byte("v")); err != nil {
		t.Fatal(err)
	}
	oracle["zzz-top"] = "v"
	c = tr.Cursor()
	if !c.Last() || string(c.Key()) != "zzz-top" {
		t.Fatalf("Last after buffered put = %q (%v)", c.Key(), c.Err())
	}
	// And SeekLT bounds from both sides of it.
	if !c.SeekLT([]byte("zzz-top")) || string(c.Key()) != "k003999" {
		t.Fatalf("SeekLT(zzz-top) = %q (%v)", c.Key(), c.Err())
	}
	if !c.SeekLT([]byte("zzz-top\x00")) || string(c.Key()) != "zzz-top" {
		t.Fatalf("SeekLT(above) = %q (%v)", c.Key(), c.Err())
	}

	// Sidecar consumption, backward: link a sidecar on the root's
	// buffer holding a message NEWER-positioned than every leaf entry
	// for its key band; backward walks must read through the merged
	// view (both runs), never half the file.
	rootBuf := mb.arenaAt(tr.root)
	if node.TypeOf(rootBuf) != (node.BranchBuffered{}).Type() {
		t.Fatal("harness: root not a buffered branch")
	}
	bb := node.BranchBuffered{}
	if bufferCount(bb, &tr.cfg, rootBuf) != 0 {
		// SetSidecar binds only on an empty buffer; the put path drains
		// on pressure, so empty it directly through the node API.
		resetBuffer(bb, &tr.cfg, rootBuf)
	}
	sideID, sideBuf := mb.AllocRun(1)
	clear(sideBuf)
	node.InitSidecar(&tr.cfg, sideBuf)
	if !setSidecar(bb, &tr.cfg, rootBuf, sideBuf, sideID) {
		t.Fatal("harness: SetSidecar refused")
	}
	// One message in-page, then spill it to the sidecar with a newer
	// one: the backward walk must surface the sidecar-resident key.
	var sc node.Scratch
	if !appendMessage(bb, &tr.cfg, rootBuf, node.Msg{Op: 1, Key: []byte("zzz-via-sidecar"), Val: []byte("sv")}) {
		t.Fatal("harness: append refused")
	}
	if !spillMessage(bb, &tr.cfg, rootBuf, sideBuf, &sc, node.Msg{Op: 1, Key: []byte("zzz-top"), Val: []byte("newer")}) {
		t.Fatal("harness: spill refused")
	}
	tr.gen++ // invalidate cursors; open a fresh one
	// With SpillDepth == 0, a linked sidecar is rejected on backward walks too.
	c = tr.Cursor()
	if c.Last() || !errors.Is(c.Err(), ErrCorrupt) {
		t.Fatalf("Last over sidecar at SpillDepth=0: valid=%v err=%v, want ErrCorrupt", c.Valid(), c.Err())
	}
	tr.cfg.SpillDepth = 1
	c = tr.Cursor()
	if !c.Last() {
		t.Fatalf("Last over a sidecar-extended buffer failed: %v", c.Err())
	}
	if string(c.Key()) != "zzz-via-sidecar" {
		t.Fatalf("Last over merged runs = %q, want the sidecar-resident key", c.Key())
	}
	if !c.Prev() || string(c.Key()) != "zzz-top" {
		t.Fatalf("Prev = %q (%v), want zzz-top", c.Key(), c.Err())
	}
	if v, err := c.Value(); err != nil || string(v) != "newer" {
		t.Fatalf("in-page message must shadow the leaf entry: %q, %v", v, err)
	}
}

// countLeaves walks the tree counting leaf pages.
func countLeaves(t *testing.T, tr *Tree) int {
	t.Helper()
	var walk func(id node.UnitID) int
	walk = func(id node.UnitID) int {
		b, isLeaf, err := tr.nodePage(id)
		if err != nil {
			t.Fatal(err)
		}
		if isLeaf {
			return 1
		}
		n := 0
		kids := []node.UnitID{tr.branch.Ptr0(&tr.cfg, b)}
		decodeSeps(tr.branch, &tr.cfg, b, new([]byte), func(s node.Sep) {
			kids = append(kids, s.Ptr)
		})
		for _, k := range kids {
			n += walk(k)
		}
		return n
	}
	if tr.root == 0 {
		return 0
	}
	return walk(tr.root)
}

// TestBufferedRightEdgeDensity: drains delivering along an all-rightmost
// path split with the append-shaped pivot, so a purely ascending
// buffered workload packs leaves near-full — within a small factor of
// the plain tree's ascending build, never the ~2x of half-split leaves.
func TestBufferedRightEdgeDensity(t *testing.T) {
	cfg := node.Config{PageSize: 4096, GroupTarget: 16}
	mb := newMemPager()
	mp := newMemPager()
	buffered := NewWriter(cfg, node.LeafInterleaved{}, node.BranchBuffered{}, 0, mb, nil)
	plain := NewWriter(cfg, node.LeafInterleaved{}, node.BranchSegregated{}, 0, mp, nil)
	for i := 0; i < 30000; i++ {
		k := []byte(fmt.Sprintf("asc/%012d", i))
		v := []byte(fmt.Sprintf("value-%d", i))
		if err := buffered.Put(k, v); err != nil {
			t.Fatal(err)
		}
		if err := plain.Put(k, v); err != nil {
			t.Fatal(err)
		}
	}
	lb, lp := countLeaves(t, buffered), countLeaves(t, plain)
	if lb > lp*13/10 {
		t.Fatalf("ascending buffered build used %d leaves vs plain %d: right-edge bias lost under drains", lb, lp)
	}
}

// The right child has fewer messages but more bytes. Draining it alone
// leaves room for the incoming put beside both left-child messages.
func TestFullestByBytes(t *testing.T) {
	cfg := node.Config{PageSize: 4096, GroupTarget: 16, DrainFullest: true}
	mp := newMemPager()
	tr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchBuffered{}, 0, mp, nil)
	oracle := make(map[string]string)
	for _, k := range []string{"a", "b", "c", "d"} {
		oracle[k] = strings.Repeat(k, 1500)
	}
	if err := tr.Load(sortedSource(oracle)); err != nil {
		t.Fatal(err)
	}
	for i, k := range []string{"a", "b", "d", "c"} {
		oracle[k] = strings.Repeat(k, []int{700, 700, 1750, 1200}[i])
		if err := tr.Put([]byte(k), []byte(oracle[k])); err != nil {
			t.Fatal(err)
		}
	}
	msgs, err := tr.collectAllMsgs(tr.Root(), mp.arenaAt(tr.Root()))
	if err != nil || len(msgs) != 3 || string(msgs[0].Key) != "a" || string(msgs[1].Key) != "b" || string(msgs[2].Key) != "c" {
		t.Fatalf("expected a,b,c pending after draining d; got %d messages, err=%v", len(msgs), err)
	}
	checkOracle(t, tr, oracle, rand.New(rand.NewPCG(11, 12)))
}

// TestFullestKeptRunRefit: fat shared-prefix separators make band
// delivery splice large pivots into the draining page IN PLACE
// (non-deep), shrinking the buffer window past the kept run — the
// fallback must deliver the whole kept run down, never fail or lose a
// message. Content equality against the plain oracle proves it.
func TestFullestKeptRunRefit(t *testing.T) {
	cfg := node.Config{PageSize: 4096, GroupTarget: 16, DrainFullest: true}
	mb := newMemPager()
	mp := newMemPager()
	buffered := NewWriter(cfg, node.LeafInterleaved{}, node.BranchBuffered{}, 0, mb, nil)
	plain := NewWriter(cfg, node.LeafInterleaved{}, node.BranchSegregated{}, 0, mp, nil)
	long := strings.Repeat("x", 300)
	oracle := map[string]string{}
	put := func(k, v string) {
		t.Helper()
		if err := buffered.Put([]byte(k), []byte(v)); err != nil {
			t.Fatalf("buffered put %q: %v", k, err)
		}
		if err := plain.Put([]byte(k), []byte(v)); err != nil {
			t.Fatalf("plain put %q: %v", k, err)
		}
		oracle[k] = v
	}
	for g := 0; g < 60; g++ {
		for i := 0; i < 10; i++ {
			put(fmt.Sprintf("%03d/%s%06d", g, long, i), "v")
		}
	}
	n := 0
	for r := 0; r < 200; r++ {
		for g := 0; g < 60; g++ {
			n++
			put(fmt.Sprintf("%03d/y%05d", g, n), fmt.Sprintf("w%d", n))
		}
	}
	for k, want := range oracle {
		v, ok, err := buffered.Get([]byte(k))
		if err != nil || !ok || string(v) != want {
			t.Fatalf("%q = %q,%v,%v want %q", k, v, ok, err, want)
		}
	}
}

// TestLinkedSidecarAtZeroIsCorrupt: a buffered branch whose sidecar
// flag is set with no page behind it (a stored head of 0) is
// malformed, and the chain's readers refuse it as corrupt rather
// than read the in-page run as the whole buffer.
func TestLinkedSidecarAtZeroIsCorrupt(t *testing.T) {
	cfg := node.Config{PageSize: 4096, GroupTarget: 16}
	mb := newMemPager()
	tr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchBuffered{}, 0, mb, nil)
	for i := 0; i < 4000; i++ {
		if err := tr.Put([]byte(fmt.Sprintf("k%06d", i)), []byte("v")); err != nil {
			t.Fatal(err)
		}
	}
	rootBuf := mb.arenaAt(tr.root)
	bb := node.BranchBuffered{}
	if node.TypeOf(rootBuf) != bb.Type() {
		t.Fatal("harness: root not a buffered branch")
	}
	if bufferCount(bb, &tr.cfg, rootBuf) != 0 {
		resetBuffer(bb, &tr.cfg, rootBuf)
	}
	_, sideBuf := mb.AllocRun(1)
	clear(sideBuf)
	node.InitSidecar(&tr.cfg, sideBuf)
	if !setSidecar(bb, &tr.cfg, rootBuf, sideBuf, 0) {
		t.Fatal("harness: SetSidecar refused a head of 0")
	}
	tr.gen++
	if _, err := tr.mergedRunViewInto(tr.root, rootBuf, nil); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("view of a chain linked at unit 0 = %v, want ErrCorrupt", err)
	}
	if _, ok, err := tr.Get([]byte("k000000")); !errors.Is(err, ErrCorrupt) || ok {
		t.Fatalf("Get over a chain linked at unit 0 = (ok=%v, err=%v), want ErrCorrupt", ok, err)
	}
	c := tr.Cursor()
	if c.Last() || !errors.Is(c.Err(), ErrCorrupt) {
		t.Fatalf("Last over a chain linked at unit 0: valid=%v err=%v, want ErrCorrupt", c.Valid(), c.Err())
	}
	if _, err := tr.Delete([]byte("k000000")); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("Delete over a chain linked at unit 0 = %v, want ErrCorrupt", err)
	}
}

// TestQuiescentBranchRefusesBufferState pins the guard a separator
// push and a branch collapse run: a page holding messages, or a
// linked sidecar, refuses as corrupt with the rewrite named; an
// empty, unlinked page passes; an unbuffered tree has nothing to
// refuse. The wiring is pinned white-box — no reachable path leaves
// buffer state on an active-path page (the drain discipline), so the
// push and the collapse are called directly over a forged path whose
// branch holds a message, and each must refuse naming itself.
func TestQuiescentBranchRefusesBufferState(t *testing.T) {
	cfg := node.Config{PageSize: 4096, GroupTarget: 16, SpillDepth: 1}
	m := newMemPager()
	tr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchBuffered{}, 0, m, nil)
	l := node.BranchBuffered{}
	page := make([]byte, cfg.PageSize)
	if l.Build(&cfg, page, []node.Sep{{Key: []byte("m"), Ptr: 2}}, 1) != 1 {
		t.Fatal("build")
	}
	if err := tr.quiescentBranch(page, "test rewrite of"); err != nil {
		t.Fatalf("an empty, unlinked page refused: %v", err)
	}
	if !appendMessage(l, &cfg, page, node.Msg{Op: 1, Key: []byte("k"), Val: []byte("v")}) {
		t.Fatal("append refused")
	}
	err := tr.quiescentBranch(page, "test rewrite of")
	if !errors.Is(err, ErrCorrupt) || !strings.Contains(err.Error(), "test rewrite of a branch holding 1 buffered") {
		t.Fatalf("a page holding a message: %v", err)
	}
	l.ResetBuffer(&cfg, page)
	side := make([]byte, cfg.PageSize)
	node.InitSidecar(&cfg, side)
	if !setSidecar(l, &cfg, page, side, 7) {
		t.Fatal("link refused")
	}
	err = tr.quiescentBranch(page, "test rewrite of")
	if !errors.Is(err, ErrCorrupt) || !strings.Contains(err.Error(), "test rewrite of a sidecar-linked") {
		t.Fatalf("a sidecar-linked page: %v", err)
	}
	plain := NewWriter(cfg, node.LeafInterleaved{}, node.BranchSegregated{}, 0, m, nil)
	if err := plain.quiescentBranch(page, "test rewrite of"); err != nil {
		t.Fatalf("an unbuffered tree refused: %v", err)
	}
	// The wiring: a forged path whose branch holds a message.
	l.ResetBuffer(&cfg, page)
	if !appendMessage(l, &cfg, page, node.Msg{Op: 1, Key: []byte("k"), Val: []byte("v")}) {
		t.Fatal("append refused")
	}
	path := []level{{id: 9, idx: 0, buf: page}}
	_, err = tr.pushSep(path, 0, node.Sep{Key: []byte("q"), Ptr: 3})
	if !errors.Is(err, ErrCorrupt) || !strings.Contains(err.Error(), "separator push into a branch holding 1") {
		t.Fatalf("a push over a message-carrying branch: %v", err)
	}
	err = tr.removeEmpty(path, 2)
	if !errors.Is(err, ErrCorrupt) || !strings.Contains(err.Error(), "branch collapse over a branch holding 1") {
		t.Fatalf("a collapse over a message-carrying branch: %v", err)
	}
}

// TestBufferedCollapseToLoneLeafAppliesPlainPutAndDel exercises buffered.go's
// lone-leaf and transient empty-root (t.root == 0) collapse re-entry paths
// (enqueueRoot -> applyMsgPlain for both opPut and opDel) when drain-applied
// deletes empty every leaf below buffered puts, as well as full-tree emptying
// and re-growth.
func TestBufferedCollapseToLoneLeafAppliesPlainPutAndDel(t *testing.T) {
	for _, opKind := range []string{"put", "del", "empty-then-regrow"} {
		t.Run(opKind, func(t *testing.T) {
			mp := newMemPager()
			cfg := node.Config{
				PageSize:    4096,
				GroupTarget: 4,
				Checksums:   true,
			}
			cfg.InlineT = node.DeriveInlineT(&cfg)

			tr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchBuffered{}, 0, mp, nil)
			val := bytes.Repeat([]byte{'x'}, 180)
			const nKeys = 40
			for i := 0; i < nKeys; i++ {
				k := fmt.Appendf(nil, "k/%04d", i)
				if err := tr.Put(k, val); err != nil {
					t.Fatalf("Put %d: %v", i, err)
				}
			}

			delLimit := nKeys - 2
			if opKind == "empty-then-regrow" {
				delLimit = nKeys
			}
			for i := 0; i < delLimit; i++ {
				k := fmt.Appendf(nil, "k/%04d", i)
				if _, err := tr.Delete(k); err != nil {
					t.Fatalf("Delete %d: %v", i, err)
				}
			}
			switch opKind {
			case "put":
				bigVal := bytes.Repeat([]byte{'B'}, 9000)
				if err := tr.Put([]byte("k/9999"), bigVal); err != nil {
					t.Fatalf("Put after collapse: %v", err)
				}
				got, ok, err := tr.Get([]byte("k/9999"))
				if err != nil || !ok || !bytes.Equal(got, bigVal) {
					t.Fatalf("Get(k/9999) = (len=%d, %v, %v)", len(got), ok, err)
				}
			case "del":
				if existed, err := tr.Delete(fmt.Appendf(nil, "k/%04d", nKeys-2)); err != nil || !existed {
					t.Fatalf("Delete after collapse = (%v, %v), want (true, nil)", existed, err)
				}
			case "empty-then-regrow":
				// Force drain of the all-delete root buffer via an oversized Put,
				// then delete that key so the buffered tree reaches Root() == 0.
				bigVal := bytes.Repeat([]byte{'R'}, 9000)
				if err := tr.Put([]byte("k/sole"), bigVal); err != nil {
					t.Fatalf("Put into all-deleted buffered tree: %v", err)
				}
				if existed, err := tr.Delete([]byte("k/sole")); err != nil || !existed {
					t.Fatalf("Delete sole key = (%v, %v)", existed, err)
				}
				if tr.Root() != 0 {
					t.Fatalf("Root() = %d after deleting all keys, want 0", tr.Root())
				}
				if err := tr.Put([]byte("k/reborn"), []byte("fresh")); err != nil {
					t.Fatalf("Put after Root()==0: %v", err)
				}
			}

			tr.Touch()
			if tr.FrameUnits() != 1 {
				t.Fatalf("FrameUnits = %d, want 1", tr.FrameUnits())
			}

			c := tr.Cursor()
			var keys []string
			for ok := c.First(); ok; ok = c.Next() {
				keys = append(keys, string(c.Key()))
			}
			if err := c.Err(); err != nil {
				t.Fatalf("Cursor Err: %v", err)
			}
			c.ReleasePages()
			if len(keys) == 0 {
				t.Fatal("expected surviving keys after collapse")
			}
		})
	}
}

// TestBufferedApplyMsgPlainMissingDeleteReturnsCorrupt verifies that a buffered
// delete reaching applyMsgPlain (on either a lone-leaf or empty-root tree) for
// an entry absent from the leaf state returns ErrCorrupt rather than silently
// succeeding.
func TestBufferedApplyMsgPlainMissingDeleteReturnsCorrupt(t *testing.T) {
	mp := newMemPager()
	cfg := node.Config{
		PageSize:    4096,
		GroupTarget: 4,
		Checksums:   true,
	}
	cfg.InlineT = node.DeriveInlineT(&cfg)

	tr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchBuffered{}, 0, mp, nil)
	if err := tr.applyMsgPlain(node.Msg{Op: opDel, Key: []byte("absent-on-empty")}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("applyMsgPlain(opDel) on empty root = %v, want ErrCorrupt", err)
	}
	if err := tr.Put([]byte("present"), []byte("v")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if err := tr.applyMsgPlain(node.Msg{Op: opDel, Key: []byte("absent-on-leaf")}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("applyMsgPlain(opDel) on lone leaf = %v, want ErrCorrupt", err)
	}
}
