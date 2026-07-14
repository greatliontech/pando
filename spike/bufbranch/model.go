package bufbranch

// Stage C: the tree-tier touch-count model. Not a benchmark — arithmetic
// over Stage A's measured constants. A static tree (no splits modeled; the
// keyspace is the stream's final key population) receives the stream in its
// natural bursts; the model counts DISTINCT PAGE-DIRTY EVENTS, where a page
// dirtied several times within one burst epoch counts once — the CoW/commit
// coalescing a real engine gets. The plain B+tree dirties each touched
// leaf's root path per epoch; the buffered tree accumulates messages in
// interior buffers and dirties children only on drain, so leaf touches
// amortize across the whole buffer capacity.

import (
	"bytes"
	"sort"
)

// ModelCfg is one tree configuration under simulation.
type ModelCfg struct {
	Name    string
	LeafCap int // entries per leaf page
	Fanout  int // children per interior node
	BufCap  int // messages per interior node buffer; 0 = plain B+tree
	// SidecarBound doubles buffered-node dirty events: the pessimistic
	// bound for spill configurations, whose buffer spans a second page the
	// base accounting does not price.
	SidecarBound bool
}

// ModelResult is the touch-count outcome of one (stream, config) run.
type ModelResult struct {
	Msgs        int
	LeafEvents  int // leaf-page dirty events
	NodeEvents  int // interior-page dirty events
	TotalEvents int
	Applied     int // messages that reached leaves (conservation check)
	Buffered    int // messages still in buffers at end (before final flush)
}

type simTree struct {
	cfg    ModelCfg
	leaves int
	levels int // interior levels above the leaf level
	// bufs[level] holds per-node buffered message counts routed by leaf
	// target; level 1 is the lowest interior level.
	bufs map[int]map[int][]int
	// lastEpoch[pageID] tracks epoch-merged dirty events.
	lastEpoch map[[2]int]int
	res       ModelResult
}

// pow returns f^k without overflow drama at model scales.
func pow(f, k int) int {
	out := 1
	for i := 0; i < k; i++ {
		out *= f
	}
	return out
}

func newSim(cfg ModelCfg, leaves int) *simTree {
	t := &simTree{cfg: cfg, leaves: leaves,
		bufs: map[int]map[int][]int{}, lastEpoch: map[[2]int]int{}}
	for t.levels = 1; pow(cfg.Fanout, t.levels) < leaves; t.levels++ {
	}
	return t
}

// dirty registers one page-dirty event, merged per epoch.
func (t *simTree) dirty(level, node, epoch int) {
	id := [2]int{level, node}
	if t.lastEpoch[id] == epoch+1 {
		return
	}
	t.lastEpoch[id] = epoch + 1
	if level == 0 {
		t.res.LeafEvents++
	} else {
		t.res.NodeEvents++
	}
}

// nodeAt returns the interior node index covering leaf at the given level.
func (t *simTree) nodeAt(level, leaf int) int { return leaf / pow(t.cfg.Fanout, level) }

// insertPlain: the B+tree baseline — the touched leaf and its whole root
// path dirty (path pages shared within the epoch merge away).
func (t *simTree) insertPlain(leaf, epoch int) {
	t.dirty(0, leaf, epoch)
	for l := 1; l <= t.levels; l++ {
		t.dirty(l, t.nodeAt(l, leaf), epoch)
	}
	t.res.Applied++
}

// insertBuffered: the message lands in the root's buffer; overflow drains
// the full buffer one level down (the Stage A Drain semantics), cascading.
func (t *simTree) insertBuffered(leaf, epoch int) {
	t.push(t.levels, 0, leaf, epoch)
}

func (t *simTree) push(level, node, leaf, epoch int) {
	if level == 0 {
		t.dirty(0, leaf, epoch)
		t.res.Applied++
		return
	}
	if t.bufs[level] == nil {
		t.bufs[level] = map[int][]int{}
	}
	t.dirty(level, node, epoch)
	if t.cfg.SidecarBound {
		t.dirty(level, -node-1, epoch) // phantom sidecar page, epoch-merged
	}
	t.bufs[level][node] = append(t.bufs[level][node], leaf)
	if len(t.bufs[level][node]) >= t.cfg.BufCap {
		t.drainNode(level, node, epoch)
	}
}

func (t *simTree) drainNode(level, node, epoch int) {
	// The drained node itself rewrites (stream-time drains epoch-merge
	// away with the triggering push; final-flush drains would otherwise
	// go uncounted).
	t.dirty(level, node, epoch)
	if t.cfg.SidecarBound {
		t.dirty(level, -node-1, epoch)
	}
	msgs := t.bufs[level][node]
	delete(t.bufs[level], node)
	for _, leaf := range msgs {
		t.push(level-1, t.nodeAt(level-1, leaf), leaf, epoch)
	}
}

// flushAll drains every remaining buffer (end-of-stream), top-down.
func (t *simTree) flushAll(epoch int) {
	for level := t.levels; level >= 1; level-- {
		nodes := make([]int, 0, len(t.bufs[level]))
		for n := range t.bufs[level] {
			nodes = append(nodes, n)
		}
		sort.Ints(nodes)
		for _, n := range nodes {
			t.drainNode(level, n, epoch)
		}
	}
}

// RunModel streams s through a tree of cfg and returns the touch counts.
func RunModel(s Stream, cfg ModelCfg) ModelResult {
	// Leaf assignment: rank over the final sorted key population.
	keys := make([][]byte, len(s.Msgs))
	for i, m := range s.Msgs {
		keys[i] = m.Key
	}
	sorted := append([][]byte(nil), keys...)
	sort.Slice(sorted, func(i, j int) bool { return bytes.Compare(sorted[i], sorted[j]) < 0 })
	rank := make(map[string]int, len(sorted))
	for i, k := range sorted {
		rank[string(k)] = i
	}
	leaves := (len(sorted) + cfg.LeafCap - 1) / cfg.LeafCap
	t := newSim(cfg, leaves)
	t.res.Msgs = len(s.Msgs)

	cursor := 0
	for epoch, n := range s.Bursts {
		for i := 0; i < n; i++ {
			leaf := rank[string(s.Msgs[cursor].Key)] / cfg.LeafCap
			if cfg.BufCap == 0 {
				t.insertPlain(leaf, epoch)
			} else {
				t.insertBuffered(leaf, epoch)
			}
			cursor++
		}
	}
	for _, buf := range t.bufs {
		for _, msgs := range buf {
			t.res.Buffered += len(msgs)
		}
	}
	t.flushAll(len(s.Bursts)) // count the final flush honestly
	t.res.TotalEvents = t.res.LeafEvents + t.res.NodeEvents
	return t.res
}
