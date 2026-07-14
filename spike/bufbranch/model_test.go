package bufbranch

import "testing"

// TestModelConservation: every message reaches a leaf exactly once, plain
// and buffered alike, and the runs are deterministic.
func TestModelConservation(t *testing.T) {
	s := Postings(300)
	for _, cfg := range []ModelCfg{
		{Name: "plain", LeafCap: 60, Fanout: 100, BufCap: 0},
		{Name: "inpage", LeafCap: 60, Fanout: 100, BufCap: 39},
		{Name: "spill", LeafCap: 60, Fanout: 100, BufCap: 154},
	} {
		a := RunModel(s, cfg)
		b := RunModel(s, cfg)
		if a != b {
			t.Fatalf("%s: nondeterministic model run", cfg.Name)
		}
		if a.Applied != a.Msgs {
			t.Fatalf("%s: applied %d of %d messages", cfg.Name, a.Applied, a.Msgs)
		}
		if a.TotalEvents == 0 || a.LeafEvents == 0 {
			t.Fatalf("%s: degenerate event counts %+v", cfg.Name, a)
		}
	}
}

// TestModelSanity pins two DIRECTIONAL behaviors, not a universal law:
// large buffers batch scattered streams below plain's leaf events — but a
// SMALL buffer on a BURST-LOCAL stream legitimately dirties MORE leaves
// than plain (drain boundaries straddle bursts), which is the genuine
// mechanism behind geo's net-negative and is pinned here as intentional.
func TestModelSanity(t *testing.T) {
	s := Postings(600)
	plain := RunModel(s, ModelCfg{LeafCap: 60, Fanout: 100, BufCap: 0})
	buf := RunModel(s, ModelCfg{LeafCap: 60, Fanout: 100, BufCap: 154})
	if buf.LeafEvents > plain.LeafEvents {
		t.Fatalf("large buffer dirties more leaves than plain on scattered stream: %d > %d",
			buf.LeafEvents, plain.LeafEvents)
	}
	g := GeoCovers(4000)
	gPlain := RunModel(g, ModelCfg{LeafCap: 60, Fanout: 100, BufCap: 0})
	gBuf := RunModel(g, ModelCfg{LeafCap: 60, Fanout: 100, BufCap: 39})
	if gBuf.LeafEvents <= gPlain.LeafEvents {
		t.Fatalf("expected burst-straddling overshoot on geo/smallbuf: %d <= %d",
			gBuf.LeafEvents, gPlain.LeafEvents)
	}
}

// TestModelResults logs the decision table: write-amplification of plain
// vs buffered configurations across the three consumer streams.
//
// The C/F (epsilon) law, stated precisely: leaf events are set by level-1
// drain batching, so configurations with equal C/F produce NEAR-equal
// leaf-event counts for scattered streams (inpage77/F50 vs spill154/F100,
// both C/F=1.54: within 0.2-0.8%) while clustered streams diverge (geo
// 4-12%) — an approximate law for uniform scatter, never an identity.
func TestModelResults(t *testing.T) {
	cfgs := []ModelCfg{
		{Name: "plain", LeafCap: 60, Fanout: 100, BufCap: 0},
		{Name: "inpage39", LeafCap: 60, Fanout: 100, BufCap: 39},
		{Name: "inpage77", LeafCap: 60, Fanout: 50, BufCap: 77},
		{Name: "spill154", LeafCap: 60, Fanout: 100, BufCap: 154},
		// Stage A measured spill capacity ~152 at separator load 50: the
		// epsilon dial C/F=3, the deepest measured point.
		{Name: "spill152/f50", LeafCap: 60, Fanout: 50, BufCap: 152},
		// Pessimistic bound: spill's sidecar is a second page the base
		// accounting does not price; this row doubles every buffered-node
		// event. The true spill cost lies between the spill rows and these.
		{Name: "spill154-2x", LeafCap: 60, Fanout: 100, BufCap: 154, SidecarBound: true},
		{Name: "spill152/f50-2x", LeafCap: 60, Fanout: 50, BufCap: 152, SidecarBound: true},
	}
	for _, s := range Streams() {
		var plainTotal int
		for _, cfg := range cfgs {
			r := RunModel(s, cfg)
			if cfg.BufCap == 0 {
				plainTotal = r.TotalEvents
			}
			ratio := float64(r.TotalEvents) / float64(plainTotal)
			t.Logf("%-10s %-9s msgs %6d  leaf-ev %7d  node-ev %7d  total %7d  vs-plain %.3f  ev/msg %.3f",
				s.Name, cfg.Name, r.Msgs, r.LeafEvents, r.NodeEvents, r.TotalEvents,
				ratio, float64(r.TotalEvents)/float64(r.Msgs))
		}
	}
}
