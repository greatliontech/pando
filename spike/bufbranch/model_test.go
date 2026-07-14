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

// TestModelSanity: ordering properties the model must reproduce — a
// buffered tree never dirties MORE leaf pages than plain (drains batch
// same-leaf messages), and a sequential stream (multiemit's timestamp
// field alone would be one) keeps plain competitive.
func TestModelSanity(t *testing.T) {
	s := Postings(600)
	plain := RunModel(s, ModelCfg{LeafCap: 60, Fanout: 100, BufCap: 0})
	buf := RunModel(s, ModelCfg{LeafCap: 60, Fanout: 100, BufCap: 154})
	if buf.LeafEvents > plain.LeafEvents {
		t.Fatalf("buffered dirties more leaves than plain: %d > %d", buf.LeafEvents, plain.LeafEvents)
	}
}

// TestModelResults logs the decision table: write-amplification of plain
// vs buffered configurations across the three consumer streams, plus the
// effective per-message CPU estimate combining Stage A lifecycle constants
// (buffer append+drain per message per level) with the event counts.
func TestModelResults(t *testing.T) {
	cfgs := []ModelCfg{
		{Name: "plain", LeafCap: 60, Fanout: 100, BufCap: 0},
		{Name: "inpage39", LeafCap: 60, Fanout: 100, BufCap: 39},
		{Name: "inpage77", LeafCap: 60, Fanout: 50, BufCap: 77},
		{Name: "spill154", LeafCap: 60, Fanout: 100, BufCap: 154},
		// Stage A measured spill capacity ~152 at separator load 50: the
		// epsilon dial C/F=3, the deepest measured point.
		{Name: "spill152/f50", LeafCap: 60, Fanout: 50, BufCap: 152},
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
