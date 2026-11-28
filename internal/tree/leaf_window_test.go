package tree

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/greatliontech/pando/internal/node"
)

// TestLeafDecodePathsAgree: the two decode sinks (Cursor.decodeGrpN
// and mergeCursor.decodeLeafGroup) are deliberate twins — a shared
// extraction measured +3-7% on the seek floor — so their equivalence
// is enforced here instead: every leaf page of a mixed-shape tree
// (inline keys, extent-backed keys, inline and extent values) decodes
// identically through both paths, group by group.
func TestLeafDecodePathsAgree(t *testing.T) {
	for _, lc := range layoutCases() {
		t.Run(lc.name, func(t *testing.T) {
			cfg := node.Config{PageSize: 4096, GroupTarget: 16, InlineT: 64}
			m := newMemPager()
			tr := NewWriter(cfg, lc.leaf, lc.branch, 0, m, nil)
			for i := 0; i < 800; i++ {
				var k, v string
				switch i % 4 {
				case 0:
					k = fmt.Sprintf("plain/%06d", i)
					v = fmt.Sprintf("v%d", i)
				case 1:
					k = fmt.Sprintf("bigv/%06d", i)
					v = string(make([]byte, 2500))
				case 2:
					k = fmt.Sprintf("bigk/%06d/", i) + string(bytes.Repeat([]byte{byte(i)}, 110))
					v = "kv"
				case 3:
					// Key extent AND value extent on one entry.
					k = "deep/" + string(bytes.Repeat([]byte{0x5A}, 90)) + fmt.Sprintf("/%06d", i)
					v = string(make([]byte, 2200))
				}
				if err := tr.Put([]byte(k), []byte(v)); err != nil {
					t.Fatal(err)
				}
			}
			m.commitAll()
			rd := NewWriter(cfg, lc.leaf, lc.branch, tr.Root(), m, nil)
			leaves := 0
			bothExtents := 0
			var walkErr error
			err := rd.Reach(func(id node.UnitID, units int) {
				b := rd.r.Run(id, units)
				if b == nil || node.TypeOf(b) != rd.leaf.Type() || walkErr != nil {
					return
				}
				leaves++
				nG := node.Groups(b)
				// Plain path.
				c := &Cursor{t: rd, gen: rd.gen}
				if !c.enterLeaf(id) {
					walkErr = c.err
					return
				}
				// Merge path.
				mc := &mergeCursor{t: rd, gen: rd.gen}
				mc.leafPage, mc.nGrps = b, nG
				for g := 0; g < nG; g++ {
					if !c.decodeGrpN(g, 1) {
						walkErr = c.err
						return
					}
					if !mc.decodeLeafGroup(g) {
						walkErr = mc.err
						return
					}
					if len(c.ents) != len(mc.ents) {
						walkErr = fmt.Errorf("leaf %d group %d: %d vs %d entries", id, g, len(c.ents), len(mc.ents))
						return
					}
					for i := range c.ents {
						if c.ents[i].hasVE && c.ents[i].kl > 64 {
							bothExtents++
						}
						if !bytes.Equal(c.key(i), mc.entKey(i)) {
							walkErr = fmt.Errorf("leaf %d group %d entry %d: key %q vs %q", id, g, i, c.key(i), mc.entKey(i))
							return
						}
						ce, me := c.ents[i], mc.ents[i]
						if ce.hasVE != me.hasVE || ce.ve != me.ve || !bytes.Equal(ce.val, me.val) {
							walkErr = fmt.Errorf("leaf %d group %d entry %d: value mismatch", id, g, i)
							return
						}
					}
				}
			}, func(node.UnitID, int) {})
			if err != nil {
				t.Fatal(err)
			}
			if walkErr != nil {
				t.Fatal(walkErr)
			}
			if leaves == 0 {
				t.Fatal("fixture produced no leaves")
			}
			// Vacuity check for case 3's claim: entries carrying BOTH a
			// key extent (kl past the inline threshold) and a value
			// extent must actually appear.
			if bothExtents == 0 {
				t.Fatal("fixture: no entry with both key and value extents")
			}
		})
	}
}
