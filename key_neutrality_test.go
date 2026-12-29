package pando

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"slices"
	"testing"

	"github.com/greatliontech/pando/internal/node"
)

// neutralityInput is a decoded fuzz input: the tree's shape, the keys
// put, and a mask naming which of them a second transaction deletes.
type neutralityInput struct {
	cfg     TreeConfig
	keys    [][]byte
	delMask byte // bit i%7 set: keys[i] is deleted after the put
}

// neutralityDecode reads a fuzz input: byte 0 selects the suffix width
// (0, 4 or 8); byte 1 the leaf layout (bit 0), the branch layout
// (bits 1–7 mod 3) and the group target (bits 3–7 mod 15, 2–16) — the
// fields overlap, and every combination stays reachable because the
// branch field varies with the low bits the target ignores; byte 2
// the delete mask (bits 0–6); then length-prefixed keys — a length
// byte, 255 escaping to a two-byte length so keys outgrow the inline
// threshold (~2000 bytes at 4 KiB nodes) and their suffixes land in
// extents — each clamped at the input's end. So every byte value,
// prefix chains, equal-length neighbours, keys shorter than the width,
// version runs that outgrow a group, key sets that split leaves, keys
// whose tails live in extents, and deletes that mask entries under a
// buffered branch all arise.
func neutralityDecode(data []byte) (in neutralityInput) {
	if len(data) < 3 {
		return in
	}
	in.cfg.SuffixWidth = []int{0, 4, 8}[int(data[0])%3]
	in.cfg.Leaf = []LeafLayout{LeafSegregated, LeafInterleaved}[int(data[1]&1)]
	in.cfg.Branch = []BranchLayout{BranchPlain, BranchSegregated, BranchBuffered}[int(data[1]>>1)%3]
	in.cfg.GroupTarget = 2 + int(data[1]>>3)%15
	in.delMask = data[2]
	seen := map[string]bool{}
	for i := 3; i < len(data) && len(in.keys) < 64; {
		n := int(data[i])
		i++
		if n == 255 && i+1 < len(data) {
			n = int(data[i]) | int(data[i+1])<<8
			i += 2
			n = min(n, 4096)
		}
		end := min(i+n, len(data))
		k := bytes.Clone(data[i:end])
		i = end
		if !seen[string(k)] {
			seen[string(k)] = true
			in.keys = append(in.keys, k)
		}
	}
	return in
}

// neutralitySeed encodes a shape and keys as a fuzz input.
func neutralitySeed(width, shape, delMask byte, keys ...[]byte) []byte {
	in := []byte{width, shape, delMask}
	for _, k := range keys {
		if len(k) >= 255 {
			in = append(in, 255, byte(len(k)), byte(len(k)>>8))
		} else {
			in = append(in, byte(len(k)))
		}
		in = append(in, k...)
	}
	return in
}

// neutralityValue is a key's inline stored value: short (34 bytes, so
// overflow units are attributable solely to key extents) yet distinct
// across keys differing only in a trailing extent byte.
func neutralityValue(k []byte) []byte {
	sum := sha256.Sum256(k)
	out := make([]byte, 2+len(sum))
	out[0] = byte(len(k))
	out[1] = byte(len(k) >> 8)
	copy(out[2:], sum[:])
	return out
}

// logicalNext is the spec's logical-key rule as an oracle: entries
// hold versions of one logical key exactly when their lengths are equal
// and their bytes before the declared suffix agree; a key shorter than
// the width is its own logical key.
func logicalNext(sorted [][]byte, i, width int) int {
	k := sorted[i]
	pl := len(k) - width
	if pl < 0 {
		pl = len(k)
	}
	for j := i + 1; j < len(sorted); j++ {
		if len(sorted[j]) != len(k) || !bytes.Equal(sorted[j][:pl], k[:pl]) {
			return j
		}
	}
	return len(sorted)
}

// FuzzKeyNeutrality quantifies REQ-core-key-neutrality over arbitrary
// key bytes: whatever the bytes — zeros, 0xFF, prefix chains, bytes
// that look like encodings or clocks — the engine orders keys by
// byte-lexicographic comparison alone, serves every key back with its
// value, positions SeekGE/SeekLT by that order, and groups versions
// only by the declared suffix width's rule; nothing is dropped, merged
// or reordered by the content of a key.
func FuzzKeyNeutrality(f *testing.F) {
	// Prefix chains and byte extremes, no suffix, the default shape.
	f.Add(neutralitySeed(0, 0, 0, []byte("a"), []byte("ab"), []byte("abc"), nil, []byte{0x00}, []byte{0xff}, []byte{0xff, 0x00}))
	// Width 8: versions of one logical key beside a longer key sharing
	// its bytes and keys shorter than the width; interleaved leaf,
	// plain branch, groups of two.
	f.Add(neutralitySeed(2, 0x01|0x00<<1|0x00<<3, 0,
		append([]byte("key"), 0, 0, 0, 0, 0, 0, 1), append([]byte("key"), 0, 0, 0, 0, 0, 0, 2),
		append([]byte("key"), 0, 0, 0, 0, 0, 0, 0, 1), []byte("key"), []byte("ke")))
	// Width 4: equal-length neighbours differing in the suffix only;
	// segregated leaf, segregated branch.
	f.Add(neutralitySeed(1, 0x00|0x01<<1|0x02<<3, 0, []byte{1, 2, 3, 4}, []byte{1, 2, 3, 5}, []byte{1, 2, 3, 4, 0}, []byte{1, 2, 3}))
	// Width 8: a version run of 24 same-length keys sharing a logical
	// prefix, longer than a group of two, so the walk crosses groups
	// — under the plain branch (the leaf cursor's header walk) and
	// under the buffered branch (the merge cursor's step), each leaf
	// layout once; a longer key sharing the bytes and two keys
	// shorter than the width ride along.
	run := make([][]byte, 0, 28)
	for i := 0; i < 24; i++ {
		run = append(run, append([]byte("logical-key"), 0, 0, 0, 0, 0, 0, 0, byte(i)))
	}
	// Two longer keys sharing the run's bytes: one sorting between
	// versions 0 and 1 (a delta slot), one between versions 1 and 2
	// (a group's restart slot under groups of two), so a walk that
	// takes a longer restart key for a version is caught.
	run = append(run, append([]byte("logical-kez"), 0, 0, 0, 0, 0, 0, 0, 0),
		append([]byte("logical-key"), 0, 0, 0, 0, 0, 0, 0, 0, 0),
		append([]byte("logical-key"), 0, 0, 0, 0, 0, 0, 0, 1, 0),
		[]byte("log"), []byte("lo"))
	f.Add(neutralitySeed(2, 0x00|0x00<<1|0x00<<3, 0, run...))
	f.Add(neutralitySeed(2, 0x01|0x00<<1|0x00<<3, 0, run...))
	f.Add(neutralitySeed(2, 0x01|0x02<<1|0x00<<3, 0, run...))
	f.Add(neutralitySeed(2, 0x00|0x02<<1|0x00<<3, 0, run...))
	// The same run with every third key deleted — a lone-leaf root
	// deletes in place, so these exercise the plain delete under the
	// buffered shape; the masked form needs a branch root (below).
	f.Add(neutralitySeed(2, 0x00|0x02<<1|0x00<<3, 0b0100100, run...))
	f.Add(neutralitySeed(2, 0x01|0x02<<1|0x00<<3, 0b0010010, run...))
	// 64 keys of ~200 bytes: the tree splits leaves under every layout
	// pair; width 4, interleaved leaf, buffered branch.
	wide := make([][]byte, 0, 64)
	for i := 0; i < 64; i++ {
		k := bytes.Repeat([]byte{byte(0x20 + i)}, 196)
		wide = append(wide, append(k, byte(i), byte(i>>1), 0xaa, 0x55))
	}
	f.Add(neutralitySeed(1, 0x01|0x02<<1|0x03<<3, 0, wide...))
	// The wide set under the buffered branch with a delete mask: the
	// root is a branch, so each delete is a message masking a leaf
	// entry, and the walks, the seeks beside the masked keys and the
	// logical step skip them.
	f.Add(neutralitySeed(1, 0x01|0x02<<1|0x03<<3, 0b0101010, wide...))
	f.Add(neutralitySeed(2, 0x00|0x02<<1|0x00<<3, 0b0010001, wide...))
	// The empty key alone under a buffered branch: the first
	// exploration's counterexample (the merge cursor lost it).
	f.Add(neutralitySeed(0, 'A', 0, []byte{}))
	// Keys past the inline threshold (~2000 bytes at 4 KiB nodes):
	// 2208-byte versions of one logical key, their suffix in the extent,
	// a longer key sharing the bytes, and a sibling differing only in
	// the extent — comparisons resolve through key extents; one seed
	// per branch layout, the buffered one with masked versions.
	long := make([][]byte, 0, 8)
	stem := bytes.Repeat([]byte{0x33}, 2200)
	for i := 0; i < 5; i++ {
		long = append(long, append(bytes.Clone(stem), 0, 0, 0, 0, 0, 0, 0, byte(i)))
	}
	long = append(long, append(bytes.Clone(stem), 0, 0, 0, 0, 0, 0, 0, 0, 7), append(append(bytes.Clone(stem[:2100]), 0x34), stem[2101:]...))
	f.Add(neutralitySeed(2, 0x00|0x00<<1|0x00<<3, 0, long...))
	f.Add(neutralitySeed(2, 0x01|0x01<<1|0x00<<3, 0, long...))
	f.Add(neutralitySeed(2, 0x00|0x02<<1|0x00<<3, 0b0001010, long...))
	f.Fuzz(func(t *testing.T, data []byte) {
		in := neutralityDecode(data)
		width := in.cfg.SuffixWidth
		db, _ := openTemp(t, Options{})
		defer db.Close()
		if err := db.Update(context.Background(), func(tx *Tx) error {
			tr, err := tx.CreateTree("t", in.cfg)
			if err != nil {
				return err
			}
			for _, k := range in.keys {
				if err := tr.Put(k, neutralityValue(k)); err != nil {
					return fmt.Errorf("put %x: %w", k, err)
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		var kept, deleted [][]byte
		for i, k := range in.keys {
			if in.delMask>>(i%7)&1 != 0 {
				deleted = append(deleted, k)
			} else {
				kept = append(kept, k)
			}
		}
		if len(deleted) > 0 {
			if err := db.Update(context.Background(), func(tx *Tx) error {
				tr, err := tx.Tree("t")
				if err != nil {
					return err
				}
				for _, k := range deleted {
					if ok, err := tr.Delete(k); err != nil || !ok {
						return fmt.Errorf("delete %x = %v,%v", k, ok, err)
					}
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		}
		sorted := slices.Clone(kept)
		slices.SortFunc(sorted, bytes.Compare)
		if err := db.View(func(tx *Tx) error {
			ent, err := tx.resolve("t")
			if err != nil {
				return err
			}
			ncfg := ent.cfg
			ncfg.LeafType = ent.leaf.impl.Type()
			ncfg.BranchType = ent.branch.impl.Type()
			inlineT := node.DeriveInlineT(&ncfg)
			var overflowPuts uint64
			for _, k := range in.keys {
				if len(k) > inlineT {
					overflowPuts++
				}
			}
			if overflowPuts > 0 && db.TreeStats().TreeUnitKinds["t"].Overflow < overflowPuts {
				return fmt.Errorf("overflow units = %d, want at least %d key-extent puts (inlineT=%d)", db.TreeStats().TreeUnitKinds["t"].Overflow, overflowPuts, inlineT)
			}
			tr, err := tx.Tree("t")
			if err != nil {
				return err
			}
			// Every deleted key reads absent, whatever its bytes.
			for _, k := range deleted {
				if _, ok, err := tr.Get(k); ok || err != nil {
					return fmt.Errorf("get of deleted %x = %v,%v", k, ok, err)
				}
			}
			// Every kept key reads back with its own value; a neighbour
			// that is not a key reads absent.
			for _, k := range sorted {
				v, ok, err := tr.Get(k)
				if err != nil || !ok || !bytes.Equal(v, neutralityValue(k)) {
					return fmt.Errorf("get %x = %x,%v,%v", k, v, ok, err)
				}
				probe := append(bytes.Clone(k), 0)
				if _, present := slices.BinarySearchFunc(sorted, probe, bytes.Compare); !present {
					if _, ok, err := tr.Get(probe); ok || err != nil {
						return fmt.Errorf("get of absent %x = %v,%v", probe, ok, err)
					}
				}
			}
			// Forward and backward iteration is the sorted order.
			c := tr.Cursor()
			i := 0
			for ok := c.First(); ok; ok = c.Next() {
				if i >= len(sorted) || !bytes.Equal(c.Key(), sorted[i]) {
					return fmt.Errorf("forward entry %d = %x, want %x", i, c.Key(), at(sorted, i))
				}
				if v, err := c.Value(); err != nil || !bytes.Equal(v, neutralityValue(sorted[i])) {
					return fmt.Errorf("forward value %d = %x,%v", i, v, err)
				}
				i++
			}
			if c.Err() != nil || i != len(sorted) {
				return fmt.Errorf("forward walk: %d of %d entries, err %v", i, len(sorted), c.Err())
			}
			i = len(sorted) - 1
			for ok := c.Last(); ok; ok = c.Prev() {
				if i < 0 || !bytes.Equal(c.Key(), sorted[i]) {
					return fmt.Errorf("backward entry %d = %x", i, c.Key())
				}
				i--
			}
			if c.Err() != nil || i != -1 {
				return fmt.Errorf("backward walk stopped at %d, err %v", i, c.Err())
			}
			// Seeks position by the same order, from probes on, beside
			// and off every key.
			probes := [][]byte{{}, {0xff, 0xff, 0xff}}
			for _, k := range sorted {
				probes = append(probes, k, append(bytes.Clone(k), 0), k[:len(k)/2])
			}
			// Beside and on the deleted keys too: where a masked entry
			// sits exactly at the landing.
			for _, k := range deleted {
				probes = append(probes, k, append(bytes.Clone(k), 0))
			}
			for _, p := range probes {
				ge, _ := slices.BinarySearchFunc(sorted, p, bytes.Compare)
				if ok := c.SeekGE(p); ok != (ge < len(sorted)) || (ok && !bytes.Equal(c.Key(), sorted[ge])) || c.Err() != nil {
					return fmt.Errorf("seekGE %x = %v %x (err %v), want %x", p, ok, c.Key(), c.Err(), at(sorted, ge))
				}
				lt := ge - 1
				if ok := c.SeekLT(p); ok != (lt >= 0) || (ok && !bytes.Equal(c.Key(), sorted[lt])) || c.Err() != nil {
					return fmt.Errorf("seekLT %x = %v %x (err %v), want %x", p, ok, c.Key(), c.Err(), at(sorted, lt))
				}
			}
			// Version grouping follows the declared width's rule only.
			i = 0
			if ok := c.First(); ok != (len(sorted) > 0) {
				return fmt.Errorf("first = %v over %d keys", ok, len(sorted))
			}
			for c.Valid() {
				j := logicalNext(sorted, i, width)
				ok := c.NextLogical()
				if ok != (j < len(sorted)) || (ok && !bytes.Equal(c.Key(), sorted[j])) || c.Valid() != ok {
					return fmt.Errorf("nextLogical from %x (width %d) = %v %x (valid %v), want %x", sorted[i], width, ok, c.Key(), c.Valid(), at(sorted, j))
				}
				i = j
			}
			return c.Err()
		}); err != nil {
			t.Fatal(err)
		}
	})
}

func at(s [][]byte, i int) []byte {
	if i < 0 || i >= len(s) {
		return nil
	}
	return s[i]
}

// TestBufferedTreeHoldsTheEmptyKey pins key neutrality at the key the
// merge cursor once lost: under a buffered branch, a tree holding the
// empty key — alone, and beside other keys — serves it through Get,
// First, Last, SeekGE, SeekLT and NextLogical exactly as a plain tree
// does (the plain shape runs as the reference), a nil probe being the
// empty key under either. The merge cursor took a zero-length key for
// "no candidate" and a nil probe for "unbounded".
func TestBufferedTreeHoldsTheEmptyKey(t *testing.T) {
	for _, keys := range [][][]byte{
		{{}},
		{{}, []byte("a")},
		{{}, []byte("a"), []byte("b")},
	} {
		for _, shape := range []TreeConfig{
			{Leaf: LeafSegregated, Branch: BranchBuffered},
			{Leaf: LeafInterleaved, Branch: BranchBuffered},
			{Leaf: LeafSegregated, Branch: BranchPlain},
		} {
			t.Run(fmt.Sprintf("%d-keys/leaf%d-branch%d", len(keys), shape.Leaf, shape.Branch), func(t *testing.T) {
				db, _ := openTemp(t, Options{})
				defer db.Close()
				if err := db.Update(context.Background(), func(tx *Tx) error {
					tr, err := tx.CreateTree("t", shape)
					if err != nil {
						return err
					}
					for _, k := range keys {
						if err := tr.Put(k, append([]byte("v"), k...)); err != nil {
							return err
						}
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				if err := db.View(func(tx *Tx) error {
					tr, err := tx.Tree("t")
					if err != nil {
						return err
					}
					if v, ok, err := tr.Get([]byte{}); err != nil || !ok || string(v) != "v" {
						return fmt.Errorf("get empty = %q,%v,%v", v, ok, err)
					}
					c := tr.Cursor()
					if !c.First() || len(c.Key()) != 0 || c.Key() == nil {
						return fmt.Errorf("first = %v key %v (nil %v)", c.Valid(), c.Key(), c.Key() == nil)
					}
					n := 1
					for c.Next() {
						n++
					}
					if c.Err() != nil || n != len(keys) {
						return fmt.Errorf("forward walk saw %d of %d, err %v", n, len(keys), c.Err())
					}
					if !c.Last() || !bytes.Equal(c.Key(), keys[len(keys)-1]) {
						return fmt.Errorf("last = %v %q", c.Valid(), c.Key())
					}
					n = 1
					for c.Prev() {
						n++
					}
					if c.Err() != nil || n != len(keys) {
						return fmt.Errorf("backward walk saw %d of %d, err %v", n, len(keys), c.Err())
					}
					if !c.SeekGE([]byte{}) || len(c.Key()) != 0 {
						return fmt.Errorf("seekGE empty = %v %q", c.Valid(), c.Key())
					}
					if !c.SeekLT([]byte{0}) || len(c.Key()) != 0 {
						return fmt.Errorf("seekLT {0} = %v %q", c.Valid(), c.Key())
					}
					if c.SeekLT([]byte{}) {
						return fmt.Errorf("seekLT empty landed on %q", c.Key())
					}
					// A nil probe is the empty key, under every branch.
					if c.SeekLT(nil) {
						return fmt.Errorf("seekLT nil landed on %q", c.Key())
					}
					if !c.SeekGE(nil) || len(c.Key()) != 0 {
						return fmt.Errorf("seekGE nil = %v %q", c.Valid(), c.Key())
					}
					c.First()
					if ok := c.NextLogical(); ok != (len(keys) > 1) || (ok && !bytes.Equal(c.Key(), keys[1])) {
						return fmt.Errorf("nextLogical from empty = %v %q", ok, c.Key())
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				// Deleted under a branch root — grown past one leaf first,
				// since a lone-leaf root deletes in place — the buffered
				// branch queues a delete message masking the leaf entry:
				// the empty key is gone from every walk, and the backward
				// walk terminates (a masked empty-key candidate fed back as
				// a nil bound would read as unbounded and loop).
				if err := db.Update(context.Background(), func(tx *Tx) error {
					tr, err := tx.Tree("t")
					if err != nil {
						return err
					}
					for i := 0; i < 64; i++ {
						k := append(bytes.Repeat([]byte{byte(0x80 + i)}, 196), byte(i))
						if err := tr.Put(k, []byte("w")); err != nil {
							return err
						}
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				if err := db.Update(context.Background(), func(tx *Tx) error {
					tr, err := tx.Tree("t")
					if err != nil {
						return err
					}
					_, err = tr.Delete([]byte{})
					return err
				}); err != nil {
					t.Fatal(err)
				}
				if err := db.View(func(tx *Tx) error {
					tr, err := tx.Tree("t")
					if err != nil {
						return err
					}
					if _, ok, err := tr.Get([]byte{}); ok || err != nil {
						return fmt.Errorf("deleted empty key: %v,%v", ok, err)
					}
					c := tr.Cursor()
					n := 0
					for ok := c.First(); ok; ok = c.Next() {
						if len(c.Key()) == 0 {
							return fmt.Errorf("forward walk served the deleted empty key")
						}
						n++
					}
					m := 0
					for ok := c.Last(); ok; ok = c.Prev() {
						if len(c.Key()) == 0 {
							return fmt.Errorf("backward walk served the deleted empty key")
						}
						m++
					}
					if want := len(keys) - 1 + 64; c.Err() != nil || n != want || m != want {
						return fmt.Errorf("after delete: forward %d, backward %d, want %d, err %v", n, m, want, c.Err())
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
			})
		}
	}
}
