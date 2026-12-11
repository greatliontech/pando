package pando

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"testing"
)

// TestPrefixEndCarriesPastTrailingFF pins the exclusive bound's carry:
// trailing 0xFF bytes drop and the first lower byte increments, an
// all-0xFF or empty prefix has no bound (nil), and the result never
// aliases the prefix.
func TestPrefixEndCarriesPastTrailingFF(t *testing.T) {
	for _, c := range []struct{ prefix, want []byte }{
		{[]byte("a"), []byte("b")},
		{[]byte("a\xff"), []byte("b")},
		{[]byte("ab\xff\xff"), []byte("ac")},
		{[]byte("\x00\xff"), []byte("\x01")},
		{[]byte("\xfe\xff\xff"), []byte("\xff")},
		{[]byte("\xff"), nil},
		{[]byte("\xff\xff"), nil},
		{[]byte{}, nil},
		{nil, nil},
	} {
		in := append([]byte(nil), c.prefix...)
		got := PrefixEnd(in)
		if !bytes.Equal(got, c.want) || (c.want == nil) != (got == nil) {
			t.Errorf("PrefixEnd(%q) = %#v, want %#v", c.prefix, got, c.want)
		}
		if !bytes.Equal(in, c.prefix) {
			t.Errorf("PrefixEnd(%q) wrote into its argument: %q", c.prefix, in)
		}
	}
}

func TestPublicCursorSetBoundsAndSetPrefix(t *testing.T) {
	ctx := context.Background()
	encKey := func(logical string, ts uint64) []byte {
		b := make([]byte, len(logical)+8)
		copy(b, logical)
		binary.BigEndian.PutUint64(b[len(logical):], ^ts)
		return b
	}
	sfx := func(ts uint64) []byte {
		var b [8]byte
		binary.BigEndian.PutUint64(b[:], ^ts)
		return b[:]
	}

	for _, br := range []BranchLayout{BranchPlain, BranchSegregated, BranchBuffered} {
		t.Run(fmt.Sprintf("branch=%d", br), func(t *testing.T) {
			db, err := Create("", Options{Memory: true}, func(tx *Tx) error {
				kv, err := tx.CreateTree("kv", TreeConfig{Leaf: LeafSegregated, Branch: br})
				if err != nil {
					return err
				}
				for _, k := range []string{"", "a\xff", "a\xff\x00", "b", "user:alice", "user:bob", "user:carol", "user;next", "\xff\x01", "\xff\xff", "\xff\xff\x00"} {
					if err := kv.Put([]byte(k), []byte("v:"+k)); err != nil {
						return err
					}
				}
				mvcc, err := tx.CreateTree("mvcc", TreeConfig{
					Leaf:        LeafSegregated,
					Branch:      br,
					SuffixWidth: 8,
				})
				if err != nil {
					return err
				}
				for _, u := range []string{"acct:1", "acct:2", "other:1"} {
					for _, ts := range []uint64{5, 10, 20} {
						if err := mvcc.Put(encKey(u, ts), fmt.Appendf(nil, "%s@%d", u, ts)); err != nil {
							return err
						}
					}
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()

			// 1. SetPrefix, SetBounds, all-0xFF prefix, and pooled-cursor non-leakage across Views.
			if err := db.View(func(tx *Tx) error {
				kv, err := tx.Tree("kv")
				if err != nil {
					return err
				}
				c := kv.Cursor()
				pfx := []byte("user:")
				c.SetPrefix(pfx)
				pfx[0] = 'X' // mutate caller slice after SetPrefix
				var got []string
				for ok := c.First(); ok; ok = c.Next() {
					got = append(got, string(c.Key()))
				}
				if err := c.Err(); err != nil {
					return err
				}
				if want := []string{"user:alice", "user:bob", "user:carol"}; !slices.Equal(got, want) {
					return fmt.Errorf("SetPrefix forward = %q, want %q", got, want)
				}

				// Reverse on bounded range [user:alice, user:carol) excludes user:carol.
				got = got[:0]
				c.SetBounds([]byte("user:alice"), []byte("user:carol"))
				for ok := c.Last(); ok; ok = c.Prev() {
					got = append(got, string(c.Key()))
				}
				if err := c.Err(); err != nil {
					return err
				}
				if want := []string{"user:bob", "user:alice"}; !slices.Equal(got, want) {
					return fmt.Errorf("SetBounds reverse = %q, want %q", got, want)
				}

				// All-0xFF prefix leaves upper bound open.
				got = got[:0]
				c.SetPrefix([]byte{0xff, 0xff})
				for ok := c.First(); ok; ok = c.Next() {
					got = append(got, string(c.Key()))
				}
				if want := []string{"\xff\xff", "\xff\xff\x00"}; !slices.Equal(got, want) {
					return fmt.Errorf("SetPrefix(\\xff\\xff) = %q, want %q", got, want)
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}

			// Next View borrows the pooled cursor from txPool: prior SetPrefix MUST NOT leak!
			if err := db.View(func(tx *Tx) error {
				kv, err := tx.Tree("kv")
				if err != nil {
					return err
				}
				c := kv.Cursor()
				n := 0
				for ok := c.First(); ok; ok = c.Next() {
					n++
				}
				if n != 11 {
					return fmt.Errorf("pooled cursor leaked bounds: scanned %d of 11 keys", n)
				}
				return c.Err()
			}); err != nil {
				t.Fatal(err)
			}

			// 2. Orthogonal SetPrefix + SetSuffixBounds + NextLogical in Snapshot.View,
			// and zero-allocation warm View prefix scans.
			snap, err := db.Snapshot()
			if err != nil {
				t.Fatal(err)
			}
			defer snap.Close()

			if err := snap.View(func(tx *Tx) error {
				mvcc, err := tx.Tree("mvcc")
				if err != nil {
					return err
				}
				c := mvcc.Cursor()
				c.SetPrefix([]byte("acct:"))
				c.SetSuffixBounds(sfx(15), nil) // ts <= 15
				var vals []string
				for ok := c.First(); ok; ok = c.NextLogical() {
					v, err := c.Value()
					if err != nil {
						return err
					}
					vals = append(vals, string(v))
				}
				if err := c.Err(); err != nil {
					return err
				}
				if want := []string{"acct:1@10", "acct:2@10"}; !slices.Equal(vals, want) {
					return fmt.Errorf("SetPrefix+SetSuffixBounds+NextLogical = %q, want %q", vals, want)
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}

			userPfx := []byte("user:")
			boundLo, boundHi := []byte("user:alice"), []byte("user:carol")
			if err := db.View(func(tx *Tx) error {
				kv, err := tx.Tree("kv")
				if err != nil {
					return err
				}
				c := kv.Cursor()
				innerAllocs := testing.AllocsPerRun(50, func() {
					c.SetPrefix(userPfx)
					for ok := c.First(); ok; ok = c.Next() {
						_, _ = c.Value()
					}
					c.SetBounds(boundLo, boundHi)
					for ok := c.Last(); ok; ok = c.Prev() {
						_, _ = c.Value()
					}
				})
				if innerAllocs != 0 {
					return fmt.Errorf("in-view SetPrefix/SetBounds allocs = %v, want 0", innerAllocs)
				}
				return c.Err()
			}); err != nil {
				t.Fatal(err)
			}
			if !freshHandles {
				allocs := testing.AllocsPerRun(50, func() {
					if err := db.View(func(tx *Tx) error {
						kv, err := tx.Tree("kv")
						if err != nil {
							return err
						}
						c := kv.Cursor()
						c.SetPrefix(userPfx)
						for ok := c.First(); ok; ok = c.Next() {
							_, _ = c.Value()
						}
						return c.Err()
					}); err != nil {
						t.Fatal(err)
					}
				})
				if allocs != 0 {
					t.Fatalf("warm db.View SetPrefix allocs = %v, want 0", allocs)
				}
			}

			// 3. Tree mutation invalidates bounded cursor and SetPrefix/SetBounds do not revive it.
			if err := db.Update(ctx, func(tx *Tx) error {
				kv, err := tx.Tree("kv")
				if err != nil {
					return err
				}
				c := kv.Cursor()
				c.SetPrefix([]byte("user:"))
				if !c.First() {
					return errors.New("expected First to succeed")
				}
				if err := kv.Put([]byte("user:dave"), []byte("v:user:dave")); err != nil {
					return err
				}
				c.SetPrefix([]byte("user:"))
				if c.Valid() || !errors.Is(c.Err(), ErrCursorInvalidated) || c.First() {
					return fmt.Errorf("bounded cursor survived mutation: valid=%v err=%v", c.Valid(), c.Err())
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		})
	}
}
