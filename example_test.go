package pando_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"log"
	"os"
	"path/filepath"

	"github.com/greatliontech/pando"
)

func ExampleOpenOrCreate() {
	dir, err := os.MkdirTemp("", "pando-example-*")
	if err != nil {
		log.Fatal(err)
	}
	defer os.RemoveAll(dir)

	db, err := pando.OpenOrCreate(filepath.Join(dir, "app.pando"), pando.Options{}, func(tx *pando.Tx) error {
		_, err := tx.CreateTree("users", pando.TreeConfig{})
		return err
	})
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	ctx := context.Background()
	if err := db.Update(ctx, func(tx *pando.Tx) error {
		users, err := tx.Tree("users")
		if err != nil {
			return err
		}
		if err := users.Put([]byte("user:alice"), []byte("admin")); err != nil {
			return err
		}
		if err := users.Put([]byte("user:bob"), []byte("member")); err != nil {
			return err
		}
		return users.Put([]byte("other:key"), []byte("ignored"))
	}); err != nil {
		log.Fatal(err)
	}

	if err := db.View(func(tx *pando.Tx) error {
		users, err := tx.Tree("users")
		if err != nil {
			return err
		}
		c := users.Cursor()
		c.SetPrefix([]byte("user:"))
		for ok := c.First(); ok; ok = c.Next() {
			val, err := c.Value()
			if err != nil {
				return err
			}
			fmt.Printf("%s=%s\n", c.Key(), val)
		}
		return c.Err()
	}); err != nil {
		log.Fatal(err)
	}

	// Output:
	// user:alice=admin
	// user:bob=member
}

func ExampleCreate_memory() {
	db, err := pando.Create("", pando.Options{Memory: true}, func(tx *pando.Tx) error {
		tr, err := tx.CreateTree("kv", pando.TreeConfig{
			Leaf:     pando.LeafSegregated,
			Branch:   pando.BranchSegregated,
			NodeSize: pando.Node8KiB,
		})
		if err != nil {
			return err
		}
		return tr.Put([]byte("hello"), []byte("world"))
	})
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	if err := db.View(func(tx *pando.Tx) error {
		tr, err := tx.Tree("kv")
		if err != nil {
			return err
		}
		val, ok, err := tr.Get([]byte("hello"))
		if err != nil {
			return err
		}
		fmt.Printf("%v %s (node=%dB)\n", ok, val, tr.Config().NodeSize.Bytes())
		return nil
	}); err != nil {
		log.Fatal(err)
	}

	// Output:
	// true world (node=8192B)
}

func ExampleDB_UpdateScoped() {
	db, err := pando.Create("", pando.Options{Memory: true}, func(tx *pando.Tx) error {
		if _, err := tx.CreateTree("orders", pando.TreeConfig{}); err != nil {
			return err
		}
		_, err := tx.CreateTree("inventory", pando.TreeConfig{})
		return err
	})
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	// Scoped writes to disjoint trees can execute concurrently within one batch.
	ctx := context.Background()
	if err := db.UpdateScoped(ctx, []string{"orders"}, func(tx *pando.Tx) error {
		orders, err := tx.Tree("orders")
		if err != nil {
			return err
		}
		return orders.Put([]byte("order-1"), []byte("paid"))
	}); err != nil {
		log.Fatal(err)
	}

	if err := db.View(func(tx *pando.Tx) error {
		orders, err := tx.Tree("orders")
		if err != nil {
			return err
		}
		val, _, err := orders.Get([]byte("order-1"))
		if err != nil {
			return err
		}
		fmt.Println(string(val))
		return nil
	}); err != nil {
		log.Fatal(err)
	}

	// Output:
	// paid
}

func ExampleDB_Snapshot() {
	dir, err := os.MkdirTemp("", "pando-snap-*")
	if err != nil {
		log.Fatal(err)
	}
	defer os.RemoveAll(dir)

	db, err := pando.Create("", pando.Options{Memory: true}, func(tx *pando.Tx) error {
		tr, err := tx.CreateTree("state", pando.TreeConfig{})
		if err != nil {
			return err
		}
		return tr.Put([]byte("version"), []byte("v1"))
	})
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	snap, err := db.Snapshot()
	if err != nil {
		log.Fatal(err)
	}
	defer snap.Close()

	// Concurrent updates do not affect the pinned snapshot.
	ctx := context.Background()
	if err := db.Update(ctx, func(tx *pando.Tx) error {
		tr, err := tx.Tree("state")
		if err != nil {
			return err
		}
		return tr.Put([]byte("version"), []byte("v2"))
	}); err != nil {
		log.Fatal(err)
	}

	// Export the pinned snapshot online to a standalone file on disk.
	backupPath := filepath.Join(dir, "backup.pando")
	if err := snap.CloneTo(ctx, backupPath); err != nil {
		log.Fatal(err)
	}

	backup, err := pando.Open(backupPath, pando.Options{ReadOnly: true})
	if err != nil {
		log.Fatal(err)
	}
	defer backup.Close()

	if err := backup.View(func(tx *pando.Tx) error {
		tr, err := tx.Tree("state")
		if err != nil {
			return err
		}
		val, _, err := tr.Get([]byte("version"))
		if err != nil {
			return err
		}
		fmt.Println("backup:", string(val))
		return nil
	}); err != nil {
		log.Fatal(err)
	}

	// Output:
	// backup: v1
}

func ExampleCursor_SetSuffixBounds() {
	// Encode descending 8-byte timestamps (^ts) as a fixed trailing version suffix
	// so the newest version of each logical key sorts first.
	encodeKey := func(logical string, ts uint64) []byte {
		k := make([]byte, len(logical)+8)
		copy(k, logical)
		binary.BigEndian.PutUint64(k[len(logical):], ^ts)
		return k
	}
	suffix := func(ts uint64) []byte {
		var b [8]byte
		binary.BigEndian.PutUint64(b[:], ^ts)
		return b[:]
	}

	db, err := pando.Create("", pando.Options{Memory: true}, func(tx *pando.Tx) error {
		tr, err := tx.CreateTree("rows", pando.TreeConfig{SuffixWidth: 8})
		if err != nil {
			return err
		}
		if err := tr.Put(encodeKey("a", 5), []byte("a@5")); err != nil {
			return err
		}
		if err := tr.Put(encodeKey("a", 10), []byte("a@10")); err != nil {
			return err
		}
		if err := tr.Put(encodeKey("a", 20), []byte("a@20")); err != nil {
			return err
		}
		return tr.Put(encodeKey("b", 15), []byte("b@15"))
	})
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	// Read only versions with ts <= 15 (inverted suffix >= ^15), collapsing to the
	// newest visible version per logical key with NextLogical.
	if err := db.View(func(tx *pando.Tx) error {
		tr, err := tx.Tree("rows")
		if err != nil {
			return err
		}
		c := tr.Cursor()
		c.SetSuffixBounds(suffix(15), nil)
		for ok := c.First(); ok; ok = c.NextLogical() {
			val, err := c.Value()
			if err != nil {
				return err
			}
			fmt.Println(string(val))
		}
		return c.Err()
	}); err != nil {
		log.Fatal(err)
	}

	// Output:
	// a@10
	// b@15
}

func ExampleCursor_SetBounds() {
	db, err := pando.Create("", pando.Options{Memory: true}, func(tx *pando.Tx) error {
		tr, err := tx.CreateTree("events", pando.TreeConfig{})
		if err != nil {
			return err
		}
		for _, k := range []string{"2026-01", "2026-02", "2026-03", "2026-04"} {
			if err := tr.Put([]byte(k), []byte("ok")); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	if err := db.View(func(tx *pando.Tx) error {
		tr, err := tx.Tree("events")
		if err != nil {
			return err
		}
		c := tr.Cursor()
		c.SetBounds([]byte("2026-02"), []byte("2026-04"))
		for ok := c.First(); ok; ok = c.Next() {
			fmt.Println(string(c.Key()))
		}
		return c.Err()
	}); err != nil {
		log.Fatal(err)
	}

	// Output:
	// 2026-02
	// 2026-03
}

func ExampleTree_Load() {
	db, err := pando.Create("", pando.Options{Memory: true}, func(tx *pando.Tx) error {
		tr, err := tx.CreateTree("sorted", pando.TreeConfig{})
		if err != nil {
			return err
		}
		items := [][2]string{{"k1", "v1"}, {"k2", "v2"}, {"k3", "v3"}}
		i := 0
		return tr.Load(func() (key, val []byte, ok bool, err error) {
			if i >= len(items) {
				return nil, nil, false, nil
			}
			pair := items[i]
			i++
			return []byte(pair[0]), []byte(pair[1]), true, nil
		})
	})
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	if err := db.View(func(tx *pando.Tx) error {
		tr, err := tx.Tree("sorted")
		if err != nil {
			return err
		}
		c := tr.Cursor()
		for ok := c.First(); ok; ok = c.Next() {
			v, err := c.Value()
			if err != nil {
				return err
			}
			fmt.Printf("%s=%s\n", c.Key(), v)
		}
		return c.Err()
	}); err != nil {
		log.Fatal(err)
	}

	// Output:
	// k1=v1
	// k2=v2
	// k3=v3
}

func ExampleCreate_encrypted() {
	// Use a random 32-byte key from crypto/rand in production.
	key := bytes.Repeat([]byte{0x42}, 32)
	db, err := pando.Create("", pando.Options{
		Memory:        true,
		EncryptionKey: key,
	}, func(tx *pando.Tx) error {
		tr, err := tx.CreateTree("secrets", pando.TreeConfig{})
		if err != nil {
			return err
		}
		return tr.Put([]byte("token"), []byte("s3cr3t"))
	})
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	if err := db.View(func(tx *pando.Tx) error {
		tr, err := tx.Tree("secrets")
		if err != nil {
			return err
		}
		val, _, err := tr.Get([]byte("token"))
		if err != nil {
			return err
		}
		fmt.Println(string(val))
		return nil
	}); err != nil {
		log.Fatal(err)
	}

	// Output:
	// s3cr3t
}
