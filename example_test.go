package pando_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sync"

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

func ExampleTreeConfig_buffered() {
	db, err := pando.Create("", pando.Options{Memory: true}, func(tx *pando.Tx) error {
		tr, err := tx.CreateTree("ingest", pando.TreeConfig{
			Leaf:         pando.LeafSegregated,
			Branch:       pando.BranchBuffered,
			BufferFence:  true,
			SidecarDepth: 2,
			NodeSize:     pando.Node16KiB,
		})
		if err != nil {
			return err
		}
		for i := range 4 {
			k := fmt.Appendf(nil, "evt:%02d", i)
			if err := tr.Put(k, []byte("ok")); err != nil {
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
		tr, err := tx.Tree("ingest")
		if err != nil {
			return err
		}
		cfg := tr.Config()
		fmt.Printf("buffered=%v fence=%v sidecar=%d\n",
			cfg.Branch == pando.BranchBuffered, cfg.BufferFence, cfg.SidecarDepth)
		return nil
	}); err != nil {
		log.Fatal(err)
	}

	// Output:
	// buffered=true fence=true sidecar=2
}

func ExampleDB_UpdateScoped() {
	db, err := pando.Create("", pando.Options{Memory: true}, func(tx *pando.Tx) error {
		if _, err := tx.CreateTree("app:orders", pando.TreeConfig{}); err != nil {
			return err
		}
		if _, err := tx.CreateTree("app:inventory", pando.TreeConfig{}); err != nil {
			return err
		}
		_, err := tx.CreateTree("sys:meta", pando.TreeConfig{})
		return err
	})
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	// Scoped writes to disjoint trees can execute concurrently within one batch.
	ctx := context.Background()
	var (
		wg                sync.WaitGroup
		errOrders, errInv error
	)
	wg.Add(2)
	go func() {
		defer wg.Done()
		errOrders = db.UpdateScoped(ctx, []string{"app:orders"}, func(tx *pando.Tx) error {
			orders, err := tx.Tree("app:orders")
			if err != nil {
				return err
			}
			return orders.Put([]byte("order-1"), []byte("paid"))
		})
	}()
	go func() {
		defer wg.Done()
		errInv = db.UpdateScoped(ctx, []string{"app:inventory"}, func(tx *pando.Tx) error {
			inv, err := tx.Tree("app:inventory")
			if err != nil {
				return err
			}
			return inv.Put([]byte("sku-1"), []byte("9"))
		})
	}()
	wg.Wait()
	if err := errors.Join(errOrders, errInv); err != nil {
		log.Fatal(err)
	}

	if err := db.View(func(tx *pando.Tx) error {
		pfx := []byte("app:")
		names, err := tx.Trees(pfx, pando.PrefixEnd(pfx))
		if err != nil {
			return err
		}
		orders, err := tx.Tree("app:orders")
		if err != nil {
			return err
		}
		val, _, err := orders.Get([]byte("order-1"))
		if err != nil {
			return err
		}
		fmt.Printf("trees=%v order-1=%s\n", names, val)
		return nil
	}); err != nil {
		log.Fatal(err)
	}

	// Output:
	// trees=[app:inventory app:orders] order-1=paid
}

func ExampleCursor_SetPrefix() {
	db, err := pando.Create("", pando.Options{Memory: true}, func(tx *pando.Tx) error {
		tr, err := tx.CreateTree("items", pando.TreeConfig{})
		if err != nil {
			return err
		}
		for _, k := range []string{"a/1", "b/1", "b/2", "b/3", "c/1"} {
			if err := tr.Put([]byte(k), []byte("v")); err != nil {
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
		tr, err := tx.Tree("items")
		if err != nil {
			return err
		}
		c := tr.Cursor()
		c.SetPrefix([]byte("b/"))
		for ok := c.Last(); ok; ok = c.Prev() {
			fmt.Println(string(c.Key()))
		}
		return c.Err()
	}); err != nil {
		log.Fatal(err)
	}

	// Output:
	// b/3
	// b/2
	// b/1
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

func ExampleCursor_SeekLT() {
	db, err := pando.Create("", pando.Options{Memory: true}, func(tx *pando.Tx) error {
		tr, err := tx.CreateTree("checkpoints", pando.TreeConfig{})
		if err != nil {
			return err
		}
		for _, k := range []string{"cp:010", "cp:020", "cp:030"} {
			if err := tr.Put([]byte(k), []byte("ready")); err != nil {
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
		tr, err := tx.Tree("checkpoints")
		if err != nil {
			return err
		}
		c := tr.Cursor()
		if c.SeekLT([]byte("cp:025")) {
			fmt.Println(string(c.Key()))
		}
		return c.Err()
	}); err != nil {
		log.Fatal(err)
	}

	// Output:
	// cp:020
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
		for _, item := range []struct {
			k  string
			ts uint64
			v  string
		}{
			{"acct/a", 5, "a@5"},
			{"acct/a", 10, "a@10"},
			{"acct/a", 20, "a@20"},
			{"acct/b", 15, "b@15"},
			{"other/z", 12, "z@12"},
		} {
			if err := tr.Put(encodeKey(item.k, item.ts), []byte(item.v)); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	// Compose SetPrefix("acct/") with SetSuffixBounds(ts <= 15) and NextLogical
	// to emit the newest visible version per matching logical key.
	if err := db.View(func(tx *pando.Tx) error {
		tr, err := tx.Tree("rows")
		if err != nil {
			return err
		}
		c := tr.Cursor()
		c.SetPrefix([]byte("acct/"))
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

func ExampleTree_DeleteRange() {
	db, err := pando.Create("", pando.Options{Memory: true}, func(tx *pando.Tx) error {
		tr, err := tx.CreateTree("logs", pando.TreeConfig{})
		if err != nil {
			return err
		}
		for _, k := range []string{"keep/1", "old/1", "old/2", "keep/2"} {
			if err := tr.Put([]byte(k), []byte("x")); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	pfx := []byte("old/")
	end := pando.PrefixEnd(pfx)
	ctx := context.Background()
	if err := db.Update(ctx, func(tx *pando.Tx) error {
		tr, err := tx.Tree("logs")
		if err != nil {
			return err
		}
		if _, err := tr.EstimateSpan(pfx, end); err != nil {
			return err
		}
		return tr.DeleteRange(pfx, end)
	}); err != nil {
		log.Fatal(err)
	}

	if err := db.View(func(tx *pando.Tx) error {
		tr, err := tx.Tree("logs")
		if err != nil {
			return err
		}
		c := tr.Cursor()
		for ok := c.First(); ok; ok = c.Next() {
			fmt.Println(string(c.Key()))
		}
		return c.Err()
	}); err != nil {
		log.Fatal(err)
	}

	// Output:
	// keep/1
	// keep/2
}

func ExampleDB_Checkpoint() {
	dir, err := os.MkdirTemp("", "pando-anchored-*")
	if err != nil {
		log.Fatal(err)
	}
	defer os.RemoveAll(dir)

	path := filepath.Join(dir, "anchored.pando")
	db, err := pando.Create(path, pando.Options{Anchored: true}, func(tx *pando.Tx) error {
		_, err := tx.CreateTree("t", pando.TreeConfig{})
		return err
	})
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	ctx := context.Background()
	if err := db.Update(ctx, func(tx *pando.Tx) error {
		tr, err := tx.Tree("t")
		if err != nil {
			return err
		}
		return tr.Put([]byte("k"), []byte("anchored-v1"))
	}); err != nil {
		log.Fatal(err)
	}
	// Flush all in-memory commits since the last anchor in one barrier pair.
	if err := db.Checkpoint(ctx); err != nil {
		log.Fatal(err)
	}

	if err := db.View(func(tx *pando.Tx) error {
		tr, err := tx.Tree("t")
		if err != nil {
			return err
		}
		v, _, err := tr.Get([]byte("k"))
		if err != nil {
			return err
		}
		fmt.Println(string(v))
		return nil
	}); err != nil {
		log.Fatal(err)
	}

	// Output:
	// anchored-v1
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

func ExampleDB_WaitCommit() {
	db, err := pando.Create("", pando.Options{Memory: true}, func(tx *pando.Tx) error {
		_, err := tx.CreateTree("jobs", pando.TreeConfig{})
		return err
	})
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	var initialSeq uint64
	if err := db.View(func(tx *pando.Tx) error {
		initialSeq = tx.Seq()
		return nil
	}); err != nil {
		log.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	errCh := make(chan error, 1)
	go func() {
		uerr := db.Update(ctx, func(tx *pando.Tx) error {
			tr, err := tx.Tree("jobs")
			if err != nil {
				return err
			}
			return tr.Put([]byte("job:1"), []byte("queued"))
		})
		if uerr != nil {
			cancel()
		}
		errCh <- uerr
	}()

	newSeq, err := db.WaitCommit(ctx, initialSeq)
	if uerr := <-errCh; uerr != nil {
		log.Fatal(uerr)
	}
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("advanced:", newSeq > initialSeq)

	// Output:
	// advanced: true
}

func ExampleCreate_encrypted() {
	dir, err := os.MkdirTemp("", "pando-enc-*")
	if err != nil {
		log.Fatal(err)
	}
	defer os.RemoveAll(dir)

	// Use a random 32-byte key from crypto/rand in production.
	key := bytes.Repeat([]byte{0x42}, 32)
	path := filepath.Join(dir, "vault.pando")
	db, err := pando.Create(path, pando.Options{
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
	if err := db.Close(); err != nil {
		log.Fatal(err)
	}

	// Opening without the matching 32-byte key fails with ErrInvalidKey.
	_, err = pando.Open(path, pando.Options{})
	fmt.Println("unkeyed open invalid key:", errors.Is(err, pando.ErrInvalidKey))

	db, err = pando.Open(path, pando.Options{EncryptionKey: key})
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
		fmt.Println("decrypted:", string(val))
		return nil
	}); err != nil {
		log.Fatal(err)
	}

	// Output:
	// unkeyed open invalid key: true
	// decrypted: s3cr3t
}

func ExampleDB_Scrub() {
	db, err := pando.Create("", pando.Options{Memory: true}, func(tx *pando.Tx) error {
		tr, err := tx.CreateTree("data", pando.TreeConfig{})
		if err != nil {
			return err
		}
		for i := range 32 {
			if err := tr.Put(fmt.Appendf(nil, "k%02d", i), bytes.Repeat([]byte("v"), 256)); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	ctx := context.Background()
	if err := db.Update(ctx, func(tx *pando.Tx) error {
		tr, err := tx.Tree("data")
		if err != nil {
			return err
		}
		return tr.DeleteRange([]byte("k08"), nil)
	}); err != nil {
		log.Fatal(err)
	}

	if _, err := db.SweepLeaked(ctx); err != nil {
		log.Fatal(err)
	}
	prevReleased := db.Stats().ReleasedUnits
	for {
		crep, err := db.CompactStep(ctx, 64)
		if err != nil {
			log.Fatal(err)
		}
		if crep.Moved == 0 && crep.Released == prevReleased {
			break
		}
		prevReleased = crep.Released
	}

	rep, err := db.Scrub(ctx)
	if err != nil {
		log.Fatal(err)
	}
	st := db.Stats()
	fmt.Printf("faults=%d commits>=2:%v\n", len(rep.Faults), st.Commits >= 2)

	// Output:
	// faults=0 commits>=2:true
}

func ExampleTx_DropTreeLenient() {
	dir, err := os.MkdirTemp("", "pando-lenient-*")
	if err != nil {
		log.Fatal(err)
	}
	defer os.RemoveAll(dir)

	path := filepath.Join(dir, "app.pando")
	const marker = "corrupt-target-leaf-payload"

	db, err := pando.Create(path, pando.Options{}, func(tx *pando.Tx) error {
		healthy, err := tx.CreateTree("healthy", pando.TreeConfig{})
		if err != nil {
			return err
		}
		if err := healthy.Put([]byte("k"), []byte("intact")); err != nil {
			return err
		}
		damaged, err := tx.CreateTree("damaged", pando.TreeConfig{})
		if err != nil {
			return err
		}
		return damaged.Put([]byte("bad"), []byte(marker))
	})
	if err != nil {
		log.Fatal(err)
	}
	if err := db.Close(); err != nil {
		log.Fatal(err)
	}

	// Simulate bitrot inside the "damaged" tree's leaf page on disk.
	raw, err := os.ReadFile(path)
	if err != nil {
		log.Fatal(err)
	}
	off := bytes.Index(raw, []byte(marker))
	if off < 0 {
		log.Fatal("marker not found")
	}
	raw[off] ^= 0xff
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		log.Fatal(err)
	}

	db, err = pando.Open(path, pando.Options{})
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	ctx := context.Background()
	// Strict DropTree re-verifies every reachable node and sidecar frame and
	// aborts with ErrCorrupt on the damaged leaf.
	strictErr := db.Update(ctx, func(tx *pando.Tx) error {
		return tx.DropTree("damaged")
	})

	// Run DropTreeLenient in a fresh Update to excise the damaged tree, then
	// reclaim its skipped units with SweepLeaked.
	var drep pando.DropReport
	if err := db.Update(ctx, func(tx *pando.Tx) error {
		var derr error
		drep, derr = tx.DropTreeLenient("damaged")
		return derr
	}); err != nil {
		log.Fatal(err)
	}
	swept, err := db.SweepLeaked(ctx)
	if err != nil {
		log.Fatal(err)
	}
	srep, err := db.Scrub(ctx)
	if err != nil {
		log.Fatal(err)
	}

	var kept string
	if err := db.View(func(tx *pando.Tx) error {
		tr, err := tx.Tree("healthy")
		if err != nil {
			return err
		}
		v, _, err := tr.Get([]byte("k"))
		if err != nil {
			return err
		}
		kept = string(v)
		return nil
	}); err != nil {
		log.Fatal(err)
	}

	fmt.Printf("strictErr=%v skipped=%d swept=%d scrubFaults=%d healthy=%s\n",
		errors.Is(strictErr, pando.ErrCorrupt), drep.SkippedUnits, swept, len(srep.Faults), kept)

	// Output:
	// strictErr=true skipped=1 swept=1 scrubFaults=0 healthy=intact
}
