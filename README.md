# pando

[![Go Reference](https://pkg.go.dev/badge/github.com/greatliontech/pando.svg)](https://pkg.go.dev/github.com/greatliontech/pando)
[![License](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)

`pando` is a pure-Go embedded, ordered key-value storage engine built on copy-on-write B+trees (with optional per-tree B-epsilon buffered branches) over a memory-mapped file.

Named for the quaking-aspen grove that is one clonal organism — many named trees, one shared root.

> [!WARNING]
> **Pre-v1 software (`v0.x`):** `pando` is under active development prior to `v1.0.0`. Breaking API and on-disk file-format changes may occur between `v0.x` releases without automatic in-place migration, and bugs or incompatible format upgrades can cause data loss or prevent older database files from opening (unrecognized format versions are rejected at `Open`). Exercise caution, keep backups, and pin exact versions before using `pando` with important data.

## Contents

- [Features](#features)
- [Requirements & Installation](#requirements--installation)
- [Quick Start](#quick-start)
- [Feature Guide & Recipes](#feature-guide--recipes)
  - [1. Opening, In-Memory, and Read-Only Stores](#1-opening-in-memory-and-read-only-stores)
  - [2. Multi-Tree Transactions, Parallel `UpdateScoped`, and Slice Lifetimes](#2-multi-tree-transactions-parallel-updatescoped-and-slice-lifetimes)
  - [3. Cursors, Prefixes, Half-Open Ranges, and Predecessor Seeks](#3-cursors-prefixes-half-open-ranges-and-predecessor-seeks)
  - [4. Bulk Loading, Range Deletion, and Span Estimation](#4-bulk-loading-range-deletion-and-span-estimation)
  - [5. Per-Tree Storage Layout Tuning (`TreeConfig`)](#5-per-tree-storage-layout-tuning-treeconfig)
  - [6. Versioned & MVCC Keys (`SuffixWidth`, `SetSuffixBounds`, `NextLogical`)](#6-versioned--mvcc-keys-suffixwidth-setsuffixbounds-nextlogical)
  - [7. Durability Modes, Pinned Snapshots, and Online Backups](#7-durability-modes-pinned-snapshots-and-online-backups)
  - [8. Cross-Process Sharing and Commit Wakeups (`WaitCommit`)](#8-cross-process-sharing-and-commit-wakeups-waitcommit)
  - [9. Encryption-at-Rest (`XAES-256-GCM`)](#9-encryption-at-rest-xaes-256-gcm)
  - [10. Online Maintenance, Scrubbing, and Telemetry (`Stats`, `TreeStats`, `WritePressure`)](#10-online-maintenance-scrubbing-and-telemetry-stats-treestats-writepressure)
- [Error Handling](#error-handling)
- [Architecture, Specifications, and Testing](#architecture-specifications-and-testing)
- [License](#license)

## Features

- **Multi-tree atomic commits:** Store multiple named ordered trees in a single database file. Every transaction commits changes across all touched trees in one atomic root swap.
- **Zero-copy snapshot reads:** `DB.View` and `DB.Snapshot` pin a consistent point-in-time state and return borrowed value slices directly from the read-only mapping (or immutable plaintext cache on encrypted stores) without blocking writers.
- **Replay-free shadow paging:** Two 4 KiB-disjoint meta slots alternate on commit for instant crash recovery with no internal WAL replay. Choose between `every-commit` durability (default) and `Options.Anchored` with explicit `Checkpoint`.
- **Group commit & parallel scoped writes:** Concurrent `Update` calls batch automatically under one commit barrier pair, while `UpdateScoped` executes disjoint tree scopes in parallel within one batch with exact serial arrival-order equivalence. All blocking and full-scan operations accept a `context.Context` first.
- **Per-tree storage tuning:** Configure leaf layout (`LeafInterleaved` or `LeafSegregated`), branch layout (`BranchPlain`, `BranchSegregated`, or B-epsilon `BranchBuffered` with sidecar spill chains), restart-group size, and node size (`Node4KiB` through `Node64KiB`) independently per tree.
- **Range, prefix, & MVCC query primitives:** Restrict cursors to half-open `[lo, hi)` key ranges (`Cursor.SetBounds`) or prefixes (`Cursor.SetPrefix`) with zero heap allocations, declare a fixed-width trailing version suffix (`TreeConfig.SuffixWidth`) for logical-key skipping (`Cursor.NextLogical`) and per-page suffix-bound subtree pruning (`Cursor.SetSuffixBounds`), and estimate range selectivity from interior fanout (`Tree.EstimateSpan`) on any tree.
- **Encryption-at-rest:** Optional store-level C2SP `XAES-256-GCM` encryption (`Options.EncryptionKey`) with key commitment and zero plaintext written into `MAP_SHARED`.
- **Flexible access modes:**
  - **Single-process (default):** Exclusive OS lock with zero coordination overhead.
  - **Read-only (`Options.ReadOnly`):** Shared lock with zero writes or sidecars, working directly on read-only mounts and `0444` files.
  - **Cross-process (`Options.CrossProcess`):** Opt-in local multi-process access via a disposable `<path>.lock` sidecar. Every participating process opens with `CrossProcess`, any process can write (serialized one active write batch at a time) while up to `MaxReaders` readers run concurrently, paired with `OpenOrCreate`, `Tx.Seq`, and `DB.WaitCommit`.
  - **In-memory (`Options.Memory`):** Ephemeral anonymous virtual-memory store with zero filesystem files and optional export to disk via `Snapshot.CloneTo`.
- **Online maintenance & backups:** Online sparse backups (`Snapshot.CloneTo`), full integrity verification (`Scrub`), incremental tail compaction (`CompactStep`), free-space defragmentation (`DefragStep`), leak sweeping (`SweepLeaked`), and an optional background loop (`Options.Maintenance`).

## Requirements & Installation

- **Go:** `1.27` or newer (`CGO_ENABLED=0`)
- **Platforms:** 64-bit `linux`, `darwin`, `freebsd`, and `windows` (writable and cross-process modes on Windows require Windows 10 1803+ / Windows Server 2019+)
- **Filesystem:** Local filesystem supporting `mmap` and OS advisory file locks (network filesystems such as NFS/SMB are unsupported)

```sh
go get github.com/greatliontech/pando
```

## Quick Start

```go
package main

import (
	"context"
	"fmt"
	"log"

	"github.com/greatliontech/pando"
)

func main() {
	ctx := context.Background()
	db, err := pando.OpenOrCreate("app.pando", pando.Options{}, func(tx *pando.Tx) error {
		_, err := tx.CreateTree("users", pando.TreeConfig{})
		return err
	})
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	// Write in an atomic transaction.
	err = db.Update(ctx, func(tx *pando.Tx) error {
		users, err := tx.Tree("users")
		if err != nil {
			return err
		}
		if err := users.Put([]byte("user:alice"), []byte("admin")); err != nil {
			return err
		}
		return users.Put([]byte("user:bob"), []byte("member"))
	})
	if err != nil {
		log.Fatal(err)
	}

	// Read with zero-copy borrowed slices and zero-allocation prefix iteration.
	err = db.View(func(tx *pando.Tx) error {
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
			fmt.Printf("%s = %s\n", c.Key(), val)
		}
		return c.Err()
	})
	if err != nil {
		log.Fatal(err)
	}
}
```

## Feature Guide & Recipes

### 1. Opening, In-Memory, and Read-Only Stores

| Function | Behavior |
|---|---|
| `Open(path, opt)` | Opens an existing store and never creates a file (fails with `fs.ErrNotExist` if absent). Rejects `Options.Memory`. |
| `Create(path, opt, init)` | Builds a new store in a sibling temporary file, runs `init` (if non-nil) as commit `1`, and installs `path` atomically (fails with `fs.ErrExist` if `path` exists). Supports `Options.Memory` when `path == ""`. |
| `OpenOrCreate(path, opt, init)` | Opens an existing store without running `init`, or creates and initializes it if absent (handling concurrent first-open races safely). Supports `Options.Memory` when `path == ""`. |

```go
// Ephemeral in-memory store (anonymous virtual memory with zero filesystem files).
memDB, err := pando.Create("", pando.Options{Memory: true}, func(tx *pando.Tx) error {
	_, err := tx.CreateTree("cache", pando.TreeConfig{})
	return err
})
if err != nil {
	return err
}
defer memDB.Close()

// Shared read-only open on an existing quiescent store (works on 0444 files and RO mounts).
roDB, err := pando.Open("app.pando", pando.Options{ReadOnly: true})
if err != nil {
	return err
}
defer roDB.Close()
```

`DB.Close()` drains in-flight updates and views, **blocks until all open `*Snapshot` handles are closed**, implicitly checkpoints in `Anchored` mode, and releases locks and mappings. Never call `DB.Close()` from inside a `View`, `Update`, or `Snapshot.View` closure. Calling `Close` more than once returns `ErrClosed`.

### 2. Multi-Tree Transactions, Parallel `UpdateScoped`, and Slice Lifetimes

A single `DB` holds any number of named trees (discoverable via `Tx.Trees(lo, hi)`). Mutations across multiple trees inside one `Update` commit atomically, while `UpdateScoped` allows concurrent goroutines mutating *disjoint* tree sets to execute in parallel within a single group-committed batch:

```go
// Atomic multi-tree write.
err := db.Update(ctx, func(tx *pando.Tx) error {
	orders, err := tx.Tree("orders")
	if err != nil {
		return err
	}
	audit, err := tx.Tree("audit")
	if err != nil {
		return err
	}
	if err := orders.Put([]byte("ord:1001"), []byte("paid")); err != nil {
		return err
	}
	return audit.Put([]byte("2026-03-01T12:00:00Z/ord:1001"), []byte("created"))
})

// Parallel scoped writes: goroutines declaring disjoint scopes ("orders" vs "metrics")
// apply concurrently and fold into one shared commit barrier pair.
var eg errgroup.Group
eg.Go(func() error {
	return db.UpdateScoped(ctx, []string{"orders"}, func(tx *pando.Tx) error {
		tr, err := tx.Tree("orders")
		if err != nil {
			return err
		}
		return tr.Put([]byte("ord:1002"), []byte("pending"))
	})
})
eg.Go(func() error {
	return db.UpdateScoped(ctx, []string{"metrics"}, func(tx *pando.Tx) error {
		tr, err := tx.Tree("metrics")
		if err != nil {
			return err
		}
		return tr.Put([]byte("orders_total"), []byte("2"))
	})
})
if err := eg.Wait(); err != nil {
	return err
}

// List trees matching a prefix and drop obsolete healthy trees.
err = db.Update(ctx, func(tx *pando.Tx) error {
	pfx := []byte("tmp_")
	names, err := tx.Trees(pfx, pando.PrefixEnd(pfx))
	if err != nil {
		return err
	}
	for _, name := range names {
		if err := tx.DropTree(name); err != nil {
			return err
		}
	}
	return nil
})
```

**`DropTree` vs. `DropTreeLenient` (recovering from single-tree corruption):**
- **`Tx.DropTree(name)`** walks and re-verifies every reachable node and sidecar frame as it retires the tree's node, sidecar, and overflow-extent 4 KiB units into the retired-page log (validating overflow extent descriptors for bounds and duplicate retirement without reading extent bodies, and reading overflow extent heads only on unchecksummed, unencrypted stores). If any visited frame or extent reference fails verification, `DropTree` aborts with `ErrCorrupt` and poisons `Tx` as abort-only so corruption is never silently masked during routine drops.
- **`Tx.DropTreeLenient(name)`** is the recovery escape hatch for excising a damaged tree while keeping the rest of the database online. Because a failed `DropTree` poisons its `Tx`, run `DropTreeLenient` in a **new** `Update` transaction. It removes `name` from the catalog, retires every verified unit run it can reach, skips damaged or cyclical frames and extent references instead of aborting, and records every skipped fault in `DropReport.Faults` (with directly skipped run sizes in `DropReport.SkippedUnits` and `Stats.SkippedUnits`, arming the persistent leak flag in the meta slot whenever any fault occurs). `DB.SweepLeaked(ctx)` then reclaims both directly skipped units and any unwalkable descendants beneath skipped or malformed frames. Because `SweepLeaked` verifies every acquirable state (current, durable anchor, and open snapshots), call it after any pre-drop snapshots close and (in `Anchored` mode) after `db.Checkpoint(ctx)` advances the durable anchor past the drop (or enable `Options.Maintenance`, which backs off and retries automatically).

```go
err = db.Update(ctx, func(tx *pando.Tx) error {
	return tx.DropTree("corrupt_cache")
})
if errors.Is(err, pando.ErrCorrupt) {
	// DropTree poisoned the previous Tx, so excise the damaged tree in a fresh Update.
	var drep pando.DropReport
	if err := db.Update(ctx, func(tx *pando.Tx) error {
		var derr error
		drep, derr = tx.DropTreeLenient("corrupt_cache")
		return derr
	}); err != nil {
		return err
	}
	if len(drep.Faults) > 0 {
		// In Anchored mode, call db.Checkpoint(ctx) first, and ensure any pre-drop
		// Snapshots are closed so the damaged state is no longer acquirable.
		if _, err := db.SweepLeaked(ctx); err != nil {
			return err
		}
	}
}
```

**Lifetime and safety rules:**
- **Handle lifetimes:** `*Tx`, `*Tree`, and `*Cursor` handles are valid only until their enclosing closure returns (or until `DropTree` / `DropTreeLenient` drops that tree). Using a released or dropped handle panics with `"pando: ..."`.
- **Borrowed read-only slices (never modify):**
  - `Tree.Get` and `Cursor.Value` return borrowed `[]byte` slices backed directly by read-only mmap pages, shared plaintext cache buffers, or live write slabs. **Never mutate the returned slice.** Call `bytes.Clone` if you need to modify it or keep it past closure exit (or, inside `Update`, past the next mutation of that tree).
  - `Cursor.Key` returns a cursor-owned read-only slice valid only until the next positioning call (`First`, `Last`, `SeekGE`, `SeekLT`, `Next`, `Prev`, `NextLogical`) or closure exit.
- **Cursor invalidation:** Mutating a tree (`Put`, `Delete`, `DeleteRange`, `Load`) invalidates open cursors on *that* tree immediately (`ErrCursorInvalidated`), while leaving cursors on *other* trees in the same `Tx` valid.
- **Transaction poisoning:** Returning a non-nil error from your closure rolls back the transaction. In addition, if any mutating operation fails mid-flight (unlike pre-flight checks such as `ErrTreeExists`, `ErrTreeNotFound`, `ErrOutOfScope`, `ErrReadOnly`, or invalid `TreeConfig`), `Tx` is poisoned as abort-only and rolls back even if your closure returns `nil`.

### 3. Cursors, Prefixes, Half-Open Ranges, and Predecessor Seeks

`Cursor` supports unrestricted, prefix-bounded (`SetPrefix`), and half-open `[lo, hi)` range-bounded (`SetBounds`) traversal in both forward and reverse directions with **zero heap allocations** on warm cursors. Always check `c.Err()` after any cursor loop to distinguish normal exhaustion from corruption or invalidation errors.

```go
err := db.View(func(tx *pando.Tx) error {
	tr, err := tx.Tree("events")
	if err != nil {
		return err
	}
	c := tr.Cursor()

	// 1. Prefix scan (forward or reverse) without manual bytes.HasPrefix boilerplate.
	c.SetPrefix([]byte("tenant:42/"))
	for ok := c.First(); ok; ok = c.Next() {
		v, err := c.Value()
		if err != nil {
			return err
		}
		fmt.Printf("%s -> %s\n", c.Key(), v)
	}
	if err := c.Err(); err != nil {
		return err
	}

	// 2. Half-open [lo, hi) range scan in reverse order, reusing the same cursor.
	c.SetBounds([]byte("tenant:42/2026-01"), []byte("tenant:42/2026-04"))
	for ok := c.Last(); ok; ok = c.Prev() {
		fmt.Printf("rev: %s\n", c.Key())
	}
	if err := c.Err(); err != nil {
		return err
	}

	// 3. Keyset pagination inside [lo, hi): resume strictly after lastSeenKey.
	resumeAfter := append(bytes.Clone(lastSeenKey), 0x00)
	for n := 0; n < pageSize && (n == 0 && c.SeekGE(resumeAfter) || n > 0 && c.Next()); n++ {
		fmt.Printf("page item: %s\n", c.Key())
	}
	if err := c.Err(); err != nil {
		return err
	}

	// 4. Unbounded strict-predecessor lookup: greatest key < probe.
	c.SetBounds(nil, nil) // clear key bounds
	if c.SeekLT([]byte("tenant:42/2026-03-15")) {
		fmt.Printf("preceding checkpoint: %s\n", c.Key())
	}
	return c.Err()
})
```

### 4. Bulk Loading, Range Deletion, and Span Estimation

- **`Tree.Load`:** Replaces all entries in a tree bottom-up from a strictly ascending stream (`ErrUnsorted` if out-of-order or duplicate), packing leaves and branches densely without per-key split churn.
- **`Tree.DeleteRange(lo, hi)`:** Drops entire interior subtrees inside half-open `[lo, hi)` in O(log N + boundary) without visiting every deleted leaf entry. Pair with `pando.PrefixEnd(prefix)` to delete an entire prefix.
- **`Tree.EstimateSpan(lo, hi)`:** Estimates the fraction `[0.0, 1.0]` of the tree's keyspace covered by `[lo, hi)` from interior branch fanout and leaf restart positions without decoding leaf entries, which is useful for query planners choosing between an index scan and a filter.

```go
// Bottom-up sorted bulk load.
err := db.Update(ctx, func(tx *pando.Tx) error {
	tr, err := tx.Tree("events")
	if err != nil {
		return err
	}
	i := 0
	return tr.Load(func() (key, val []byte, ok bool, err error) {
		if i >= len(sortedRows) {
			return nil, nil, false, nil
		}
		row := sortedRows[i]
		i++
		return row.Key, row.Val, true, nil
	})
})

// Estimate prefix selectivity before deleting an entire prefix range.
pfx := []byte("tenant:expired/")
end := pando.PrefixEnd(pfx)

err = db.View(func(tx *pando.Tx) error {
	tr, err := tx.Tree("events")
	if err != nil {
		return err
	}
	frac, err := tr.EstimateSpan(pfx, end)
	if err != nil {
		return err
	}
	fmt.Printf("prefix covers ~%.1f%% of tree\n", frac*100)
	return nil
})

err = db.Update(ctx, func(tx *pando.Tx) error {
	tr, err := tx.Tree("events")
	if err != nil {
		return err
	}
	return tr.DeleteRange(pfx, end)
})
```

### 5. Per-Tree Storage Layout Tuning (`TreeConfig`)

Each tree's physical layout is chosen at `CreateTree` time and persisted in the catalog (inspectable via `Tree.Config()`):

```go
err := db.Update(ctx, func(tx *pando.Tx) error {
	// 1. Point-read latency floor (default zero value):
	//    4 KiB interleaved leaves + plain branches.
	if _, err := tx.CreateTree("sessions", pando.TreeConfig{}); err != nil {
		return err
	}

	// 2. High-density prefix/range-scan index (e.g. DNS, time-series, paths):
	//    Segregated key/value regions + shared-prefix 4-byte-head branches + 16 KiB nodes.
	if _, err := tx.CreateTree("paths", pando.TreeConfig{
		Leaf:        pando.LeafSegregated,
		Branch:      pando.BranchSegregated,
		NodeSize:    pando.Node16KiB,
		GroupTarget: 32,
	}); err != nil {
		return err
	}

	// 3. Write-heavy random ingestion (B-epsilon buffered branches):
	//    Amortizes scattered small Puts/Deletes in interior branch buffers + sidecar chains,
	//    using BufferFence to skip in-page buffer searches on out-of-range point lookups.
	//    If enqueue needs to drain an unlinked branch, try the fullest child band first.
	_, err := tx.CreateTree("ingest", pando.TreeConfig{
		Leaf:         pando.LeafSegregated,
		Branch:       pando.BranchBuffered,
		BufferFence:  true,
		SidecarDepth: 2,
		Drain:        pando.DrainFullest,
		NodeSize:     pando.Node16KiB,
	})
	return err
})
```

On `BranchBuffered` trees, `BufferReservePercent` sets a target for the share of each branch left for messages and their bookkeeping. Set it in steps of five from `0` (dense separator packing, the default) through `95`. A larger gap batches more writes before spilling but reduces fanout and can add a tree level. `SidecarDepth` independently limits the extra pages a read may need to search. Both settings persist at creation. Earlier format-v3 readers reject records with a nonzero reserve.

### 6. Versioned & MVCC Keys (`SuffixWidth`, `SetSuffixBounds`, `NextLogical`)

Setting `TreeConfig.SuffixWidth` (for example, `8` bytes for a `uint64` timestamp or HLC) teaches `pando` that keys of equal length sharing their leading `len(key) - SuffixWidth` bytes are versions of the same logical key, and stamps per-page `[minSuffix, maxSuffix]` summaries onto every leaf and branch header:

- Encode timestamps bitwise-inverted (`^ts` in big-endian) so the **newest** version of each logical key sorts first.
- `c.SetSuffixBounds(minSfx, maxSfx)` prunes entire subtrees whose `[minSuffix, maxSuffix]` interval is disjoint from `[minSfx, maxSfx]`, and composes orthogonally with `c.SetPrefix` and `c.SetBounds`.
- `c.NextLogical()` jumps directly past older versions of the current logical key to the next logical key's newest visible version.

```go
encodeMVCC := func(logical []byte, ts uint64) []byte {
	k := make([]byte, len(logical)+8)
	copy(k, logical)
	binary.BigEndian.PutUint64(k[len(logical):], ^ts)
	return k
}
encodeSfx := func(ts uint64) []byte {
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], ^ts)
	return b[:]
}

// Point-in-time prefix query as of snapshotTS = 150:
// - SetPrefix restricts logical keys to "acct:9/"
// - SetSuffixBounds(encodeSfx(150), nil) restricts versions to ts <= 150 (inverted suffix >= ^150)
// - NextLogical emits only the newest visible version (ts <= 150) per logical key.
err := db.View(func(tx *pando.Tx) error {
	tr, err := tx.Tree("mvcc_accounts")
	if err != nil {
		return err
	}
	c := tr.Cursor()
	c.SetPrefix([]byte("acct:9/"))
	c.SetSuffixBounds(encodeSfx(150), nil)
	for ok := c.First(); ok; ok = c.NextLogical() {
		raw := c.Key()
		logical := raw[:len(raw)-8]
		ts := ^binary.BigEndian.Uint64(raw[len(raw)-8:])
		val, err := c.Value()
		if err != nil {
			return err
		}
		fmt.Printf("%s @ ts=%d -> %s\n", logical, ts, val)
	}
	return c.Err()
})
```

### 7. Durability Modes, Pinned Snapshots, and Online Backups

- **Every-commit (default, `Options.Anchored: false`):** Every non-empty commit batch runs a data sync barrier, writes the alternating meta slot, and syncs the slot before `Update` returns.
- **Anchored (`Options.Anchored: true`):** `Update` publishes batches in memory with zero per-commit `fsync` barriers, while `db.Checkpoint(ctx)` (and `db.Close()`) flushes all commits since the last anchor in one barrier pair. Crashes recover cleanly to the last durable anchor with zero corruption.
- **Long-lived `Snapshot` & `Snapshot.CloneTo`:** `db.Snapshot()` pins a point-in-time committed state across arbitrary goroutines and time windows without blocking writers, and `snap.CloneTo(ctx, dstPath)` writes a verified, sparse standalone backup file online. Remember to `snap.Close()` before `db.Close()`.

```go
// Anchored ingestion + explicit durable checkpoint.
db, err := pando.OpenOrCreate("ingest.pando", pando.Options{Anchored: true}, initFn)
if err != nil {
	return err
}
defer db.Close()

for _, batch := range batches {
	if err := applyBatch(ctx, db, batch); err != nil {
		return err
	}
}
if err := db.Checkpoint(ctx); err != nil {
	return err
}

// Pin a point-in-time snapshot for consistent multi-query reads and online backup.
snap, err := db.Snapshot()
if err != nil {
	return err
}
defer snap.Close()

if err := snap.View(func(tx *pando.Tx) error {
	fmt.Printf("pinned commit seq = %d\n", tx.Seq())
	return nil
}); err != nil {
	return err
}

// Online backup while live writes continue on db.
if err := snap.CloneTo(ctx, "backups/ingest-snapshot.pando"); err != nil {
	return err
}
```

### 8. Cross-Process Sharing and Commit Wakeups (`WaitCommit`)

When multiple local OS processes share one database file, open **every** participating process with `Options.CrossProcess: &pando.CrossProcessOptions{}` (requires `Anchored: false`, and cannot be mixed with `Options.ReadOnly`). Any process can run `Update` (serialized across processes via a disposable `<path>.lock` sidecar) while up to `MaxReaders` concurrent `View`/`Snapshot` readers run without blocking writers.

Pair `Tx.Seq()` with `DB.WaitCommit(ctx, afterSeq)` (supported in both single-process and `CrossProcess` modes, using `FUTEX_WAIT` on Linux when cross-process) to wake followers immediately without polling loops:

```go
db, err := pando.OpenOrCreate("shared.pando", pando.Options{
	CrossProcess: &pando.CrossProcessOptions{MaxReaders: 1024},
}, func(tx *pando.Tx) error {
	_, err := tx.CreateTree("jobs", pando.TreeConfig{})
	return err
})
if err != nil {
	return err
}
defer db.Close()

// Reactive follower loop: wake immediately whenever any process commits a new sequence.
var seenSeq uint64
for {
	nextSeq, err := db.WaitCommit(ctx, seenSeq)
	if err != nil {
		return err // ctx.Err(), pando.ErrClosed, or pando.ErrFaulted
	}
	if err := db.View(func(tx *pando.Tx) error {
		seenSeq = tx.Seq()
		// Read latest state at seenSeq (>= nextSeq)...
		return nil
	}); err != nil {
		return err
	}
}
```

### 9. Encryption-at-Rest (`XAES-256-GCM`)

Set `Options.EncryptionKey` to a 32-byte key to encrypt all meta slots, tree frames, sidecars, retired-page-log segments, and overflow runs with C2SP `XAES-256-GCM` (with key commitment and per-commit fresh nonces):

```go
key := make([]byte, 32)
if _, err := rand.Read(key); err != nil {
	return err
}

db, err := pando.OpenOrCreate("vault.pando", pando.Options{
	EncryptionKey: key,
}, func(tx *pando.Tx) error {
	_, err := tx.CreateTree("secrets", pando.TreeConfig{})
	return err
})
```

Opening an encrypted store without its matching key (or an unencrypted store with a key, or a key with `len != 32`) fails immediately at `Open` with `pando.ErrInvalidKey` (never `ErrCorrupt`). Plaintext never enters `MAP_SHARED` or the OS page cache.

### 10. Online Maintenance, Scrubbing, and Telemetry (`Stats`, `TreeStats`, `WritePressure`)

`pando` reuses retired 4 KiB units automatically via its retired-page log. To verify every reachable page on disk, shrink the file's tail frontier after large deletes, coalesce fragmented free space, or reclaim units skipped by `DropTreeLenient`, either enable the background scheduler via `Options.Maintenance` or drive the bounded verbs explicitly:

```go
// Option A: Engine-managed background maintenance loop.
db, err := pando.OpenOrCreate("service.pando", pando.Options{
	Maintenance: &pando.MaintenanceOptions{
		Interval:      30 * time.Second,
		CompactBudget: 256, // 256 x 4 KiB = 1 MiB relocation budget per tick
		ScrubEvery:    120, // full integrity scrub every 120 ticks (~1 hour)
	},
}, nil)

// Option B: Explicit on-demand verification, leak sweep, compaction, and telemetry.
rep, err := db.Scrub(ctx)
if err != nil {
	// errors.Is(err, pando.ErrCorrupt) is true here. Inspect rep.Faults for every damaged unit.
	return err
}

if _, err := db.SweepLeaked(ctx); err != nil {
	return err
}

// Step tail compaction while live tail units move or the allocation frontier lowers.
prevReleased := db.Stats().ReleasedUnits
for {
	crep, err := db.CompactStep(ctx, 512)
	if err != nil {
		return err
	}
	if crep.Moved == 0 && crep.Released == prevReleased {
		break
	}
	prevReleased = crep.Released
}

if _, err := db.DefragStep(ctx, 512); err != nil {
	return err
}

st := db.Stats()         // zero-alloc scalar telemetry (includes snapshot-pin and storage gauges)
ts := db.TreeStats()     // per-tree unit attribution maps (TreeUnits, TreeUnitKinds)
wp := db.WritePressure() // lock-free, zero-alloc write-queue admission gauges
fmt.Printf("commits=%d frontier=%dKiB trees=%d backlog=%d/%d\n",
	st.Commits, st.FrontierUnits*4, len(ts.TreeUnits), wp.Backlog, wp.Slots)
```

## Error Handling

Match all sentinel errors with `errors.Is`:

| Error | Meaning & Action |
|---|---|
| `ErrCorrupt` (`ErrDigest`, `ErrStructure`) | On-disk corruption or malformed bytes. `ErrDigest` indicates a checksum or AEAD failure, while `ErrStructure` indicates a structural violation. Both unwrap to `ErrCorrupt`. Restore from backup or inspect with `Scrub` / `DropTreeLenient`. |
| `ErrFaulted` | A durability barrier failed and latched the handle against all reads and writes. Close and reopen the store to recover the last durable anchor. |
| `ErrLocked` | Another handle or process holds an incompatible OS lock on the store file. |
| `ErrNoSpace` | Filesystem out of space (`ENOSPC`). Data-write failures roll back cleanly without latching, while meta-slot failures latch and wrap both `ErrFaulted` and `ErrNoSpace`. |
| `ErrMaxSize` | Allocation frontier reached `Options.MaxSize`. Reopen with a larger `MaxSize`. |
| `ErrInvalidKey` | Wrong, missing, unexpected, or invalid-length `Options.EncryptionKey`. Never wraps `ErrCorrupt`. |
| `ErrReadersFull` | All `CrossProcessOptions.MaxReaders` reader slots are occupied. Retry or increase `MaxReaders`. |
| `ErrReadOnly` | Mutation attempted on a `View` transaction or `Options.ReadOnly` handle. |
| `ErrOutOfScope` | Write/create/drop of a tree outside an `UpdateScoped` call's declared scope. |
| `ErrTreeNotFound` / `ErrTreeExists` | Missing or duplicate tree name in `Tx.Tree` / `Tx.CreateTree` / `Tx.DropTree` / `Tx.DropTreeLenient`. |
| `ErrUnsorted` | `Tree.Load` yielded a key not strictly greater than the previous key (poisons the transaction). |
| `ErrCursorInvalidated` | `Cursor` used after its `Tree` was mutated in the same write transaction. |
| `ErrClosed` / `ErrSnapshotClosed` | Operation attempted on a closed `DB` or `Snapshot`. |

## Architecture, Specifications, and Testing

- **Design rationale & tradeoffs:** [`docs/architecture.md`](docs/architecture.md) covers `pando`'s core design decisions and why alternative designs were rejected.
- **Formal contracts:** [`docs/specs/overview.md`](docs/specs/overview.md) defines the wire format, durability model, and engine invariants.

Run the standard test suite with stock Go:

```sh
go vet ./...
go test -count=1 ./...
go test -race -p 2 -timeout 25m -count=1 ./...
```

See [CONTRIBUTING.md](CONTRIBUTING.md) for cross-OS verification and optional deterministic simulation (`//go:build dst`) details, and [SECURITY.md](SECURITY.md) for reporting vulnerabilities.

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
