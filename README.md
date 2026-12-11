# pando

[![Go Reference](https://pkg.go.dev/badge/github.com/greatliontech/pando.svg)](https://pkg.go.dev/github.com/greatliontech/pando)
[![License](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)

`pando` is a pure-Go embedded, ordered key-value storage engine built on copy-on-write B+trees (with optional per-tree B-epsilon buffered branches) over a memory-mapped file.

Named for the quaking-aspen grove that is one clonal organism — many named trees, one shared root.

> [!WARNING]
> **Pre-v1 software (`v0.x`):** `pando` is under active development prior to `v1.0.0`. Breaking API and on-disk file-format changes may occur between `v0.x` releases without automatic in-place migration, and bugs or incompatible format upgrades can cause data loss or prevent older database files from opening (unrecognized format versions are rejected at `Open`). Exercise caution, keep backups, and pin exact versions before using `pando` with important data.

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
  - **Cross-process (`Options.CrossProcess`):** Opt-in local multi-process access via a disposable `<path>.lock` sidecar — every participating process opens with `CrossProcess`, any process can write (serialized one active write batch at a time) while up to `MaxReaders` readers run concurrently, paired with `OpenOrCreate`, `Tx.Seq`, and `DB.WaitCommit`.
  - **In-memory (`Options.Memory`):** Ephemeral anonymous virtual-memory store with zero filesystem files and optional export to disk via `Snapshot.CloneTo`.
- **Online maintenance & backups:** Online sparse backups (`Snapshot.CloneTo`), full integrity verification (`Scrub`), incremental tail compaction (`CompactStep`), free-space defragmentation (`DefragStep`), leak sweeping (`SweepLeaked`), and an optional background loop (`Options.Maintenance`).

## Requirements

- **Go:** `1.27` or newer (`CGO_ENABLED=0`)
- **Platforms:** 64-bit `linux`, `darwin`, `freebsd`, and `windows` (writable and cross-process modes on Windows require Windows 10 1803+ / Windows Server 2019+)
- **Filesystem:** Local filesystem supporting `mmap` and OS advisory file locks (network filesystems such as NFS/SMB are unsupported)

## Installation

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

## Core Concepts

### Opening, Creating, and Closing

| Function | Behavior |
|---|---|
| `Open(path, opt)` | Opens an existing store and never creates a file (fails with `fs.ErrNotExist` if absent). Rejects `Options.Memory`. |
| `Create(path, opt, init)` | Creates a new store and runs `init` (if non-nil) as commit `1` before installing `path` atomically. Fails with `fs.ErrExist` if `path` exists. Supports `Options.Memory` when `path == ""`. |
| `OpenOrCreate(path, opt, init)` | Opens an existing store without running `init`, or creates and initializes it if absent (handling concurrent first-open races safely). Supports `Options.Memory` when `path == ""`. |

`DB.Close()` drains in-flight updates and views, **blocks until all open `*Snapshot` handles are closed**, implicitly checkpoints in `Anchored` mode, and releases locks and mappings. Never call `DB.Close()` from inside a `View`, `Update`, or `Snapshot.View` closure. Calling `Close` more than once returns `ErrClosed`.

### Transactions, Lifetimes, and Rollback

- **Handle lifetimes:** `*Tx`, `*Tree`, and `*Cursor` handles are valid only until their enclosing `View`, `Snapshot.View`, or `Update`/`UpdateScoped` closure returns (or until `DropTree` / `DropTreeLenient` drops that tree). Using a released or dropped handle panics with an explicit `"pando: ..."` message (deterministically under `-race`).
- **Borrowed read-only slices (do not modify):**
  - `Tree.Get` and `Cursor.Value` return borrowed, read-only `[]byte` slices backed directly by read-only mmap pages, shared plaintext cache buffers, or live write slabs. **Never modify the returned slice** (doing so faults on read-only mappings or corrupts cached data). Copy it (`bytes.Clone`) if you need to mutate or retain it past closure exit (or, in a write transaction, past the next mutation of that tree).
  - `Cursor.Key` returns a cursor-owned read-only slice valid only until the next positioning call (`First`, `Last`, `SeekGE`, `SeekLT`, `Next`, `Prev`, `NextLogical`) or closure exit. Do not modify it, and copy it if needed longer.
- **Cursor invalidation:** Mutating a tree (`Put`, `Delete`, `DeleteRange`, `Load`) invalidates open cursors on *that* tree immediately (`Valid()` becomes `false`, `Value()` and `Err()` return `ErrCursorInvalidated`, and subsequent movement returns `false`). Mutating a *different* tree in the same transaction does not invalidate open cursors on unaffected trees.
- **Transaction poisoning:** If any mutating call (`Put`, `Delete`, `DeleteRange`, `Load`, `CreateTree`, `DropTree`, `DropTreeLenient`) returns a non-nil error mid-flight (pre-flight validation errors such as `ErrTreeExists`, `ErrTreeNotFound`, `ErrOutOfScope`, `ErrReadOnly`, or invalid `TreeConfig` do not poison `Tx`), the transaction becomes abort-only and rolls back completely even if your closure catches the error and returns `nil`.
- **Parallel scoped updates:** Use `UpdateScoped(ctx, trees, fn)` to declare the subset of trees a closure may mutate. Disjoint scopes apply concurrently within one batch while preserving serial arrival-order equivalence, and writing outside the declared scope returns `ErrOutOfScope`.

### Durability Modes and Backups

- **Every-commit (default, `Options.Anchored == false`):** Every non-empty commit batch runs a data sync barrier, writes the alternating meta slot, and runs a slot sync barrier before `Update` returns.
- **Anchored (`Options.Anchored == true`):** `Update` publishes changes in memory without per-commit barriers, while `Checkpoint(ctx)` (and `Close`) flush all commits since the last anchor in one barrier pair. Crashes recover cleanly to the last durable anchor with no corruption. Ideal when paired with an external WAL or bulk ingestion.
- **Online backup (`Snapshot.CloneTo`):** `snap.CloneTo(ctx, path)` exports a consistent, sparse, standalone copy of a pinned snapshot to a new path while concurrent reads, writes, and maintenance continue uninterrupted. Every copied page and overflow run is re-verified, and cancellation removes any temporary file so `path` remains absent.
- **Offline copy:** Copying the store file (`<path>` alone, omitting any disposable `<path>.lock` sidecar or macOS/FreeBSD `.readers-<nonce>` directory) is safe only after all open handles have completed `Close`. Never copy a live store file directly — use `Snapshot.CloneTo` instead.

### Access Modes

- **Single-process (default):** Acquires an exclusive OS lock on `<path>`. Zero sidecar files or cross-process atomic overhead.
- **Read-only (`Options.ReadOnly: true`):** Opens `<path>` read-only under a shared OS lock with zero writes, truncations, syncs, or sidecars. Multiple `ReadOnly` handles may coexist while excluding writers and `CrossProcess` handles (`ErrLocked`).
- **Cross-process (`Options.CrossProcess: &CrossProcessOptions{}`):** Enables local multi-process access via a disposable `<path>.lock` sidecar (requires `Anchored: false`). All participating processes open symmetrically with `CrossProcess` (do not mix `ReadOnly` with `CrossProcess` — `ReadOnly` is for quiescent stores and excludes live writers): any open process may write (serialized one active write batch at a time across processes) while up to `MaxReaders` concurrent `View`/`Snapshot` readers run without blocking. Pair with `OpenOrCreate`, `Tx.Seq()`, and `DB.WaitCommit(ctx, afterSeq)` for event-driven reader wakeups.
- **In-memory (`Options.Memory: true`):** Pathless (`path == ""`) ephemeral store backed by anonymous virtual memory (default `MaxSize` 64 GiB). Supports full transactions, encryption, maintenance, and `Snapshot.CloneTo(ctx, dstPath)` export to disk.

### Per-Tree Storage Tuning (`TreeConfig`)

Each tree's layout is configured at `CreateTree` time and persisted in the database registry:

- **`Leaf`:** `LeafInterleaved` (default, lowest point-read latency) or `LeafSegregated` (better key-prefix scan locality and density).
- **`Branch`:** `BranchPlain` (default, fast for shallow trees), `BranchSegregated` (prefix-compressed separators for higher fanout), or `BranchBuffered` (B-epsilon message buffer amortizing scattered small writes). When `Branch == BranchBuffered`, you can also tune `BufferFence`, `SidecarDepth` (`0..255`), and `Drain` (`DrainFull` or `DrainFullest`).
- **`NodeSize`:** `Node4KiB` (default), `Node8KiB`, `Node16KiB`, `Node32KiB`, or `Node64KiB`. Larger nodes increase fanout and amortize tree height over fixed 4 KiB allocation units.
- **`GroupTarget`:** Leaf prefix-compression restart-group interval (`1..255`, default `16`).
- **`SuffixWidth`:** Fixed-width trailing version suffix in bytes (`0..65535`, `0` disables). When `SuffixWidth > 0`, keys of equal length sharing the first `len(key)-SuffixWidth` bytes belong to the same logical key, enabling `Cursor.NextLogical()` and per-page min/max suffix skipping via `Cursor.SetSuffixBounds(min, max)`.
- **Bulk operations:** `Tree.Load` replaces a tree bottom-up from a strictly ascending stream. `Tree.DeleteRange(lo, hi)` drops entire subtrees in `[lo, hi)` without per-key deletes. `Tree.EstimateSpan(lo, hi)` estimates the fraction of keyspace in `[lo, hi)` from interior fanout without decoding leaves.

### Encryption-at-Rest

Set `Options.EncryptionKey` to a 32-byte key to encrypt all meta slots, tree frames, retired-page-log segments, and overflow runs with C2SP `XAES-256-GCM`:

```go
import "crypto/rand"

key := make([]byte, 32)
if _, err := rand.Read(key); err != nil {
	log.Fatal(err)
}
db, err := pando.Create("secret.pando", pando.Options{EncryptionKey: key}, nil)
```

Opening an encrypted store without its matching key (or an unencrypted store with a key) returns `ErrInvalidKey` (never `ErrCorrupt`). Plaintext never enters `MAP_SHARED` or the OS page cache.

### Maintenance and Integrity Verification

`pando` reclaims retired space automatically into new allocations via its retired-page log. To shrink file size, coalesce fragmented free space, or verify on-disk integrity, use the explicit verbs or enable the background loop via `Options.Maintenance`:

- **`DB.Scrub(ctx)`:** Re-verifies every reachable page digest / AEAD tag and structure, bypassing verification caches. Walks the entire store to populate `rep.Faults` with every reachable fault, and returns a non-nil error wrapping `ErrCorrupt` whenever `len(rep.Faults) > 0` (only a clean scrub returns `(rep, nil)`).
- **`DB.CompactStep(ctx, budget)`:** Relocates live 4 KiB units off the file's tail into reclaimed lower space and drains/checkpoints across follow-up steps so the file's allocation frontier can shrink. Call repeatedly while `rep.Moved > 0` or `rep.Released` advances (or enable `Options.Maintenance`).
- **`DB.DefragStep(ctx, budget)`:** Advances incremental free-space defragmentation by one bounded slice to coalesce fragmented units into contiguous multi-unit runs.
- **`DB.SweepLeaked(ctx)`:** Reclaims units orphaned by `DropTreeLenient` or quarantined retired-page-log recovery.

### Error Handling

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
| `ErrTreeNotFound` / `ErrTreeExists` | Missing or duplicate tree name in `Tx.Tree` / `Tx.CreateTree` / `Tx.DropTree`. |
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
