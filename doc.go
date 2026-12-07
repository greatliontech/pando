// Package pando provides an embedded, ordered key-value storage engine built on
// copy-on-write B+trees (with optional per-tree B-epsilon buffered branches)
// over a memory-mapped file.
//
// A [DB] holds any number of named ordered [Tree] keyspaces that commit
// atomically through a single root swap, with replay-free shadow-paging
// durability, snapshot isolation, optional store-level XAES-256-GCM
// encryption-at-rest, and zero-copy borrowed reads.
//
// # Opening a Store
//
// Use [Open] to open an existing store (never creating one), [Create] to build
// and atomically install a new store at a non-existent path, or [OpenOrCreate]
// to open an existing store or initialize a new one safely across concurrent
// openers. Set [Options.Memory] with an empty path on [Create] or
// [OpenOrCreate] for an ephemeral in-memory store backed by anonymous virtual
// memory.
//
// # Transactions and Lifetimes
//
// Read transactions run through [DB.View] or [Snapshot.View]; write
// transactions run through [DB.Update], [DB.UpdateContext], [DB.UpdateScoped],
// or [DB.UpdateScopedContext]. Concurrent updates batch automatically under one
// commit barrier pair, and disjoint [DB.UpdateScoped] scopes apply in parallel
// while preserving serial arrival-order equivalence.
//
// Every [*Tx], [*Tree], and [*Cursor] handle is valid only until its enclosing
// closure returns (or until [Tx.DropTree] or [Tx.DropTreeLenient] drops that
// tree). Value slices returned by [Tree.Get] and [Cursor.Value] are borrowed
// read-only slices valid until the closure returns (and in a write transaction,
// until that tree is next mutated); never modify them, and copy before mutating
// or retaining longer. [Cursor.Key] returns a read-only slice valid only until
// the next cursor positioning call or closure exit; do not modify it.
//
// Mutating a tree invalidates open cursors on that tree ([Cursor.Err] reports
// [ErrCursorInvalidated]). If any mutating operation fails mid-flight inside an
// update closure, the transaction becomes abort-only and rolls back even if the
// closure returns nil.
//
// # Durability and Access Modes
//
// By default every non-empty commit batch syncs durably before returning. Set
// [Options.Anchored] to publish commits in memory and sync explicitly via
// [DB.Checkpoint], [DB.CheckpointContext], or [DB.Close].
//
// Default opens lock the store file exclusively for one process with zero
// coordination overhead. Set [Options.ReadOnly] for shared zero-write access
// (including on read-only mounts), or [Options.CrossProcess] for local
// 1-writer + N-reader coordination via a disposable <path>.lock sidecar paired
// with [Tx.Seq] and [DB.WaitCommit].
//
// # Error Handling
//
// Match sentinel errors of type [Error] with [errors.Is]. [ErrDigest] and
// [ErrStructure] both unwrap to [ErrCorrupt]. Configuration errors such as
// [ErrInvalidKey] and [ErrMaxSize] never wrap [ErrCorrupt]. If a durability
// barrier fails, the handle latches with [ErrFaulted] until closed and
// reopened.
//
// # Platform Requirements
//
// Package pando requires a 64-bit platform on linux, darwin, freebsd, or
// windows (Windows 10 1803+ / Server 2019+ for writable and cross-process
// modes) and a local filesystem supporting mmap and advisory file locks.
package pando
