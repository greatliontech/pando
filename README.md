# pando

An embedded, ordered key-value storage engine for Go across `linux`, `darwin`, `freebsd`, and `windows`: copy-on-write B+trees with optional per-tree B-epsilon interior write buffering, fixed 4 KiB allocation units with per-tree `4..64 KiB` node sizes, prefix-compressed restart-group leaves, zero-copy mmap value reads, optional store-level C2SP `XAES-256-GCM` encryption-at-rest, pinned-root snapshots, replay-free shadow-paging durability, zero-overhead single-process ownership by default, zero-write shared read-only access (`Options.ReadOnly`), and opt-in `1 writer + N readers` local cross-process coordination (`Options.CrossProcess`, `OpenOrCreate`, `Tx.Seq`, `DB.WaitCommit`).

Named for the quaking-aspen grove that is one clonal organism — many visible trunks, one shared root system.

`pando` serves three primary workload families in one engine without mutual tax:
- **Authoritative DNS (`mindns`):** zero-suffix (`SuffixWidth: 0`) trees, `every-commit` durability, zero-allocation borrowed wire-format reads, `SeekLT` predecessor proofs, sorted bulk `Load`, `DeleteRange`, and `DropTree`.
- **Versioned database storage (`protodb`):** HLC-suffixed (`SuffixWidth: 13`) MVCC trees, `anchored` sync durability paired with an external WAL, parallel disjoint-scope `UpdateScoped` commits, `EstimateSpan` selectivity estimation, `SetSuffixBounds` cold-subtree skipping, and `BranchBuffered` secondary index trees.
- **Shared multi-process local state (`ocifs`, `gitfs`):** daemon and CLI processes sharing one local store under `Options.CrossProcess` (`1 writer + N readers`, `every-commit` durability), atomic first-opener initialization via `OpenOrCreate`, transaction sequence inspection via `Tx.Seq`, and cross-process commit wakeups via `DB.WaitCommit`.

## Contracts and tracking

- Canonical specification: [`docs/specs/overview.md`](docs/specs/overview.md) (compiled and verified via `stipulator`).
- Deferred follow-ups: [`docs/issues/README.md`](docs/issues/README.md).

## Deterministic simulation (`godst`)

Consumers simulate `pando` unmodified through host-level primitives alone (`REQ-core-simulation-seam`) under the `godst` toolchain (`go1.27.4-dst.17`, `-tags dst`, `CGO_ENABLED=0`):

- Declare a host (`simulation.Host(name, fn)`), configure disk latency (`simulation.SlowDisk`) so commit writes and barriers span positive virtual time, create the store with `Create`, and run workloads concurrently with scheduled `simulation.CrashHost` cuts across both `CrashTear` modes.
- Reboot on a fresh host declaration, reopen with `Open`, and assert `REQ-core-simulation-seam`'s durability and consistency floors.
- Exercise I/O and process-lifecycle fault axes directly via `FailWriteback` / `HealWriteback`, `FailDisk` / `HealDisk`, `FailFile` / `HealFile`, sparse block-accounted `LimitDisk` / `UnlimitDisk`, `CorruptFile`, and `simulation.Process` + `simulation.CrashProcess(host, proc)`.

See `dst_test.go`, `dst_fault_test.go`, `dst_lock_test.go`, `dst_create_test.go`, `dst_clone_test.go`, `dst_coord_test.go`, `dst_crossproc_test.go`, `dst_model_test.go`, `dst_explore_test.go`, and `scripts/test-dst.sh`.

## Verification commands

```sh
go test -count=1 ./...
go test -race -p 2 -timeout 25m -count=1 ./...
./scripts/test-dst.sh
stipulator check
```
