# pando

A single-process, embedded, ordered key-value storage engine for Go: copy-on-write B+trees with optional per-tree B-epsilon interior write buffering, fixed 4 KiB allocation units with per-tree `4..64 KiB` node sizes, prefix-compressed restart-group leaves, zero-copy mmap value reads, pinned-root snapshots, and replay-free shadow-paging durability.

Named for the quaking-aspen grove that is one clonal organism — many visible trunks, one shared root system.

`pando` serves two primary workload families in one engine:
- **Authoritative DNS (`mindns`):** zero-suffix (`SuffixWidth: 0`) trees, `every-commit` durability, zero-allocation borrowed wire-format reads, `SeekLT` predecessor proofs, sorted bulk `Load`, `DeleteRange`, and `DropTree`.
- **Versioned database storage (`protodb`):** HLC-suffixed (`SuffixWidth: 13`) MVCC trees, `anchored` sync durability paired with an external WAL, parallel disjoint-scope `UpdateScoped` commits, `EstimateSpan` selectivity estimation, `SetSuffixBounds` cold-subtree skipping, and `BranchBuffered` secondary index trees.

## Contracts and tracking

- Canonical specification: [`docs/specs/overview.md`](docs/specs/overview.md) (compiled and verified via `stipulator`).
- Active plan: [`docs/plans/unified-engine.md`](docs/plans/unified-engine.md).
- Deferred follow-ups: [`docs/issues/README.md`](docs/issues/README.md).

## Deterministic simulation (`godst`)

Consumers simulate `pando` unmodified through host-level primitives alone (`REQ-core-simulation-seam`) under the `godst` toolchain (`go1.27.4-dst.17`, `-tags dst`, `CGO_ENABLED=0`):

- Declare a host (`simulation.Host(name, fn)`), configure disk latency (`simulation.SlowDisk`) so commit writes and barriers span positive virtual time, create the store with `Create`, and run workloads concurrently with scheduled `simulation.CrashHost` cuts across both `CrashTear` modes.
- Reboot on a fresh host declaration, reopen with `Open`, and assert `REQ-core-simulation-seam`'s durability and consistency floors.
- Exercise I/O and process-lifecycle fault axes directly via `FailWriteback` / `HealWriteback`, `FailDisk` / `HealDisk`, `FailFile` / `HealFile`, sparse block-accounted `LimitDisk` / `UnlimitDisk`, `CorruptFile`, and `simulation.Process` + `simulation.CrashProcess(host, proc)`.

See `dst_test.go`, `dst_fault_test.go`, `dst_lock_test.go`, `dst_create_test.go`, `dst_clone_test.go`, `dst_model_test.go`, `dst_explore_test.go`, and `scripts/test-dst.sh`.

## Verification commands

```sh
go test -count=1 ./...
go test -race -p 2 -timeout 25m -count=1 ./...
./scripts/test-dst.sh
stipulator check
```
