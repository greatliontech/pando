# pando

A single-process, embedded, ordered key-value storage engine for Go:
copy-on-write B+trees with optional B-epsilon message buffering, over
memory-mapped fixed-size pages, zero-copy reads, pinned-root snapshots,
and shadow-paging durability with no log.

Named for the quaking-aspen grove that is one clonal organism — many
visible trunks, one root system: a copy-on-write organism for a
copy-on-write engine.

pando targets two concrete consumers: an authoritative DNS server
(read-dominated, values served as borrowed wire-format slices) and a
protobuf database (layered multi-version concurrency control over
hybrid-logical-clock key suffixes).

## Status

Under construction, most tiers live: pages, pager, copy-on-write tree,
cursors, the registry and public DB surface (group commit),
reclamation — pinned snapshots, the retired-page log, free-page reuse,
DropTree, the anchored sync mode (in-memory commits with durable
checkpoints) — epsilon buffering (per-tree B-epsilon interior
buffers with merged scans; an unbuffered tree pays nothing), and
bulk load (a bottom-up builder writing through map-write windows,
with large values taking the same path). Crash
safety is exercised three ways: a fault-injecting vfs sweep, mutation
testing, and a deterministic-simulation tier (`scripts/test-dst.sh`)
running the real engine under seed-swept crash schedules. The
contract lives in
[docs/specs](docs/specs/overview.md), compiled and verified with
stipulator; deferred work is tracked in
[docs/issues](docs/issues/README.md). Measured evidence — winning and
losing candidates alike — lives in the commit history.

## Simulating the engine

A consumer's deterministic simulation drives the real engine
through the host alone — there is no engine hook, and none is
needed (REQ-core-simulation-seam). The pattern the engine's own
tier uses, under the godst toolchain (`testing/simulation`, the
`dst` build tag, cgo off):

- Declare a host, give its disk a per-operation latency
  (`simulation.SlowDisk`) so every commit's I/O spans virtual
  time, create the store inside it (`Create`; `Open` opens an
  existing store only) and run the workload on its own goroutine.
- Place the crash from the test goroutine: sleep to the point the
  schedule wants — any point after a closure returned and before
  its Update returned lands inside that commit's I/O, wherever the
  commit does disk I/O (the clause's rationale says where) — then
  `simulation.CrashHost`. The clock moves only inside disk
  operations, so without the disk latency a workload completes at
  t=0 and no cut lands inside it, and with it a FIXED sleep lands
  on the same operation of the same commit on every seed: spread
  the offset across the sweep (the engine's `dstCut` strides one
  commit's span by the seed's index plus a per-seed jitter) and
  check after the cut that the workload had not completed. Run
  each schedule under both crash policies (`CrashTear` off: the
  durable image alone; on: page-granular subset persistence).
- Declare a fresh host for the reboot, reopen, and verify against
  REQ-core-simulation-seam's floors — the clause, not a restatement
  here, is what to assert.
- Inject faults with the host's own axes — `FailWriteback` /
  `HealWriteback`, `FailDisk` / `HealDisk`, `FailFile` / `HealFile`,
  `LimitDisk` / `UnlimitDisk`, `CorruptFile`, `SlowDisk`, and
  `simulation.Process` with `simulation.Crash` for a process crash
  — and verify the answers the clause names.

The engine's tier (`dst_test.go`, `dst_fault_test.go`,
`dst_lock_test.go`, `scripts/test-dst.sh`) is the worked example of
each.

## Working on it

```
stipulator compile        # compile the spec corpus
stipulator gate           # coverage gate (design-stage gaps declared)
cd spike && go test ./... # layout/buffer harnesses: oracles + property tests
```

Benchmarks in `spike/` are decision evidence; see the corresponding
commit messages for the recorded numbers and the machines they came from.
