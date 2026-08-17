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

## Working on it

```
stipulator compile        # compile the spec corpus
stipulator gate           # coverage gate (design-stage gaps declared)
cd spike && go test ./... # layout/buffer harnesses: oracles + property tests
```

Benchmarks in `spike/` are decision evidence; see the corresponding
commit messages for the recorded numbers and the machines they came from.
