# pando

Single-process embedded storage engine for Go: copy-on-write B+/B-epsilon
trees over mmap, zero-copy reads, shadow paging, no WAL. Two consumers:
mindns (authoritative DNS; read-dominated, wire-format values) and protodb
(protobuf database; layered MVCC over HLC-suffixed keys — pando is
protodb's storage engine and the ONLY one, by decision). Reference
engines: grove (`../grove`, the single-process PoC this replaces) and gmdb
(`../gmdb`, the multi-process sibling — knowledge flows both ways, code
does not). Built: page tier, pager,
COW tree, cursors, registry, the public DB surface (group commit),
reclamation (pinned snapshots, retired-page log, free reuse, DropTree,
anchored sync, the DST tier), epsilon buffering (full-drain
B-epsilon with the merge cursor), and fresh-region writes (mprotect
map-write windows; the bottom-up bulk loader and the windowed
overflow-run writer on top), the engine-tier range delete, parallel
apply (scoped batches partitioned over worker shards under one root
swap), the flush-policy surface (per-tree fence/sidecar/drain knobs
persisted in the registry record), the maintenance loop (leak
sweep, scrub, incremental compaction with frontier release), and the
snapshot surface (striped pin counters, the public long-lived
Snapshot with drain-gated close, open-snapshot stats), the
composed-engine pass, the Pebble comparison measurements
(per-arm production fidelity, per-tree write attribution, the
results corpus + JOINT.md), and the reclamation optimization
program (pin-aware interval reuse with alloc tracking, the
maintenance objective fix, defrag circuits over the packed-window
ledger, bounded-chase demand with marker-recorded targeted reclaim, the
typed-scan completion of every structural walk, the maintenance
objective predicate with edge-armed acceleration and the oversized
budget escalation, the post-program profile re-rank, and the pool
structure — the sorted coalescing free pool with the lazy serving
invariant and the one servable-subrange walk every judge and placer
shares)
are live, and the index write-amp structural redesign (per-kind
write attribution, the tombstone-faithful trace with the
index-churn and index-val brackets, and sidecar chains — deep
per-tree buffering under a registry-persisted depth bound; depth 8
is the measured knee) is landed, the swap decision is DECIDED (pando is protodb's sole
engine), and the engine build is complete — the r2 reference
baseline and its synthesis live in comparebench/results/ (JOINT.md).
The storage-strategies plan is CLOSED (chunks 1-9 landed; per-tree
node geometry is live public capability — registry NodeSizeExp,
node-run serving, whole-run walks, units 1024-4096 — while the
small-node index ADOPTION — 2K measured, 1K by domination —
retired by its own criterion: the byte and scan-tax clauses have an
empty conjunction at production shape,
comparebench/results/GEOMETRY.md). The strategy-seam spec stands
(docs/specs/storage-strategies.md); further research directions are
scheduled from the issues ledger by user decision. The consolidation
pass is CLOSED (twelve chunks: nine collapses landed, two retired by
measurement with the duplication documented as deliberate, the
no-window layering documented; surviving candidates live in
docs/issues/consolidation-candidates.md).

## Repo map

- `docs/specs/` — the stipulator-managed corpus (the contract). Overview
  pins identity and root invariants; file-format pins the wire tier
  (complete: both leaf layouts, both branch layouts, message buffers,
  overflow, suffix bounds).
- `docs/issues/` — the ledger (indexed in its README). Every deferred
  design direction, optimization, and consumer-contract input lives here
  with a `Lands:` trigger. This is where "what next" comes from.
- `internal/` — the engine: node (byte-pure page algebra), tree
  (format-blind structure; owns the interfaces both seams consume),
  pager (durability: mapping, allocation, commit I/O, snapshots), file
  (meta slots). The root package is the only public surface and the one
  wiring point. The measurement spikes that decided the wire tier are
  deleted (recovery: `git log --all -- spike/`); `spike/idxleaf` —
  the index-leaf encoding spike behind the sidecar-chain design — is
  live.
- Measured numbers and losing candidates live in **commit messages** —
  `git log` is the lab notebook.

## Toolchain

- **stipulator** (spec compiler/verifier): `stipulator compile` and
  `stipulator gate` from the repo root; the MCP server roots by cwd, so a
  session started in this repo needs nothing. The CLI is the
  verification of record: the MCP server has served a stale compile
  and reported a pass the CLI rejected — a gate claim entering review
  comes from the CLI. Design-stage idiom: every
  requirement carries a gap with `covered(<itself>)` — declare per
  requirement (the bulk `--req` form shares ONE landing condition; 22
  gaps were once mis-targeted that way).
- **Tests**: `go test ./...` from the repo root (root go.mod). NEVER
  pipe `go test` through `tail`/`grep` inside a `&&` chain: the pipe
  launders the exit code and the guard becomes decorative (this slipped
  through repeatedly).
- **Benchmarks**: THIS host (Ryzen AI 9 HX 370, 24 threads) is the
  measurement machine; it is shared with other agent sessions, so
  every measurement runs under the machine lock — `mlock quiet
  "<reason>" <cmd>` for anything load-sensitive, `mlock run <cmd>`
  for heavy work — run in the harness's background mode (never a
  foreground wait, never a shell detached from the harness). Cross-run absolute numbers are not comparable —
  only within-run. **A/B pairs run through pew** (`pew ab --pin
  --count 6 --bench <X> --ref HEAD ./<pkg>/`, wrapped in `mlock
  quiet`): the working tree against its direct parent, both sides
  built first, executions interleaved per iteration, Mann-Whitney
  verdict — on the WORKING TREE, pre-commit, because a change set's
  numbers ride its commit message. Commits (post-convergence) push to
  `origin`.
- **pew** (`~/go/bin/pew`, source in `../pew`) is adopted in full:
  baselines are recorded ON THIS MACHINE with `pew run` and compared
  with `pew stat`; `pew ab` is the pre-commit pair when a recording
  is not wanted. Recordings from any other machine are not baselines
  here. **gomutant** is available. Long campaigns
  run at night; daytime verification uses `gomutant ephemeral` and
  `--symbol`-targeted runs. Long-running commands run in the
  harness's background mode, which captures their output to a task
  file readable while they run and notifies on exit — never `| tail`
  (it buffers the log until exit, so nobody has eyes on progress),
  never a detached shell with a log-polling loop.
- **DST tier** (live): `scripts/test-dst.sh` runs the real engine in
  godst simulation bubbles (the fork toolchain lives at
  `~/repos/github.com/greatliontech/godst`, invoked through the
  `godst` wrapper on PATH; `dst` build tag, cgo off) —
  crash schedules over the simulated host filesystem, seed-swept.
  The engine's vfs speaks std `syscall` (not x/sys) because the fork
  models mmap only through the managed entry points. Caught the
  missing directory-fsync-at-creation bug on its first schedule.

## Method (project-specific reinforcements)

- **Perf is continuous, not end-loaded** (user directive): every chunk
  carries its own benchmark and profile slot — the tier it lands gets
  quiet numbers and a pprof pass before the chunk closes, and
  regressions or accidental costs are fixed while the code is fresh.
  The optimization plan chunk remains the systematic cross-tier pass
  over the composed engine, not the place where per-tier perf debt
  accumulates. **Numbers guide every change** (user directive,
  2026-08-23): profiling — pprof, not only benchmark comparison —
  AND paired benchmarks run as early as possible for any
  production-path change, at change granularity (not finer), never
  retroactively. A/B pairs run IN ONE `pew ab` session against the
  direct parent — and even then, ±1-3% arm-level deltas are not by
  themselves evidence of a mechanism: in-tree code-layout shifts
  manufacture both fake regressions and fake recoveries at p<=0.001.
  Confirm against codegen (`-gcflags=-m`, symbol sizes) before
  believing either direction, and only then fix.
- **Every change set runs the adversarial review loop before its
  commit** — close-out and "small" deltas included; a post-commit
  review is the exception that requires immediate remediation, never
  the norm.

- Wire-tier decisions are spiked before they are specced: candidates
  incl. naive controls, oracle + property tests first, corpora derived
  from consumer contracts (the corpus IS the conclusion — both reviews
  punished corpus bias hardest), benchmarks on both machines, adversarial
  review per round, mutation-test every load-bearing fix. Retired
  candidates stay in the spike with their numbers in the commit message.
- Deterministic synthetic fixtures beat corpus-derived ones for fault
  detection: corpus content can hide stomps by coincidence (a guard
  mutant survived two corpus-based oracles and died only on a 0xAA
  fixture).
- Per-tree configuration is load-bearing, not a nicety: buffering
  measured net-negative for burst-local workloads, so epsilon=1 must
  stay free (the descend-identity invariant in the file-format spec).
- **DST is always correct** (user directive): defects or model
  deficiencies in the DST/crash harnesses THEMSELVES are
  stop-everything work, folded on the spot — never parked in the
  ledger; and every chunk's DST run gates its commit. Commits
  always push (both remotes).
- **Mechanism designs run the enumeration discipline** (user
  directive): a mechanism choice (allocator, addressing, amortizer,
  walk shape) names its candidate designs — the general forms
  included — and scores them on correctness, robustness,
  efficiency, and quality ONLY. Effort, rewrite scale, and
  "smallest change" are never metrics and never tiebreakers; they
  re-enter only as chunk decomposition after the design is chosen.
- **First-principles discipline** (user directive): pando is
  maximally optimal from first principles
  PER DECLARED TREE SHAPE; consumers declare shapes and comply —
  never the reverse. A tree is a workload-shape contract; the engine
  owns what optimal means for each shape (floor analyses set
  targets, the spike method's measurements keep them honest — derive
  the floor, measure the distance, spike the gap). Shape contracts
  are absolute: every trade (zero-copy, read tax, space) is opt-in
  per tree and priced; "consumers comply" never means consumers
  absorb regressions.

## Sibling repos (context sources)

`../protodb` (its docs/specs/engine-interface.md + mvcc.md carry its
shape declarations — what it asks pando's shape vocabulary to cover), `../mindns` (docs/storage-design.md +
docs/perf/query-path-benchmarks.md carry the DNS requirements and the
latency targets), `../grove` (bench_dns_test.go has the query shapes;
its docs/issues are known gaps pando resolves), `../gmdb` (the
multi-process sibling; its distilled mechanism ledger is fully
dispositioned — landed through the reclamation chunk or retargeted
into the surviving issue docs; recovery of the original ledger:
`git log --all -- docs/issues/gmdb-backports.md`).
