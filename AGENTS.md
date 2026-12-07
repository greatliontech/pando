# `pando` Agent Guide

## 1. Package Architecture (5-Package Acyclic DAG)

Import DAG: `internal/file` and `internal/node` are leaves; `internal/pager -> {file, node}`; `internal/tree -> {node}` (decoupled from `pager` via `PageReader`/`PageWriter`); root `pando -> {file, node, pager, tree}`.

- **`internal/file`** (leaf; `stdlib` + `github.com/greatliontech/xaes` + `github.com/zeebo/xxh3`): 96B/152B meta-slot codec (`Meta`, `NewStoreID`, `EncodeMeta`, `DecodeMeta`, `EncodeMetaSlot`, `ClassifyMeta`), dual-slot recovery (`Recover`, `RecoverStore`), and C2SP `XAES-256-GCM` AEAD primitives (`Cipher`, `SealFrame`, `OpenFrame`, `SealOverflowBody`, `OpenOverflowBody`, `KeyCheck`).
- **`internal/node`** (leaf; `stdlib` + `github.com/zeebo/xxh3`): Slotted `4..64 KiB` frames, prefix-compressed restart-group leaves, minimal-separator interior branches with unconditional separator truncation and per-page 16-byte `SuffixBounds` (`[12:28]`), inline + overflow extent codecs, and `xxh3` frame digests.
- **`internal/pager`** (`-> {file, node}`; `stdlib` + `golang.org/x/sys/{unix,windows}`): Fixed `4096 B` allocation-unit shadow-paging allocator (`[]node.UnitRange` pool + RPL `0x08` segments), cross-OS `osVFS` (`linux`, `darwin`, `freebsd`, `windows`: advisory `Flock`/`LockFileEx`, `Fallocate`/`Pwrite`/`Fdatasync`/`F_FULLFSYNC`/`FlushFileBuffers`, `MaxSize` read-only mmap / Windows `VirtualAlloc2` placeholders + Linux `mprotect` write windowing, `Madvise` hints), ephemeral anonymous-VM `MemoryVFS` (`vfs_mem*.go`: lazy `mprotect`/`VirtualAlloc` page commit and tail decommit), opt-in `<db>.lock` cross-process `Coordinator` (`StoreID`, `ShrinkSeq`, `F_OFD_SETLK` / `LockFileEx` / `.readers-<nonce>` reader slots, `SYS_FUTEX` / poll `WaitCommit`), alternating meta-slot commits (`every-commit` and `anchored`), pinned-root snapshot tracking, and `forceSlab` + immutable 16-shard `plainCache` invalidated on post-`ReclaimFloor` unit reuse.
- **`internal/tree`** (`-> {node}`): Copy-on-write B+tree and `BranchBuffered` B-epsilon mutations, zero-copy forward/reverse cursors (`SeekGE`, `SeekLT`, `SetSuffixBounds`), `EstimateSpan` interior branch-divergence selectivity estimation, ping-pong bulk `Load`, `DeleteRange`, and `Tree.Drop` / `Tree.DropLenient` (backed by reusable paged `unitSet`).
- **`pando`** (root `github.com/greatliontech/pando`; `+ github.com/greatliontech/hamt`): Embedded multi-tree `DB` (`Open`, `Create`, `OpenOrCreate`, `Options.Memory`, `Options.ReadOnly`, `Options.NoFullFsync`, opt-in `Options.CrossProcess`), zero-allocation read `View`, `Tx.Seq` + `DB.WaitCommit`, group-committed `Update`/`UpdateContext` and parallel disjoint-scope `UpdateScoped`/`UpdateScopedContext` transactions (`Checkpoint`, `Tx.DropTree` / `Tx.DropTreeLenient`), maintenance (`SweepLeaked`, `CompactStep`, `DefragStep`, `Scrub`), and online `Snapshot.CloneTo`.

## 2. Contracts & Issue Queues

- **Authoritative specs:** `docs/specs/{overview,file-format,concurrency,reclamation,storage-strategies}.md` (bound in `.stipulator/`).
- **Tracked deferrals:** `docs/issues/README.md`.

## 3. Toolchains, Exhaustive Testing, & Verification Commands

Always `unset ANTIGRAVITY_SOURCE_METADATA` before invoking `~/.local/bin/mlock` so `gofresh`, `stipulator`, and `pew` build-environment digests remain stable.

- **Exhaustive case-matrix testing (cases, never mere LOC):** Cover combinatorial feature interactions, degenerate/boundary inputs, error/recovery paths, and independent reference oracles using the appropriate mechanism per surface: `rapid` property/state-machine tests for B+tree/B-epsilon/allocator invariants, `Fuzz*` targets for on-disk frame/meta/extent/AEAD wire codecs, table-driven matrices for validation and edge boundaries, and `-tags dst` simulation + DPOR `ExploreTest` for concurrency, torn writes, `LimitDisk`, bitrot, and crash recovery.

### Stock Go (`/usr/bin/go`) — Vet, Race, & `stipulator`

```bash
unset ANTIGRAVITY_SOURCE_METADATA && env PATH="/usr/bin:$HOME/.local/bin:$HOME/go/bin:$PATH" GOTOOLCHAIN=local ~/.local/bin/mlock run go vet ./...
unset ANTIGRAVITY_SOURCE_METADATA && env PATH="/usr/bin:$HOME/.local/bin:$HOME/go/bin:$PATH" GOTOOLCHAIN=local ~/.local/bin/mlock run go test -race -p 2 -timeout 25m -count=1 ./...
unset ANTIGRAVITY_SOURCE_METADATA && env PATH="/usr/bin:$HOME/.local/bin:$HOME/go/bin:$PATH" GOTOOLCHAIN=local ~/.local/bin/mlock run ~/.local/bin/stipulator verify --no-test
unset ANTIGRAVITY_SOURCE_METADATA && env PATH="/usr/bin:$HOME/.local/bin:$HOME/go/bin:$PATH" GOTOOLCHAIN=local ~/.local/bin/mlock run ~/.local/bin/stipulator check
```

### Deterministic Simulation (`go1.27.4-dst.17` at `~/.local/bin/go`)

```bash
unset ANTIGRAVITY_SOURCE_METADATA && env PATH="$HOME/.local/bin:$HOME/go/bin:$PATH" GOTOOLCHAIN=local ~/.local/bin/mlock run go vet -tags dst ./...
unset ANTIGRAVITY_SOURCE_METADATA && env PATH="$HOME/.local/bin:$HOME/go/bin:$PATH" GOTOOLCHAIN=local ~/.local/bin/mlock run ./scripts/test-dst.sh
unset ANTIGRAVITY_SOURCE_METADATA && env PATH="$HOME/.local/bin:$HOME/go/bin:$PATH" GOTOOLCHAIN=local ~/.local/bin/mlock run go test -tags dst -race -count=1 -run '^TestDSTExplore|^TestDSTSometimesMixedNemesis$/^explore-' .
```

### Mutation Probes (`gomutant`)

```bash
# Stock build selection (uses stock /usr/bin/go)
unset ANTIGRAVITY_SOURCE_METADATA && env PATH="/usr/bin:$HOME/.local/bin:$HOME/go/bin:$PATH" GOTOOLCHAIN=local ~/.local/bin/mlock run ~/.local/bin/gomutant ephemeral --test-pkg <pkg> --run <TestName> --batch - < edits.json

# DST-tagged selection (uses ~/.local/bin/go)
unset ANTIGRAVITY_SOURCE_METADATA && env PATH="$HOME/.local/bin:$HOME/go/bin:$PATH" GOTOOLCHAIN=local ~/.local/bin/mlock run ~/.local/bin/gomutant ephemeral --tag dst --test-pkg . --run <TestName> --batch - < edits.json
```

### Benchmarks (`pew` under stock `/usr/bin/go`)

- Every new or reshaped benchmark arm must be audited ephemerally with `go tool pprof` (`-top` and `-list` over scratch `-cpuprofile` and `-memprofile` captures outside the repo) for **both** subject attribution (confirming the timed loop measures engine work, never setup/teardown) **and** engine hotspots (tightening avoidable heap allocations, copies, or inner-loop bottlenecks before locking baselines).
- Profiles are ephemeral optimization tools and are never committed (`benchmarks/.profiles/` is gitignored); `benchmarks/` tracks pure statistical `pew` baselines only. Run **zero other commands** on the machine while `pew` executes.
- Baseline posture: `benchmarks/` holds unpinned `valid` recordings (`pew status ./...` -> `104/104 valid`). Keep all package-level error sentinels as `const` string-backed error types (forbidding package-level `errors.New(...)`, cross-package `var` aliases, or `fmt.Errorf` globals), avoid non-`sync.Pool` writable package-level slice/array/struct globals (e.g. return zero-length slices via a `var b [0]byte; return b[:0:0]` helper), and mark deterministic `Benchmark*` declarations `//gofresh:pure` so unpinned `pew status ./...` remains `valid` and `stipulator check` has zero uncacheable sentinel witnesses:

```bash
unset ANTIGRAVITY_SOURCE_METADATA && env PATH="/usr/bin:$HOME/.local/bin:$HOME/go/bin:$PATH" GOTOOLCHAIN=local ~/.local/bin/mlock run ~/.local/bin/pew status ./...
unset ANTIGRAVITY_SOURCE_METADATA && env PATH="/usr/bin:$HOME/.local/bin:$HOME/go/bin:$PATH" GOTOOLCHAIN=local MLOCK_QUIET_MAX=2h ~/.local/bin/mlock quiet "<reason>" ~/.local/bin/pew run ./...
```

## 4. Standing Vouches

- **`benchmarks/vouches` and `.stipulator/policy.textproto` dynamic-state vouches must stay aligned:**
  - `github.com/greatliontech/hamt:defaultSeed`: per-process `maphash.Seed` initialized once at package init.
  - `github.com/zeebo/xxh3:key`: fixed `xxh3` secret constants.
  - `pgregory.net/rapid` post-init generator/lookup singletons and deterministic memo caches (`anyRuneGen`, `anyRuneGenNoNL`, `charClassGens`, `compiledRegexps`, `defaultRunes`, `defaultTables`, `expandedTables`, `regexpNames`, `visBitSetColor`, `visBitUnsetColor`, `visTmpl`).
