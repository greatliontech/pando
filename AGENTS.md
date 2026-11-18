# `pando` Agent Guide

## 1. Package Architecture (5-Package Acyclic DAG)

Import DAG: `internal/file` and `internal/node` are leaves; `internal/pager -> {file, node}`; `internal/tree -> {node}` (decoupled from `pager` via `PageReader`/`PageWriter`); root `pando -> {file, node, pager, tree}`.

- **`internal/file`** (leaf; `stdlib` + `github.com/zeebo/xxh3`): 80B/152B meta-slot codec (`Meta`, `EncodeMeta`, `DecodeMeta`, `EncodeMetaSlot`, `ClassifyMeta`), dual-slot recovery (`Recover`, `RecoverStore`), and C2SP `XAES-256-GCM` AEAD primitives (`Cipher`, `SealFrame`, `OpenFrame`, `SealOverflowBody`, `OpenOverflowBody`, `KeyCheck`).
- **`internal/node`** (leaf; `stdlib` + `github.com/zeebo/xxh3`): Slotted `4..64 KiB` frames, prefix-compressed restart-group leaves, minimal-separator interior branches with unconditional separator truncation and per-page 16-byte `SuffixBounds` (`[12:28]`), inline + overflow extent codecs, and `xxh3` frame digests.
- **`internal/pager`** (`-> {file, node}`; `stdlib` + `golang.org/x/sys/unix`): Fixed `4096 B` allocation-unit shadow-paging allocator (`[]node.UnitRange` pool + RPL `0x08` segments), advisory `Flock`, `Fallocate`/`Pwrite`/`Fdatasync`, `MaxSize` read-only mmap + `mprotect` write windowing, `Madvise` hints, alternating meta-slot commits (`every-commit` and `anchored`), pinned-root snapshot tracking, and `forceSlab` + immutable 16-shard `plainCache` invalidated on post-`ReclaimFloor` unit reuse.
- **`internal/tree`** (`-> {node}`): Copy-on-write B+tree and `BranchBuffered` B-epsilon mutations, zero-copy forward/reverse cursors (`SeekGE`, `SeekLT`, `SetSuffixBounds`), `EstimateSpan` interior branch-divergence selectivity estimation, ping-pong bulk `Load`, `DeleteRange`, and `Tree.Drop` / `Tree.DropLenient` (backed by reusable paged `unitSet`).
- **`pando`** (root `github.com/greatliontech/pando`): Embedded multi-tree `DB`, zero-allocation read `View`, group-committed `Update` and parallel disjoint-scope `UpdateScoped` transactions (`Checkpoint`, `Tx.DropTree` / `Tx.DropTreeLenient`), maintenance (`SweepLeaked`, `CompactStep`, `DefragStep`, `Scrub`), and online `Snapshot.CloneTo`.

## 2. Contracts & Issue Queues

- **Authoritative specs:** `docs/specs/{overview,file-format,concurrency,reclamation,storage-strategies}.md` (bound in `.stipulator/`).
- **Tracked deferrals:** `docs/issues/README.md`.

## 3. Toolchains & Verification Commands

Always `unset ANTIGRAVITY_SOURCE_METADATA` before invoking `~/.local/bin/mlock` so `gofresh`, `stipulator`, and `pew` build-environment digests remain stable.

### Stock Go (`/usr/bin/go`) — Vet, Race, & `stipulator`

```bash
unset ANTIGRAVITY_SOURCE_METADATA && env PATH="/usr/bin:$HOME/go/bin:$HOME/.local/bin:$PATH" GOTOOLCHAIN=local ~/.local/bin/mlock run go vet ./...
unset ANTIGRAVITY_SOURCE_METADATA && env PATH="/usr/bin:$HOME/go/bin:$HOME/.local/bin:$PATH" GOTOOLCHAIN=local ~/.local/bin/mlock run go test -race -p 2 -timeout 25m -count=1 ./...
unset ANTIGRAVITY_SOURCE_METADATA && env PATH="/usr/bin:$HOME/go/bin:$HOME/.local/bin:$PATH" GOTOOLCHAIN=local ~/.local/bin/mlock run ~/go/bin/stipulator verify --no-test
unset ANTIGRAVITY_SOURCE_METADATA && env PATH="/usr/bin:$HOME/go/bin:$HOME/.local/bin:$PATH" GOTOOLCHAIN=local ~/.local/bin/mlock run ~/go/bin/stipulator check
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
unset ANTIGRAVITY_SOURCE_METADATA && env PATH="/usr/bin:$HOME/go/bin:$HOME/.local/bin:$PATH" GOTOOLCHAIN=local ~/.local/bin/mlock run ~/go/bin/gomutant ephemeral --test-pkg <pkg> --run <TestName> --batch - < edits.json

# DST-tagged selection (uses ~/.local/bin/go)
unset ANTIGRAVITY_SOURCE_METADATA && env PATH="$HOME/.local/bin:$HOME/go/bin:$PATH" GOTOOLCHAIN=local ~/.local/bin/mlock run ~/go/bin/gomutant ephemeral --tag dst --test-pkg . --run <TestName> --batch - < edits.json
```

### Benchmarks (`pew` under stock `/usr/bin/go`)

- Every new or reshaped benchmark arm must pass `-cpuprofile` / `-memprofile` subject-attribution checks (confirming the timed loop measures engine work, never setup).
- Always track `benchmarks/.profiles/sha256/` CAS blobs in git while keeping `benchmarks/.profiles/executables/` gitignored, and run **zero other commands** on the machine while `pew` executes.
- Current baseline posture: existing recordings in `benchmarks/` are pinned (`--pin`, `GOMAXPROCS=2`); do not mix `--pin` and unpinned recordings within one baseline set. Use `--pin` for incremental updates against a pinned store, or `--all` without `--pin` when replacing the full baseline set:

```bash
unset ANTIGRAVITY_SOURCE_METADATA && env PATH="/usr/bin:$HOME/go/bin:$HOME/.local/bin:$PATH" GOTOOLCHAIN=local ~/.local/bin/mlock run ~/go/bin/pew status ./...
# Incremental update matching a pinned store:
unset ANTIGRAVITY_SOURCE_METADATA && env PATH="/usr/bin:$HOME/go/bin:$HOME/.local/bin:$PATH" GOTOOLCHAIN=local MLOCK_QUIET_MAX=2h ~/.local/bin/mlock quiet "<reason>" ~/go/bin/pew run --pin --profile=cpu,alloc <pkg>
# Full-suite unpinned replacement:
unset ANTIGRAVITY_SOURCE_METADATA && env PATH="/usr/bin:$HOME/go/bin:$HOME/.local/bin:$PATH" GOTOOLCHAIN=local MLOCK_QUIET_MAX=2h ~/.local/bin/mlock quiet "<reason>" ~/go/bin/pew run --all --profile=cpu,alloc ./...
```

## 4. Standing Vouches

- **`benchmarks/vouches` and `.stipulator/policy.textproto` dynamic-state vouches must stay aligned:**
  - `github.com/zeebo/xxh3:key`: fixed `xxh3` secret constants.
  - `pgregory.net/rapid` post-init generator/lookup singletons and deterministic memo caches (`anyRuneGen`, `anyRuneGenNoNL`, `charClassGens`, `compiledRegexps`, `defaultRunes`, `defaultTables`, `expandedTables`, `regexpNames`, `visBitSetColor`, `visBitUnsetColor`, `visTmpl`).
