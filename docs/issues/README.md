# Issues

Deferred follow-ups. Each carries a `Lands:` trigger naming a chunk of the active plan (`docs/plans/unified-engine.md`), a checkable condition, or `user decision`.

- **[consolidation-candidates](consolidation-candidates.md)** — collapse page-layout enumerations, unify `SameLogicalKey` onto one `internal/node` predicate, fold `walkReach` onto a single-pass leaf hook, unify create-then-install VFS helpers, eliminate warm `View` read allocations, and add leaf-header `ExtentCount`. *Lands: 2.*
- **[witness-pass](witness-pass.md)** — bind existing and new property/structural witnesses across `internal/node`, `internal/tree`, `internal/pager`, and root `pando`, retracting remaining placeholder coverage gaps with `stipulator check` green. *Lands: 3.*
- **[wedge-starvation-fixture](wedge-starvation-fixture.md)** — deterministic placement-starvation fixture enforcing the defrag wedge path's `base + treeIdx + 1` rotation advancement. *Lands: 3.*
- **[deferred-close-out-campaigns](deferred-close-out-campaigns.md)** — full close-out `gomutant` mutation campaigns over `internal/pager` and root `pando` under `--vouch github.com/zeebo/xxh3:key` after all tests land. *Lands: 3.*
- **[index-leaf-encodings](index-leaf-encodings.md)** — trie and posting-run leaf layouts for space and scan locality on high-fanout secondary index shapes. *Lands: user decision.*
- **[page-transforms](page-transforms.md)** — per-tree compression and encrypt-at-rest transform seam with opt-in owned-byte read returns. *Lands: user decision.*
- **[comparebench-pebble-arm-toolchain](comparebench-pebble-arm-toolchain.md)** — `comparebench`'s `pebble` arm fails to compile on `go 1.27` (`cockroachdb/swiss` linknames); `./cmd/pandoarm` builds cleanly. *Lands: when a new `pebble`-arm comparison run is requested (`cd comparebench && go build ./...`).*
