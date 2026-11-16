# Issues

Tracked follow-ups. Each carries a concrete `Lands:` slot in `docs/plans/unified-engine.md` or an explicitly user-authorized `user decision`.

- **[write-load-lcp-hotspots-and-bench-coverage](write-load-lcp-hotspots-and-bench-coverage.md)** — multi-unit slab buffer pooling, zero-alloc `BranchBuffered` drain arenas, ping-pong bulk `Load` buffers, 8-byte word `lcp`/`compareLCP`, `visitRec` scratch reuse, and 5-package benchmark coverage gaps. *Lands: Chunk 5 of `docs/plans/unified-engine.md`.*
- **[encryption-at-rest](encryption-at-rest.md)** — store-level `XAES-256-GCM` encryption-at-rest with key commitment and epoch-retired `Snap`-pinned plaintext frame caching. *Lands: Chunk 6 of `docs/plans/unified-engine.md`.*
- **[deferred-close-out-campaigns](deferred-close-out-campaigns.md)** — full close-out `gomutant` mutation campaigns over `internal/file`, `internal/node`, `internal/tree`, `internal/pager`, and root `pando` using the vouches in `benchmarks/vouches` once upstream `gomutant` efficiency updates land. *Lands: user decision.*
- **[public-ci-and-release-workflows](public-ci-and-release-workflows.md)** — GitHub Actions CI/release workflows deferred while the repository is private to avoid draining hosted CI minutes; `pew` benchmarks and profiles run strictly on dedicated local hardware unless a self-hosted runner on this machine is configured. *Lands: user decision.*
