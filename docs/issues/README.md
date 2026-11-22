# Issues

Tracked follow-ups. Each carries a concrete `Lands:` trigger.

- **[deferred-close-out-campaigns](deferred-close-out-campaigns.md)** — full close-out `gomutant` mutation campaigns over `internal/file`, `internal/node`, `internal/tree`, `internal/pager`, and root `pando` using the vouches in `benchmarks/vouches` once upstream `gomutant` efficiency updates land. *Lands: user decision.*
- **[public-ci-and-release-workflows](public-ci-and-release-workflows.md)** — GitHub Actions CI/release workflows deferred while the repository is private to avoid draining hosted CI minutes; `pew` benchmarks and profiles run strictly on dedicated local hardware unless a self-hosted runner on this machine is configured. *Lands: user decision.*
- **[refresh-pew-baselines](refresh-pew-baselines.md)** — refresh clean-tree unpinned `pew` baselines (`77/77 valid`) under stock `/usr/bin/go` and `mlock quiet` following the `greatliontech/xaes` cutover (deferred by explicit user decision). *Lands: user decision.*
