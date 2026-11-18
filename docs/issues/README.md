# Issues

Tracked follow-ups. Each carries a concrete `Lands:` trigger.

- **[deferred-close-out-campaigns](deferred-close-out-campaigns.md)** — full close-out `gomutant` mutation campaigns over `internal/file`, `internal/node`, `internal/tree`, `internal/pager`, and root `pando` using the vouches in `benchmarks/vouches` once upstream `gomutant` efficiency updates land. *Lands: user decision.*
- **[public-ci-and-release-workflows](public-ci-and-release-workflows.md)** — GitHub Actions CI/release workflows deferred while the repository is private to avoid draining hosted CI minutes; `pew` benchmarks and profiles run strictly on dedicated local hardware unless a self-hosted runner on this machine is configured. *Lands: user decision.*
- **[unpinned-valid-pew-baselines](unpinned-valid-pew-baselines.md)** — discharge `gofresh` `unverifiable` causes (non-`errors.New` package-level sentinel/slice variables and deterministic `internal/file` AEAD benchmark purity) and replace the pinned `-2` baseline set with unpinned `valid` `pew` recordings. *Lands: after `protodb` rederivation close-out.*
