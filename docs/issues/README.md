# Issues

Tracked follow-ups. Each carries a concrete `Lands:` trigger.

- **[deferred-close-out-campaigns](deferred-close-out-campaigns.md)** — full close-out `gomutant` mutation campaigns over `internal/file`, `internal/node`, `internal/tree`, `internal/pager`, and root `pando` using the vouches in `benchmarks/vouches` once upstream `gomutant` efficiency updates land. *Lands: user decision.*
- **[maint-loop-foreground-yield](maint-loop-foreground-yield.md)** — yield `maintTick`'s multi-pair acceleration burst when concurrent `Update` or `UpdateScoped` work is queued or applying on the write path (`WritePressure().Backlog > 0`) in standalone `Options.Maintenance` deployments. *Lands: user decision.*
- **[public-ci-and-release-workflows](public-ci-and-release-workflows.md)** — GitHub Actions CI/release workflows deferred while the repository is private to avoid draining hosted CI minutes; `pew` benchmarks and profiles run strictly on dedicated local hardware unless a self-hosted runner on this machine is configured. *Lands: user decision.*
