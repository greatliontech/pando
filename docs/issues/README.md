# Issues

Tracked follow-ups. Each carries a concrete `Lands:` trigger.

- **[deferred-close-out-campaigns](deferred-close-out-campaigns.md)** — full close-out `gomutant` mutation campaigns over `internal/file`, `internal/node`, `internal/tree`, `internal/pager`, and root `pando` using the vouches in `benchmarks/vouches` once upstream `gomutant` efficiency updates land. *Lands: user decision.*
- **[public-ci-and-release-workflows](public-ci-and-release-workflows.md)** — `.github/workflows/{ci,next,release}.yaml` are staged with automatic triggers commented out (`workflow_dispatch` only) while `pando` and `greatliontech/xaes` remain private; grant releaser GitHub App + `GLT_RELEASER_APP_*` access and enable the automatic triggers (replace `workflow_dispatch` with `workflow_run` in `release.yaml`) on public publication (`pew` benchmarks and profiles remain strictly local to dedicated hardware). *Lands: user decision.*
