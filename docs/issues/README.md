# Issues

Tracked follow-ups. Each carries a concrete `Lands:` trigger.

- **[deferred-close-out-campaigns](deferred-close-out-campaigns.md)** — full close-out `gomutant` mutation campaigns over `internal/file`, `internal/node`, `internal/tree`, `internal/pager`, and root `pando` using the vouches in `.stipulator/policy.textproto` once upstream `gomutant` efficiency updates land. *Lands: user decision.*
- **[public-ci-and-release-workflows](public-ci-and-release-workflows.md)** — `.github/workflows/{ci,next,release}.yaml` are staged with automatic triggers commented out (`workflow_dispatch` only) while `pando`, `hamt`, and `xaes` remain pre-publication; publish licensed `hamt`/`xaes` tags, enable Private Vulnerability Reporting, grant releaser GitHub App + `GLT_RELEASER_APP_*` access, and enable automatic triggers (replace `workflow_dispatch` with `workflow_run` in `release.yaml`) on public publication. *Lands: user decision.*
