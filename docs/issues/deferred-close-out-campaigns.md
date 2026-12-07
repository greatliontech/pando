# Close-out mutation campaigns

Lands: user decision.

Run full package-wide `gomutant run` mutation campaigns across `internal/file`, `internal/node`, `internal/tree`, `internal/pager`, and root `pando` with `--vouch` entries matching `benchmarks/vouches` (`github.com/greatliontech/hamt:defaultSeed`, `github.com/zeebo/xxh3:key`, and the `pgregory.net/rapid` post-init globals) once upstream `gomutant` oracle-scoping and execution efficiency updates land, triaging any survivors by strengthening tests or recording demonstrated equivalences.
