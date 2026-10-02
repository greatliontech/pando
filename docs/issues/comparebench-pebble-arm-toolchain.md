# The comparebench module's pebble arm does not build on the current toolchain

`cd comparebench && go build ./...` fails in the pebble arm's
dependency `github.com/cockroachdb/swiss` (`undefined: hashFn`,
`getRuntimeHasher`, `fastrand64` — runtime linknames the current Go
release no longer exports). The pando arm (`./cmd/pandoarm`) builds
and runs; only the pebble arm is affected, so no pair in the results
corpus can be re-run until the dependency is lifted to a release
that compiles here (a pebble and swiss upgrade: a third-party
dependency change, asked for before it is made).

Found while switching the pando arm's fresh opens to the create verb
(the comparebench module is outside the root `go test ./...`, so
nothing in the gate chain builds it).

Lands: when a chunk of the active plan, or an issue being folded,
requires a NEW pebble-arm run — a pair against pebble that the
results corpus does not already hold (checkable at a triage gate:
the chunk's or issue's text asks for the measurement, and
`cd comparebench && go build ./...` is red). Past measurements that
only cite the corpus do not fire it.
