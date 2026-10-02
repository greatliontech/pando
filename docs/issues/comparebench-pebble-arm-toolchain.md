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

Lands: when a chunk of the active plan or an open issue names a
comparebench measurement (checkable at a triage gate by grep over
the plan and the ledger); the gate's test of the state itself is
`cd comparebench && go build ./...`, red until the lift lands.
