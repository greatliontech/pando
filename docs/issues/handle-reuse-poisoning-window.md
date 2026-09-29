# Retained-handle poisoning lasts only until the pooled object is reissued

A read or write closure's `*Tx` and `*Tree` handles are pooled: at
release every open handle is poisoned (its pointers nilled) and
returned to the transaction's freelist, and the transaction itself
returns to the view pool. A reference a consumer kept past its
closure therefore panics on use — but only until the same pooled
object is handed to a later closure, which revives the stale
reference along with it. From then on the retained handle silently
reads the later transaction's state, possibly a different tree.

Reachable only by a consumer that keeps a handle past its closure,
which the contract forbids; the defect is that the code promised a
deterministic panic and delivered a time-bounded one.

Stopping the reuse outright — a fresh `*Tree` per open and a fresh
`*Tx` per closure — makes a revived reference unrepresentable at the
cost of one allocation per handle on the read hot path the DNS shape
drives at high QPS, the reason the pooling exists. A generation
stamp on the handle cannot substitute while `Tx.Tree` returns a
pointer: the stale reference and the reissued handle are one object,
so any field the reissue updates is what the stale reference reads
(a value-typed handle carrying a generation would work and is a
public-surface break).

Derived answer: keeping a handle past its closure is outside the
spec, so in-spec correctness is identical either way and the only
stake is how reliably misuse surfaces. Production keeps the pooling
and the documented window; the race build (`//go:build race`, the
build every consumer's race-enabled test run selects) allocates
fresh objects at every reuse site — `allocHandle`, `allocTree`,
runView's pool take, and the serial write transaction `db.writeTx`
that every unscoped Update closure shares — so a retained handle
panics every time where tests run, at no production cost. The
parallel-apply path has the same class in a sharper form: a group's
closures run in sequence through one group transaction that is
released only after the whole group, so a handle kept from one
closure is live, not even poisoned, while the group's next closure
runs; under the race build each closure in a group gets a fresh
transaction, or the group transaction releases per closure.

Lands: 8 (docs/plans/consumer-asks.md — the race-build allocation
chunk; the comments in tx.go and db.go retarget to the spec's
closure-lifetime contract at close-out).
