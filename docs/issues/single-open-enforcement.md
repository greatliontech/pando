# Refuse a second open of a store file (single-open enforcement)

Filed from the protodb consumption work, operator-ratified direction
2026-09-29 (the needs artifact is protodb's
`docs/substrate/kv-contract.md`; this doc is the work-queue entry on
the engine side, per the operator's instruction).

Pando enforces nothing against a second open of one store file: two
live pagers mmap the same shadow-paged file and interleave root
swaps — silent corruption. The invariant "at most one live pager per
store file" protects the engine's own structure (the mapping, the
shadow-paging protocol, the retired-page log), and its corruption
mode is engine-internal — by the stack's layering axiom (the engine
owns structure, consumers own semantics) the refusal belongs at the
engine's open, where it protects EVERY consumer (protodb, mindns,
any future tool that opens a store file), not only consumers that
remember to wrap.

Need (need-level): `Open` acquires exclusivity on the store file and
refuses a concurrent open with a typed error. One `flock(2)` on the
file (or a sidecar lock file) covers both halves — flock locks are
per open-file-description, so a second open in the SAME process is
excluded exactly as a foreign process is. Released at `Close` and by
process death (crash-safe by flock semantics).

Consumer-side note: protodb deliberately builds NO consumer-side
lock (a consumer enforcing the engine's structural integrity is the
wrong altitude and covers only its own open path). protodb's engine
cutover gates on this refusal existing — the pin lands protodb-side
when the ask ships.

Lands: 3 (docs/plans/consumer-asks.md — the engine-side refusal;
protodb's cutover gate consumes it through the dependency bump).
