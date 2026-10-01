# A consumer-rideable crash/fault seam for DST harnesses

Filed from the protodb consumption work (the needs artifact is
protodb's `docs/substrate/kv-contract.md` ledger row EL2; this doc is
the work-queue entry on the engine side, per the operator's
instruction).

protodb's DST tier needs crash-image restart and fault injection
against the engine. Today that rides Pebble's crashable-mem VFS and
errorfs behind protodb's filesystem option; both die at the swap.
pando's own DST tier runs the real engine under godst with host-level
crash teardown — but that harness is internal: no exported hooks, no
injection surface a consumer's godst tests can drive.

Need (need-level, either shape):

- an exported harness seam protodb's godst tests can drive — crash
  the simulated image at a chosen point, inject IO faults
  (write/sync failure, torn page, slow disk) with deterministic
  seeding; or
- a supported, documented pattern for host-level teardown from a
  consumer harness (if pando's position is that godst's own
  host-crash machinery IS the seam, state it as contract — what a
  consumer may assume about the durable image after CrashHost, and
  what per-file fault axes godst's simulated filesystem gives them
  without pando's involvement).

Interim on record: protodb's DST port chunk (its 3d.6) prototypes
host-level teardown against the real engine; this ask sharpens or
dissolves on what that prototype finds — the filing is early so
pando's ledger sees the need before the prototype forces a shape.

Consumer corpus (protodb, 2026-10-01, the chunk's enumeration
scores the two seam shapes against it): protodb's DST relies on a
crashpoint registry — a named point a test's handler can park at,
panic at, or hit-count. At or near the engine boundary:
`kv.batch.commit.pre-apply` (the mint-to-apply window: commit_ts
fixed, clock checkpoint folded, nothing visible yet — every "crash
between mint and apply" schedule on both engines),
`pandokv.fresh_store.before_install` (the create's install race),
`engine.commit.pre-batch` and
`engine.commit.post-unique-check-pre-tail` (before the batch
flushes), `engine.commit.post-resolve-cleanup`,
`engine.open.post-mvccrange-pre-resolve` (restart recovery
mid-open), `engine.createindex.mid-backfill` and the
migration/import/export mid-chunk points (a durable chunk
committed, the next not started),
`db.open.establish-projection.post-load`. Fault kinds its DST
drives through Pebble's VFS seam today: a crash-image restart (the
image a crash would leave, then reopen), write/sync/open failures
injected per operation, plus the host-level ones (process crash,
partition). protodb's own reading: everything but the pre-apply and
mid-chunk points is expressible as a host crash schedule; those two
are positions inside one engine Update (commit_ts chosen, nothing
durable) its recovery pins depend on reaching deterministically. If
the host seam can express "a crash after the consumer's Update
closure returned and before the engine's commit is durable" and "a
crash after the engine reports commit and before the next Update
starts", they are covered without an engine hook; the install-point
and backfill points are protodb-side and need nothing from the
engine.

Lands: 9 (docs/plans/consumer-asks.md — the contract statement:
the host-level simulation IS the seam, no engine hooks; chunk 2's
disk-fault axes pin the fault-response contract it states).
