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

Lands: 7 (docs/plans/consumer-asks.md — the contract statement:
the host-level simulation IS the seam, no engine hooks; chunk 2's
disk-fault axes pin the fault-response contract it states).
