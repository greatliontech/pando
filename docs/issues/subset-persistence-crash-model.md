# Crash model: subset persistence of unsynced writes

Lands: when the simulation host models subset persistence of unsynced
writes.

Both crash harnesses — the pager's fault-injecting memVFS and the
simulation tier's host crash — share one optimism: all unsynced writes
are lost at a crash, never *some persisted*. Real power loss can
durably persist any subset of unsynced writes, including torn
fragments.

The engine's safety under subset persistence is an analytic claim,
tested nowhere: the meta slot is composed only after the data barrier
and early persistence of data pages is harmless (copy-on-write pages
are unreferenced until their meta lands; a subset-persisted meta slot
either verifies — an early commit — or falls to the digest), and the
reclaim floor keeps reused-page overwrites off every recoverable
state's reference set whether or not they persisted. The crash-sweep
property weakens under subset persistence from "recovered gen = newest
durable gen" to "recovered gen bounded by the attempted gens" — noted
where the memVFS documents its optimism (its type comment).

When the model lands, the existing sweeps generalize: enumerate (or
seed-sample) persisted subsets of the unsynced write set at each crash
point and assert the same recovery invariants.
