# A tree with one unretirable extent is undroppable

Every retirement retires a run by a length its reference vouches
for — the frame it was read from re-verified at the copy or the
read (REQ-core-corruption-verdict's write clause) — and refuses a
run it cannot read whole; on a store without checksums, where no
digest vouches for the frame, the run's typed head must agree with
the reference as well. A run past the readable extent, or (without
checksums) a head that disagrees with its reference, is a verdict
the operation surfaces — so `Drop` and `DeleteRange` refuse the
whole tree, exactly as a node frame rotted after its verification
refuses them on a checksummed store. What the consumer loses is the
one operation for discarding a damaged tree in place.

Derived, not a fork: a drop that skips whatever its walk refuses —
a run the retirement refuses, a node frame the judge rejects — and
reports it loses nothing the refusal keeps (the fault still
surfaces, as a report instead of an error), retires nothing the
walk could not vouch for (everything under a skipped frame and
every skipped run is left to the sweep, which reclaims by
complement over the allocated units), and never strands the
consumer with a tree it cannot discard without a restore; the
refusal's one merit is that it adds no surface, which is an audit,
not a tradeoff. The one thing the skip must carry is the sweep's
arming: the loop sweeps on the quarantine count alone today, so the
skipped units are a leak signal the tick reads the same way. The
drop succeeds; the fault reaches a report, not an error; an option
on Drop, specced as such.

Lands: 12 (docs/plans/consumer-asks.md).
