# Durability verification rides the godst DST tier

Lands: when the durability/transactions spec is authored.

Crash-schedule verification — recovery always lands on a consistent
root; no page reachable from any recoverable state is ever reclaimed;
the anchored durable epoch bound holds under every sync mode — is done
as a deterministic-simulation test tier under the godst fork toolchain
(the proven protodb pattern: a dst build tag, bubble tests, run via the
fork), not as a bespoke simulator.

Two consequences for pando's design:

- The pager's externally-effectful operations (page writes, sync
  barriers, meta publication, map-window seal/publish, ftruncate) stay
  behind seams the dst tier can drive and fault-inject — torn writes,
  reordering between barriers, crash at every schedule point. This is an
  additional constraint on the pager's internal factoring, alongside the
  map-write-window lifecycle.
- The durability spec's crash invariants get their enforcement pointers
  at the property-witness rung via dst-tier tests, not example crashes;
  the historical lazy-sync reclaim suspicion (un-anchored bound) gets
  adjudicated inside the model — demonstrate the un-anchored bound
  failing a schedule, then the anchored bound surviving exhaustively.
