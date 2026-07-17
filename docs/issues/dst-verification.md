# Durability verification rides the godst DST tier

Lands: 6.

Also owed to this tier: a database-tier crash hook. The pager's vfs is
package-private and the public Open takes only a path, so today no test
can crash a full engine between apply and publish and reopen it — the
multi-tree atomicity of the registry root swap rests on the pager crash
suite plus composition reasoning. The dst tier (or an internal test
hook threading a vfs through Open) closes that.

The seam half landed with the pager: every effectful operation sits
behind an injectable vfs, and a crash-at-every-operation schedule suite
(with torn writes) runs today. What remains is the godst tier proper —
the systematic subset-persistence crash model this issue describes —
and the anchored-bound adjudication, both landing with reclamation.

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
