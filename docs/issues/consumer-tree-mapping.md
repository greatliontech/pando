# Consumer tree-mapping guidance and registry scaling

Lands: 6 — the registry landed as a tree of trees (per-touched-tree
O(log n), the tens-of-thousands sizing target holds structurally); the
wholesale-drop guidance becomes actionable when subtree retirement
lands with reclamation.

Two coupled notes, the first now load-bearing for consumers only:

Collections (and comparable consumer groupings: zones, indexes,
keyspaces) should map to trees rather than key prefixes where the
consumer drops them wholesale — dropping a tree is subtree retirement
through the retired-page log, turning a structural drop into O(pages
retired) with no tombstone masking or read-time filtering.

That guidance only holds if many trees are cheap: thousands of zones or
collections-times-indexes must not degrade. The predecessor's registry is
a known weak point (full registry scan per listing, per-transaction
lock-acquisition costs linear in trees touched); the registry design
should treat tree count in the tens of thousands as the sizing target,
not the pathology.

protodb's keyspace census (its substrate audit @ 10b0ea09) supplies the
first concrete mapping input: as of the audit, every MVCC keyspace
holds only versioned stored keys (no-version forms appear only as
bounds or synthesized keys), so each maps cleanly to one tree with the
declared fixed-width version suffix; the plain keyspaces (meta, txn,
intent, chg) declare no suffix. Mixed-suffix content inside one tree
does not arise today — keeping it that way is a per-keyspace discipline
the consumer owns; the suffix declaration is decided once per
keyspace-to-tree mapping.
