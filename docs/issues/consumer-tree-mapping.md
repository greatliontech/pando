# Consumer tree-mapping guidance and registry scaling

Lands: when the tree registry is designed.

Two coupled notes for the registry design:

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
