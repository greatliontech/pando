# Append-aware split policy and right-edge descent hint

Lands: when leaf/branch split heuristics are implemented.

Both consumers carry append-shaped trees: the protodb change feed is
keyed (commit-HLC, seq) ascending, the mindns changelog (serial, seq)
ascending, and intent/txn keyspaces trend the same way. A balanced split
of the rightmost leaf under ascending inserts strands every left page
half-full permanently — a standing ~50% density tax on exactly these
trees, which is why mainstream B-trees special-case rightmost splits.

Two parts: a lopsided split at the right edge (old page stays ~full, new
page starts nearly empty), and a right-edge descent hint (remember the
rightmost leaf; inserting a new maximum skips the descent).

Corpus gap to close when spiking: every existing spike corpus is
random-arrival; no split heuristic in this family of engines has been
measured under sequential insert. Add an ascending-key corpus and measure
steady-state density and insert latency for balanced, byte-balanced, and
right-edge-lopsided policies.
