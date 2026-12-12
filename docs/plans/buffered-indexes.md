# Buffered indexes

1. [x] Exercise deep versioned sidecars with an independent cursor oracle, fresh seeks, repeated seeks and bounded scans; profile the baseline on daimon.
2. [x] Position buffered cursors on the constituent sorted runs, preserving newest-wins order, corruption verdicts, borrowed values and pool cleanup.
3. [x] Measure and optimize forward, reverse, logical and suffix-filtered traversal across runs and sibling frontiers.
4. [ ] Recover excess physical writes while preserving amortization and density. Eliminate impossible sidecar allocations on empty, populated and linked branches without losing cold-head validation or drain order; verify leaf, branch and sidecar attribution over fill/drain cycles.
5. [ ] Audit per-tree strategy tradeoffs against measured cost floors and resolve remaining format constraints. Evaluate branch packing independently of sidecar depth; check registry and ProtoDB snapshot round trips, dense-page rebuilds, split feasibility and worst-case separator capacity before enabling a reserve.
6. [ ] Verify the integrated engine and compare Pando, SpineDNS and ProtoDB workloads on daimon, including live density, tree height and batch tail latency across key sizes and write orders.
