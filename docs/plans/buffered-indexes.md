# Buffered indexes

1. [x] Exercise deep versioned sidecars with an independent cursor oracle, fresh seeks, repeated seeks and bounded scans; profile the baseline on daimon.
2. [x] Position buffered cursors on the constituent sorted runs, preserving newest-wins order, corruption verdicts, borrowed values and pool cleanup.
3. [x] Measure and optimize forward, reverse, logical and suffix-filtered traversal across runs and sibling frontiers.
4. [ ] Attribute physical writes across fill/drain cycles to leaves, branches and sidecars; recover excess writes while preserving amortization and density.
5. [ ] Audit per-tree strategy tradeoffs against the measured floors and resolve any remaining format constraints.
6. [ ] Verify the integrated engine and compare Pando, SpineDNS and ProtoDB workloads on daimon.
