# Publication boundary
One date is one complete replacement snapshot in Malaysia local time. Each source version has a content address. A run binds those addresses to a date and attempt ID. Keep history outside the active marts. Publish facts and exceptions together in one DuckDB transaction under a single writer lock. Readers see the last committed result after failure. This trades intra-day latency for simple correction semantics. Never use the event high-water mark alone to exclude corrections.

Use integer sen throughout. Compare cardinality and sums independently per payment before rolling up. Distinct payout references for one payment survive deduplication. A replay of identical source bytes reuses storage while still creating audit evidence.

## Why recompute refund totals?

The input snapshot belongs to a delivery date. The refund obligation belongs to the original payment. Adding each file's total to a running counter would overstate a replay and miss deletions. The engine compares distinct active refund references with the previous allocations and recomputes matching for the incoming and changed dates. The writer lock covers all of them. Silver payment snapshots stay unchanged during automatic refreshes, so the dbt channel mart retains its original source run IDs.

This design scans the active payment IDs, return references and report lineage on every load. It also retains one row per counted reference for each report version. These costs keep corrections reproducible in the local simulation. A larger deployment could index active references and maintain a change log keyed by payment ID.
