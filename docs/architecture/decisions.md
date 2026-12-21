# Publication boundary
Each feed supports full replacement by delivery date in Malaysia local time. Refunds also support incremental changes. The nine-source daily feed and the standalone refund feed have separate replacement boundaries. Each source version has a content address. A run binds those addresses to a date and attempt ID. Keep history outside the active marts. Publish facts and exceptions together in one DuckDB transaction under a single writer lock. Readers see the last committed result after failure. This trades intra-day latency for simple correction semantics. Never use the event high-water mark alone to exclude corrections.

Use integer sen throughout. Compare cardinality and sums independently per payment before rolling up. Distinct payout references for one payment survive deduplication. A replay of identical source bytes reuses storage while still creating audit evidence.

## Which transactions need another check?

The matching key is `(business_date, id)`. [Source comparison](../../reconciliation/sources.py) builds a set of keys inside the same transaction that writes Silver.

- For a daily snapshot, compare the typed inputs to the rules in both directions with `EXCEPT`. Include deleted rows, new rows and both sides of an ID correction. Account and merchant dimension edits alone have no effect on matching.
- Compare refund snapshots by reference. A versioned patch supplies its applied references directly. When a payment appears or disappears, include references to that ID even if the delivery files stayed the same.
- [Allocate](../../reconciliation/refunds.sql) each candidate once using its earliest valid delivery. Compare the previous and next allocations, ignoring a change of batch ID alone. Queue both the old and new owners, including any delivery date losing an orphan. A duplicate delivery that leaves ownership and receipt details unchanged costs zero matches.
- When `SLA_HOURS` changes, include payments whose delayed status changes. When the saved SHA-256 digest of `check.sql` changes, check all existing keys on that date at its next publication. Republish historical dates explicitly to adopt new rules. Keep the input projections in `sources.py` in sync with rule dependencies.

[Publication](../../reconciliation/publication.py) filters every match input to those keys, including all ledger legs, settlement references and accumulated refunds for each ID. For each additive measure, subtract the old contributions and add the new ones. Count an affected payment once even when several rules fail. Freshness and rejected rows follow source metadata independently. A replay with no changes still publishes a report, skipping the matcher and fact writes.

The first load checks every ID. Full snapshots still require reading and replacing their Silver partitions. DuckDB can scan underlying storage when locating affected keys. The counters measure logical reconciliation work, not bytes read or elapsed time. The dbt channel mart has its own refresh boundary.

## How is historical evidence preserved?

[Reconciliation state](../../reconciliation/state.py) stores the current refund allocation and the report revisions for which each transaction's evidence is valid. Closing a window and writing new evidence happens atomically with the facts, reports and linked refreshes. This saves repeated writes at the cost of a join when reconstructing a report. Query the [report views](model.md) by run ID to include carried-forward evidence.

On upgrade from the previous release the first successful publication seeds the latest committed report per date as revision zero. Its work counters are unknown. Earlier materialized reports remain readable. The first new revision records the rule digest and checks delayed status against existing findings.

## Why separate the refund inbox?

A supplemental delivery must survive a later daily backfill. Keeping two Silver partitions per date allows either feed to correct its own references without deleting the other feed's records. Both feed the same reference check and allocation query. Standalone batches read already committed payment sources, so the daily count and volume gates still apply to every new payment snapshot. An empty warehouse starts with typed empty relations. This lets the usual orphan rule run before a payment exists. Operators can either replace one feed's date or patch individual refund references.

## Why version each refund?

A processor can deliver an old file after a correction. Each delivery date, feed and reference has an independent highest accepted version in `refund_changes`. A delete leaves that version in history. Replays and older changes skip the Silver write. Each upsert supplies the complete corrected amount for one reference, so retrying it cannot add money twice.

The existing daily and standalone snapshot commands still replace their own partitions. A source sending a full snapshot must include all corrections it wants to retain. Version history survives replacement. Unseen changes with higher versions can still apply, so one producer should coordinate versions and snapshots.
