# Publication boundary
Each feed supports full replacement by delivery date in Malaysia local time. All nine daily sources support incremental changes. Refunds use their own inbox. The nine-source daily feed and the standalone refund feed have separate replacement boundaries. Each source version has a content address. A run binds those addresses to a date and attempt ID. Keep history outside the active marts. Publish facts and exceptions together in one DuckDB transaction under a single writer lock. Readers see the last committed result after failure. This trades intra-day latency for simple correction semantics. Never use the event high-water mark alone to exclude corrections.

Use integer sen throughout. Compare cardinality and sums independently per payment before rolling up. Distinct payout references for one payment survive deduplication. A replay of identical source bytes reuses storage while still creating audit evidence.

## What happens on an empty date?

The first submission creates typed empty Silver tables. Only an authoritative daily import writes a `snapshot_controls` row. Existing installations seed controls from committed daily audit entries during upgrade. A date can legitimately have zero payments. The audit uses zero as the unknown snapshot count for incremental submissions. The [producer manifest](../runbooks/completeness.md) keeps expected active payments separate, including a verified zero. This avoids enabling the full snapshot volume gate or changing pending-reference behavior on a delta-only date.

The writer validates archived files against producer counts and digests before staging. It compares decision counts and the published plus waiting payment population inside the publication transaction. File evidence survives a rollback. The sequence advances only through the committed audit state under the existing writer lock. This costs one small control document per bundle and requires ordered delivery per date and inbox. Record versions still control corrections independently of transport order.

[Deferred publication](../../ingestion/deferred.py) keeps new payments and merchant sales with missing same-day references in typed waiting tables. A pending version participates in conflict detection and replay protection immediately. A changed parent selects waiting rows by key. When every dependency is present, the original row enters Silver in the releasing transaction. Silver keeps the original batch ID for file lineage, while the release, facts and payment revision identify the publication batch. Previously published children must always have valid parents. A snapshot replaces the entire date, including pending rows.

This lets sources arrive independently while keeping incomplete records out of the marts. A report can require REVIEW with no financial findings. Inspect `pending_records` for missing dependencies. The queue has no expiry, so operators should monitor its age using the original batch in `audit`.

## Why keep separate source and report revisions?

An upstream correction can affect a single ledger leg or move a settlement reference between two transactions. [Transaction ingestion](../../ingestion/transaction_delta.py) validates each version against its date, source and natural key. It compares the incoming records against the matching Silver rows. Only actual differences are removed or inserted. Version decisions persist even for an unchanged row or a delete of an absent key. The archived file list commits together before validation so a failed submission remains traceable. Publication of all changed sources and derived reports is atomic.

A row's source run ID identifies its original file. It cannot identify the current version of a whole date, especially when the only change is a deletion. The first publication after upgrading seeds `payment_revisions` from existing daily payments. Each subsequent payment change advances the date revision. [dbt](../../dbt/models/channel_daily.sql) rebuilds every channel for changed dates. The dbt post-hook clears stale channel groups when a date loses its final payment. Merchant totals and payment volume subtract withdrawn rows and add replacements. The latest event time normally comes from the prior revision and new rows. Retracting the latest event can require a maximum lookup on that date.

A daily snapshot remains authoritative. Keep the producer's version sequence monotonic across snapshot replacements. Full snapshots do not carry per-record versions, so the consumer cannot detect a previously unseen higher version issued against an obsolete snapshot.

## Why validate references after merging?

A processor can introduce a merchant and a sale in one submission. Inside the transaction, [link validation](../../ingestion/transaction_delta.py) checks newly written payments and sales against their final same-day parents. It also checks removed keys against remaining dependents, including payments outside the batch. A violation rolls back every file and its version decisions. A separate [dbt test](../../dbt/tests/same_day_references.sql) checks the complete warehouse after publication.

Customer account history is a view over dated Silver rows. [The SQL](../../reconciliation/dim_account.sql) groups uninterrupted runs of the same alias and city. An explicit delete or absence from a full snapshot closes an account. Unrelated changes on another date leave its interval intact. Backfills and deletions take effect on the next read without rewriting later snapshots. This trades lower write volume for window functions when reading history.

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
