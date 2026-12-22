# Warehouse dictionary

All times ending in _at on source events are Malaysia wall time. Operational timestamps use TIMESTAMPTZ. Monetary values are integer MYR sen. Bronze stores one Parquet object per source, date and SHA-256 digest. The local cache is verified before staging. Source contracts are executable in data_quality/contracts.py. Extra columns stay in bronze, missing required fields block the batch and failed conversions go to quarantine. Exact duplicates collapse before uniqueness checks.

| Relation | Grain and semantics |
|---|---|
| audit | batch UUID, day, action, scenario, started, duration in seconds, state, error, expected_rows |
| files | batch and source, local path containing the object key, checksum, received time |
| delivery_events | Event ID per date and source when status or evidence changes. Includes observed delivery count, rows, last sequence, schedule target, close deadline, producer signal, incident flag, transition and notification acknowledgement |
| producer_status | Latest delivery event per date and source, including dates with no audit batch. Filter on incident for open findings |
| delivery_scans | One row per completed check, with evaluation time, automatic window flag, number of dates and open finding count. See the [monitor guide](../runbooks/delivery-monitor.md) |
| silver_payments | id embeds date, account_id, merchant_id, channel, sen, currency, status, event_at, needs_refund and resolved refund_due_sen |
| silver_accounts / dim_account | daily account_id, synthetic alias and city / version starts at business_date and ends before valid_until, null for open version |
| silver_merchants / silver_reference | merchant_id to merchant_name / channel and currency to scale_digits |
| silver_gateway / silver_merchant_sales | one capture status and amount / merchant and amount per id |
| silver_settlements | reference_id, payment id, sen and settled_at |
| silver_ledger | id and leg (+1 debit, −1 credit), signed_sen |
| silver_refunds | Daily feed's delivery-date snapshot of reference_id, payment id, positive sen and kind (REFUND or REVERSAL) |
| silver_refund_only | Independently replaceable delivery-date snapshot with the same columns as silver_refunds |
| transaction_changes | Decision per distinct change in a committed batch. business_date, run_id, source, record_key, version, operation, normalized JSON payload and outcome (APPLIED, PENDING, STALE or REPLAY) |
| snapshot_controls | Latest authoritative full daily run_id and expected_rows per date. Only full imports enable the volume guard |
| delta_manifests | Parsed incremental control per attempt, keyed by batch. Canonical document, checksum, seq, is_replay and expected_payments (null for refunds). Join audit for day, action and commit status |
| source_checks | Declared source per batch, expected_rows and received_rows, expected_sha256 and received_sha256. Observations stay null when the file check could not run. See the [producer contract](../runbooks/completeness.md) |
| pending_payments / pending_merchant_sales | New typed records waiting for same-date account, merchant or channel keys. Each keeps the original run_id |
| pending_records | Live union of waiting records with business_date, source, id, run_id and missing parent names in reason |
| pending_counts | Waiting payment and sale counts at publication for each report after the upgrade |
| deferred_releases | Releasing run_id linked to the waiting record's original_batch, business_date, source and id |
| payment_revisions | One run_id per business_date with a material payment publication. Advances on full replacement or a material payment change, including deletion |
| refund_changes | Per-run incremental decisions with business_date, run_id, feed, reference_id, id, version, operation, sen, kind and outcome (APPLIED, STALE or REPLAY) |
| active_refunds | One current allocation per reference_id with owner business_date and id, delivery_date, delivery_run_id, sen and kind |
| reconciliation_runs | Per-date revision and run_id, sla_hours, rules_hash, distinct IDs checked, fact upserts and removed facts |
| evidence_windows | Per date and id, originating run_id and validity from start_rev inclusive to end_rev exclusive. Null end_rev means still active |
| report_refunds | Physical receipts written when a transaction is checked, with owner, reference, amount, kind and delivery lineage |
| report_refund_history | Complete counted references per report run_id, including unchanged allocations |
| refund_refreshes | One automatic report run_id linked to the trigger_batch and the payment date's source_batch |
| quarantine | current date, source, typed payload after conversion. Consult bronze for original values |
| fact | Current full outer match per business_date and id, with run_id of the last check for that ID, expected and actual settlement sen, payouts, latest payout, ledger balance, refund_due_sen, refunds (reference count) and returned (total sen) |
| reports | committed run_id and business_date, transaction count, gross sen, payout count, net and absolute settlement differences, missing and duplicate IDs, issue count, affected bank IDs, rejects and latest event |
| exceptions | Physical findings at check time, stable exception_id per id and category, actual minus expected in sen, evidence, severity and status at detection |
| report_exceptions | Complete findings for a report run_id, retaining the detection time of unchanged findings |
| merchant_daily / channel_daily | payment count and gross by date and merchant / dbt-managed channel aggregate |

For [transaction changes](../runbooks/transactions.md), `record_key` is the transaction ID for payments, gateway and merchant sales, the settlement reference ID for settlements and `id:leg` for ledger entries. Accounts and merchants use their numeric IDs as text. Channel references use a JSON array of channel and currency. The current Silver row's `run_id` identifies its last material write. Join to `files` by batch and source. Rows on a single date can originate in several batches. The channel mart uses the date's `payment_revisions.run_id` for all channels. Merchant totals use their last contributing update.

Use `fact` filtered by business date for current matches. Filtering it by the most recent report ID would omit unchanged payments. Use `report_exceptions` and `report_refund_history` for [point-in-time queries](../runbooks/reconciliation.md).

An OPEN detection remains part of its historical report. Absence from a new report indicates clearance. Recovery History compares the two snapshots. Gross discrepancy covers settlement differences only. Refund and ledger alerts are independent. The model expects one settlement per successful payment. The general ledger represents payment principal only.

## Customer account history

`dim_account` returns Type 2 intervals for each account. The start date is inclusive and the end date is exclusive. A different alias or city starts a new version. An account missing from a published daily snapshot closes its previous version. Reinstatement starts a new interval even with identical attributes. On a date built from changes alone, only an explicit account deletion establishes absence. Account history does not supply missing same-day reference data to payments. Same-date corrections replace daily values. The audit and Bronze files preserve earlier submissions.

```sql
select account_id, alias, city, business_date, valid_until
from dim_account
where account_id = 1
  and business_date <= date '2026-03-02'
  and (valid_until is null or valid_until > date '2026-03-02');
```

## Ledger and refund controls

For each payment, inspect all ledger rows together and aggregate refund references separately before joining. A balanced pair can still post the wrong principal. The match checks the sign attached to each leg label, then compares the debit with the payment once. For two offsetting entries, the credit must be its exact negative.

| Source | First applicable condition | Exception |
|---|---|---|
| Ledger | No entries | missing ledger |
| Ledger | Any nonzero balance or a nonempty set other than two entries | unbalanced ledger |
| Ledger | Balanced pair without a positive +1 debit and negative −1 credit | invalid ledger direction |
| Ledger | Correctly directed pair with the wrong principal | ledger amount mismatch |
| Refunds | Any return when none was due | unexpected refund |
| Refunds | A return was due but none arrived | missing refund |
| Refunds | Multiple references exceed the approval or include a reversal | double refund |
| Refunds | A single reversal against a partial approval | invalid reversal |
| Refunds | Remaining cases where the sum returned differs from the approval | refund amount mismatch |

The existing staging rules quarantine invalid source values and reject conflicting keys before matching. A missing signed leg in a malformed pair is reported as zero with “missing” in the evidence. A misdirected pair reports the first invalid signed leg, checking debit first.

Ledger and refund controls can both flag one payment. This yields two exceptions and one affected payment, with no change to settlement exposure. Correct the relevant source files before recovery. Replaying unchanged inputs must retain the alerts. Previous runs remain available by run ID. Reprocess a historical date to apply these rules to a new report.

## Partial refunds

The payment source supplies the approved amount independently of the return records. All amounts use integer sen. The optional `payments.refund_due_sen` field is a cumulative total for this payment in the business-date snapshot.

| needs_refund | Input refund_due_sen | Approved total in Silver and Gold |
|---|---|---|
| false | Absent, null or zero | 0 |
| true | Absent or null | Full payment, preserving the legacy contract |
| true | 1 through the payment amount | Exactly the supplied amount |

An inconsistent flag and amount, a negative value, fractional sen, overflow or malformed approval fails the batch. The prior committed snapshot remains available. On the first successful upgraded run, existing `silver_payments` and `fact` rows acquire the legacy full-or-zero amount in the same publication transaction. External orphans have no approval. Existing reports and exceptions retain their original run IDs and evidence.

Each `REFUND` contributes its positive amount to the total. Equal amounts on different references count separately. Exact replay of a reference collapses, while conflicting valid rows with the same reference fail the batch. Unknown kinds and invalid payout amounts go to quarantine. A `REVERSAL` must be the only return and cancel the entire purchase. An invalid return type combination can trigger an alert even with zero monetary difference.

The rules above choose one refund finding per payment. The difference is returned minus approved. A multi-reference excess is labelled `double refund` for investigation. The amounts alone cannot establish whether a duplicate actually occurred. The model validates the cumulative amount, with no schedule or separate approval per instalment.

### Investigate and recover

Run `make demo`, then open the warehouse at `var/local/bank.db` under the default environment. The query compares the two references with the payment-level totals. Read the totals once per payment.

```sql
select f.id, f.expected as payment_sen, f.refund_due_sen, f.returned,
       f.returned - f.refund_due_sen as difference_sen,
       r.delivery_date, r.reference_id, r.kind, r.sen as instalment_sen
from fact f left join report_refund_history r using (business_date, run_id, id)
where f.business_date = date '2026-03-01' and f.id = '2026-03-01-0000202'
order by r.reference_id;
```

The two references each return 11,623 sen against 23,246 sen approved. If one is missing, check which delivery file should contain that reference. If the approval was incorrect, correct the payment source independently. Run `make recover DAY=2026-03-01` twice and compare reports and references. The demo recovery also applies its corrected settlement file.

Run `.venv/bin/python -m pytest -q -k 'refund or authorization or legacy_files or invalid_returns'` for targeted coverage, including missing instalments, invalid values, repeat delivery, recovery and schema upgrades.

## Cross-date refunds

The payment ID is unique across payment dates. The input folder date is the delivery date of the refund file. Each return uses the original payment ID. Include later instalments in the daily snapshot or use the [standalone refund inbox](../runbooks/refunds.md). Both feeds participate in allocation. A standalone batch records zero expected new payments. Its report still includes existing payments for that date if present.

1. Replace the incoming Silver partition or [apply versioned changes](../runbooks/refunds.md#incremental-refunds) to individual references. Reject a payment ID with multiple owners or an active reference with conflicting payment IDs, amounts or kinds. An identical reference on multiple dates counts once, using its earliest delivery date. When both feeds supply an identical reference on that date, new allocations prefer the daily source.
2. [Allocate changed references](../../reconciliation/refunds.sql) to its payment if the purchase date is on or before the delivery date. An unknown or premature return stays an orphan on its delivery date. Backfilling the missing earlier payment automatically removes the orphan from the current delivery report and updates the payment report.
3. Compare previous and new allocations for candidate references in both directions. Recheck only affected transaction IDs on each date. A changed amount, deleted row or change of delivery date triggers a refresh. Unchanged replays preserve previous lineage without another automatic refresh. Each direct run still creates its own report.
4. [Publish](../../reconciliation/publication.py) the incoming date and all affected dates together. Each refreshed date uses its committed Silver sources, including an empty payment set for a refund-only date, and gets a separate audit row with action `refund_refresh`. A failure rolls back all report and Silver changes. The initiating attempt remains in the audit as FAILED.

A report reflects everything known at publication time. A shortfall immediately raises an exception, with no grace period. Later instalments can clear it or create an excess. The original approval stays authoritative. To change it, correct the original payment snapshot. To amend or withdraw a return, patch the **delivery** date and feed containing it or replace that feed's snapshot. A second identical delivery still counts if its first copy is removed. For conflicting copies, reconcile the source records before replay.

### Follow a month-end correction

Run `make refund-demo` and inspect `var/refund-demo/bank.db`. The demo regenerates only its two synthetic input dates in the dedicated environment. Repeat runs reset April's delivery before simulating the late instalment again.

```sql
select a.started, a.action, a.state, r.problems, rr.delivery_date,
       rr.reference_id, rr.sen, f.checksum, x.trigger_batch
from reports r
join audit a on a.batch = r.run_id
join report_refund_history rr on rr.run_id = r.run_id
join files f on f.batch = rr.delivery_run_id and f.source = 'refunds'
left join refund_refreshes x on x.run_id = r.run_id
where rr.id = '2026-03-31-0000202'
order by a.started, rr.delivery_date, rr.reference_id;
```

Group by report run before summing. The March report initially counts one 11,623-sen reference. Its automatic refresh counts two totalling 23,246 sen. The April batch can be OK even if a March report needs REVIEW. Inspect linked reports in the dashboard or Airflow exception task for findings on other dates. Reports predating the upgrade retain their evidence. On upgrade the pipeline seeds reference lineage for the then-active snapshots only.

Run `.venv/bin/python -m pytest -q tests/test_cross_date.py` to verify replay, corrections, orphan reassignment, atomic failure, upgrades and dashboard lineage.
