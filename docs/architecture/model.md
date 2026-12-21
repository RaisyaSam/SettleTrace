# Warehouse dictionary

All times ending in _at on source events are Malaysia wall time. Operational timestamps use TIMESTAMPTZ. Monetary values are integer MYR sen. Bronze stores one Parquet object per source, date and SHA-256 digest. The local cache is verified before staging. Source contracts are executable in data_quality/contracts.py. Extra columns stay in bronze, missing required fields block the batch and failed conversions go to quarantine. Exact duplicates collapse before uniqueness checks.

| Relation | Grain and semantics |
|---|---|
| audit | batch UUID, day, action, scenario, started, duration in seconds, state, error, expected_rows |
| files | batch and source, local path containing the object key, checksum, received time |
| silver_payments | id embeds date, account_id, merchant_id, channel, sen, currency, status, event_at, needs_refund |
| silver_accounts / dim_account | daily account_id, synthetic alias and city / version starts at business_date and ends before valid_until, null for open version |
| silver_merchants / silver_reference | merchant_id to merchant_name / channel and currency to scale_digits |
| silver_gateway / silver_merchant_sales | one capture status and amount / merchant and amount per id |
| silver_settlements | reference_id, payment id, sen and settled_at |
| silver_ledger | id and leg (+1 debit, −1 credit), signed_sen |
| silver_refunds | reference_id, id, sen and kind, including reversals |
| quarantine | current date, source, typed payload after conversion. Consult bronze for original values |
| fact | full outer match per id, expected and actual settlement sen, payouts, latest payout, ledger balance and related source metrics |
| reports | committed run_id and business_date, transaction count, gross sen, payout count, net and absolute settlement differences, missing and duplicate IDs, issue count, affected bank IDs, rejects and latest event |
| exceptions | run_id and stable exception_id per id and category, actual minus expected in sen, evidence, severity and status at detection |
| merchant_daily / channel_daily | payment count and gross by date and merchant / dbt-managed channel aggregate |

An OPEN detection remains part of its historical report. Absence from a new report indicates clearance. Recovery History compares the two snapshots. Gross discrepancy covers settlement differences only. Refund and ledger alerts are independent. The model assumes full refunds and one expected payout per successful payment. The general ledger represents payment principal only.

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
| Refunds | More than one distinct return when one was due | double refund |
| Refunds | One required refund or reversal differs from the payment | refund amount mismatch |

The existing staging rules quarantine invalid source values and reject conflicting keys before matching. A missing signed leg in a malformed pair is reported as zero with “missing” in the evidence. A misdirected pair reports the first invalid signed leg, checking debit first. Partial refunds are outside this model.

Ledger and refund controls can both flag one payment. This yields two exceptions and one affected payment, with no change to settlement exposure. Correct the relevant source files before recovery. Replaying unchanged inputs must retain the alerts. Previous runs remain available by run ID. Reprocess a historical date to apply these rules to a new report.
