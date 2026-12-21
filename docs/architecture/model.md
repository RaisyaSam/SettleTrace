# Warehouse dictionary

All times ending in _at on source events are Malaysia wall time. Operational timestamps use TIMESTAMPTZ. Monetary values are integer MYR sen. Bronze stores one Parquet object per source, date and SHA-256 digest. The local cache is verified before staging. Source contracts are executable in data_quality/contracts.py. Extra columns stay in bronze, missing required fields block the batch and failed conversions go to quarantine. Exact duplicates collapse before uniqueness checks.

| Relation | Grain and semantics |
|---|---|
| audit | batch UUID, day, action, scenario, started, duration in seconds, state, error, expected_rows |
| files | batch and source, local path containing the object key, checksum, received time |
| silver_payments | id embeds date, account_id, merchant_id, channel, sen, currency, status, event_at, needs_refund and resolved refund_due_sen |
| silver_accounts / dim_account | daily account_id, synthetic alias and city / version starts at business_date and ends before valid_until, null for open version |
| silver_merchants / silver_reference | merchant_id to merchant_name / channel and currency to scale_digits |
| silver_gateway / silver_merchant_sales | one capture status and amount / merchant and amount per id |
| silver_settlements | reference_id, payment id, sen and settled_at |
| silver_ledger | id and leg (+1 debit, −1 credit), signed_sen |
| silver_refunds | reference_id, id, positive sen and kind (REFUND or REVERSAL) |
| quarantine | current date, source, typed payload after conversion. Consult bronze for original values |
| fact | full outer match per id, expected and actual settlement sen, payouts, latest payout, ledger balance, refund_due_sen, refunds (reference count) and returned (total sen) |
| reports | committed run_id and business_date, transaction count, gross sen, payout count, net and absolute settlement differences, missing and duplicate IDs, issue count, affected bank IDs, rejects and latest event |
| exceptions | run_id and stable exception_id per id and category, actual minus expected in sen, evidence, severity and status at detection |
| merchant_daily / channel_daily | payment count and gross by date and merchant / dbt-managed channel aggregate |

An OPEN detection remains part of its historical report. Absence from a new report indicates clearance. Recovery History compares the two snapshots. Gross discrepancy covers settlement differences only. Refund and ledger alerts are independent. The model expects one settlement per successful payment. The general ledger represents payment principal only.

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
       r.reference_id, r.kind, r.sen as instalment_sen
from fact f left join silver_refunds r using (business_date, id)
where f.business_date = date '2026-03-01' and f.id = '2026-03-01-0000202'
order by r.reference_id;
```

The two references each return 11,623 sen against 23,246 sen approved. If one is missing, restore the complete refund file for the original payment date. If the approval was incorrect, correct the payment source independently. Run `make recover DAY=2026-03-01` twice and compare reports and references. The demo recovery also applies its corrected settlement file. Later instalments require resubmitting the original date with all references and the updated cumulative approval. There is no cross-date accumulation.

Run `.venv/bin/python -m pytest -q -k 'refund or authorization or legacy_files or invalid_returns'` for targeted coverage, including missing instalments, invalid values, repeat delivery, recovery and schema upgrades.
