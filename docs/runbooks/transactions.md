# Incremental transaction and reference data ingestion

Start with any combination of versioned [transaction and reference files](#submit-a-batch) or [refund changes](refunds.md#incremental-refunds). The pipeline creates the warehouse and the required empty tables on first use. No daily count file or generated daily inputs are needed. Use a [producer manifest](completeness.md) to verify delivery and payment counts from the first change.

## Start with an empty warehouse

Run `make setup` once. Use `make incremental-demo` for an isolated run or execute the same steps below. Use a fresh environment because the example writer replaces sample files in its inbox.

```sh
export ST_ENV=changes-$(date +%s) DAY=2026-06-01 STORE=file
.venv/bin/python -m scripts.incremental_example payment --manifest
make transaction-delta
make models

.venv/bin/python -m scripts.incremental_example complete --manifest
make transaction-delta
.venv/bin/python -m scripts.incremental_example refund --manifest
make refund-delta
make refund-delta
make models
```

1. The new payment and merchant sale wait for reference data. The first report shows REVIEW with two waiting records, zero published payments and zero financial findings. Inspect **Data Quality** or query `pending_records` to see which keys are missing.
2. The second step sets aside the first two sample files. Only six new files arrive. The payment and sale retain their original batch IDs and are released together. One transaction is checked. The approved 500 sen has not arrived.
3. The refund clears the finding. Its replay checks zero transactions. No daily input directory is created. The example uses the DAILY refund feed, which also works before a payment arrives.

Run the following in the same shell to verify all four revisions.

```sh
.venv/bin/python - <<'PY'
import pipeline as p
with p.duckdb.connect(str(p.ROOT / "bank.db"), read_only=True) as db:
    db.sql("""
        select revision, pc.payments + pc.merchant_sales as waiting,
               checked, transactions, problems, state
        from reports join reconciliation_runs using (run_id)
        join pending_counts pc using (run_id) join audit on batch=run_id
        order by revision
    """).show()
PY
```

For a final-payment deletion, run `.venv/bin/python -m scripts.incremental_example withdraw --manifest`, `make transaction-delta`, then `make models`. The channel and merchant totals clear. External evidence remains and triggers an orphan finding.

### Handling incomplete arrivals

- Dates without a full snapshot accept new payments and merchant sales with missing same-day parents as PENDING. Valid rows in the same batch can publish. Waiting rows stay outside financial totals. Their versions block stale updates. A newer complete replacement or delete supersedes the waiting value.
- Supply the missing account, merchant or channel on the same business date. SettleTrace retries affected waiting rows automatically. Check `deferred_releases` for the original file batch and the batch that released it. Pending rows do not expire automatically.
- A correction that breaks an already published relationship fails the whole batch. So do malformed records and conflicting versions. Early external transactions and refunds produce visible orphan findings until their payments arrive.
- Without an independent source count, payment completeness displays as unknown. Zero published payments is valid. A later full daily snapshot supersedes active and waiting rows on that date, preserves version history and activates the volume gate and strict reference checks. Include all intended rows in that snapshot.

## Reproduce one correction

After `make setup`, use a fresh synthetic environment from the project root. The example writer reads original synthetic rows to manufacture changes. Ingestion itself reads only the supplied change files and warehouse state.

```sh
export ST_ENV=transaction-demo-$(date +%s) DAY=2026-03-02 STORE=file
make generate ROWS=500
make pipeline
make models

.venv/bin/python -m scripts.transaction_example 1 --with-reference
make transaction-delta
make models

.venv/bin/python -m scripts.transaction_example 2 --with-reference --correct
make transaction-delta
make transaction-delta
make models
```

Version 1 adds synthetic account 501, merchant 80 and the DuitNow Online channel. It moves the first payment to those keys, changes its time and marks its gateway capture failed. It adds one sen to the merchant sale, settlement and both ledger leg magnitudes. The ledger balances but posts the wrong principal. The four findings concern gateway status, merchant amount, settlement amount and ledger principal.

Version 2 moves the payment and sale back to the original keys and withdraws all three temporary reference records. Each dbt build checks channel totals and same-day relationships. Omit `--with-reference` on both commands in a fresh environment to try just the four original feeds.

| Step | New decisions | IDs checked | Findings | Settlement discrepancy |
|---|---|---:|---:|---:|
| Daily baseline | — | 500 | 0 | 0 sen |
| Version 1 | 9 applied | 1 | 4 | 1 sen |
| Version 2 | 9 applied | 1 | 0 | 0 sen |
| Repeat version 2 | 9 replays | 0 | 0 | 0 sen |

Run `make dashboard` in the same shell. Select **Financial Reconciliation** for decisions and work counts or **Data Lineage** for the source batches behind `2026-03-02-0000001`. To see all four initial findings, pause after version 1 or query its report ID in `report_exceptions`.

## Submit a batch

Place one or more complete Parquet files in `var/<ST_ENV>/transactions/YYYY-MM-DD/`. The default environment is `local`. Move previous inputs out before staging a new set. Finish writing every file before invoking `make transaction-delta DAY=YYYY-MM-DD` or triggering the manual `settletrace_transactions` DAG with `{"day":"2026-03-02"}`. All Parquet files in the directory form one batch. Omitted feeds and records retain their state.

| File | Key within date | Other fields required for UPSERT |
|---|---|---|
| `payments.parquet` | `id` | `account_id`, `merchant_id`, `channel`, `sen`, `currency`, `status`, `event_at`, `needs_refund` |
| `settlements.parquet` | `reference_id` | `id`, `sen`, `settled_at` |
| `gateway.parquet` | `id` | `sen`, `status` |
| `ledger.parquet` | `id`, `leg` | `signed_sen` |
| `merchant_sales.parquet` | `id` | `merchant_id`, `sen` |
| `merchants.parquet` | `merchant_id` | `merchant_name` |
| `accounts.parquet` | `account_id` | `alias`, `city` |
| `reference.parquet` | `channel`, `currency` | `scale_digits` |

- Include a positive integer `version` on each row. Start each date, source and key independently. Supply at most one distinct change per key in a file. Identical rows collapse on legacy submissions. Controlled deliveries require one decision per declared row and reject repeated keys. Unknown columns, empty files and conflicting changes fail the batch.
- `operation` defaults to `UPSERT` when the column is absent. Send the complete replacement row. For `DELETE`, include the key, version and operation only. Non-key fields must be null if present. To change a key, delete the old key and insert the new one together.
- Use positive integer MYR sen for `sen`, signed integer sen for ledger amounts, and +1 or −1 for `leg`. The matcher checks direction and principal separately. Use local Malaysia timestamps. Payment events must fall on the batch date. Accounts, merchants and channel/currency combinations must exist on that date.
- Payments accept optional `refund_due_sen`. An omitted or null value means the full principal when `needs_refund` is true and zero otherwise. Repeat any partial approval when replacing a payment. Payment IDs remain unique across dates. Only dates with a full snapshot must retain at least 90% of its expected payment count and at least one payment.
- Merchant sales are an independent source. Adding a payment does not invent a sale or a payout. A missing counterpart can create a legitimate REVIEW until the source is supplied. A merchant sale needs a valid merchant on the same date. The reconciliation rule matches the transaction ID and checks the amount. Payment-based `merchant_daily` totals stay independent of merchant submissions.
- Use non-negative integer account and merchant IDs, nonblank names, synthetic aliases and cities. Reference changes accept MYR with two decimal places. To rename a channel, insert its new key, update dependent payments and delete the old key.
- Final-state validation lets you add, move or withdraw related records together. A key on another date cannot satisfy the relationship. If a payment loses its account, merchant or channel, or a sale loses its merchant, every change in the batch rolls back.

## Correct a customer account on its own

This example uses a separate synthetic warehouse and leaves the eight-file example intact.

```sh
(
set -e
export ST_ENV=account-demo-$(date +%s) DAY=2026-03-02 STORE=file
make generate ROWS=500
make pipeline
.venv/bin/python - <<'PY'
import pipeline as p
folder = p.transaction_inbox(p.DAY)
folder.mkdir(parents=True)
with p.duckdb.connect() as db:
    db.sql("""select 1 account_id, 'SIM-01' as alias, 'Ipoh' city,
                     1 as version""").write_parquet(str(folder / "accounts.parquet"))
PY
make transaction-delta
)
```

The latest revision has `checked = 0`. The alias appears in `silver_accounts` and [account history](../architecture/model.md#customer-account-history). Later daily snapshots retain their own attributes.

## Correct a gateway record

For a single gateway correction, run this after the eight-file example in the same shell. It changes a different payment.

```sh
.venv/bin/python - <<'PY'
import pipeline as p
folder = p.transaction_inbox(p.DAY)
folder.rename(folder.with_name(p.DAY + "-example"))
folder.mkdir()
with p.duckdb.connect() as db:
    db.sql("""select '2026-03-02-0000002' id, 12500 sen,
                     'FAILED' status, 1 as version""").write_parquet(str(folder / "gateway.parquet"))
PY
make transaction-delta
```

## Inspect and recover

Query `var/<ST_ENV>/bank.db` to compare version decisions with actual matching work.

```sql
select r.revision, r.run_id, r.checked, t.problems, t.discrepancy,
       c.outcome, count(c.record_key) as decisions
from reconciliation_runs r
join reports t using (business_date, run_id)
left join transaction_changes c using (business_date, run_id)
where r.business_date = date '2026-03-02'
group by all order by r.revision, c.outcome;
```

A higher version is APPLIED or PENDING if it must wait for missing parents. A matching current version is REPLAY. A lower version is STALE. Reusing an applied version with different normalized data or operation fails, including after deletion. An unchanged higher version advances the version history without rewriting the Silver row. A delete for an absent key still records its version.

A failure rolls back the whole batch, including version decisions, merchant totals, reconciliation and linked refund reports. Check `audit.error` and `files`. Correct malformed source data in the inbox and submit a new batch. To retry a complete archived batch after a transient failure, use `make recover BATCH=<transaction-delta-batch-id>` or `settletrace_recover` with that batch ID. Recovery verifies each archived checksum, ignores the current inbox and applies the same version rules. Restore a missing or damaged cached object from the verified Bronze copy before retrying.

**Recovery from full daily files replaces the snapshot.** On a date without a count file, `make recover DAY=YYYY-MM-DD` can retry a single inbox. When both transaction and refund files are present, identify the archived batch with `BATCH`. Include all intended corrections in the replacement. Version history survives replacement. Replaying an already accepted version cannot restore an overwritten change. Send a higher version if needed.

Run `.venv/bin/python -m pytest -W error -q tests/test_transaction_delta.py tests/test_reference_delta.py tests/test_cold_start.py` for local coverage and `make integration` for [Airflow and MinIO checks](integration.md).
