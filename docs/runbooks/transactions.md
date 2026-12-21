# Incremental transaction ingestion

Use this path when a processor submits new records, corrections or withdrawals for a day that already has a committed daily snapshot. That snapshot supplies reference data and a payment volume baseline. The original daily files can be offline. For a first load use `make pipeline`. For refunds use [refund changes](refunds.md#incremental-refunds).

## Reproduce one correction

After `make setup`, use a fresh synthetic environment from the project root. The example writer reads original synthetic rows to manufacture changes. Ingestion itself reads only the supplied change files and warehouse state.

```sh
export ST_ENV=transaction-demo-$(date +%s) DAY=2026-03-02 STORE=file
make generate ROWS=500
make pipeline
make models

.venv/bin/python -m scripts.transaction_example 1
make transaction-delta
make models

.venv/bin/python -m scripts.transaction_example 2 --correct
make transaction-delta
make transaction-delta
make models
```

The first change moves the payment to Card, adjusts its timestamp, marks its gateway transaction failed and adds one sen to the settlement and both ledger leg magnitudes. The ledger still balances. Its principal now differs from the bank record. Each dbt build compares channel counts and gross sen to all current payments.

| Step | New decisions | IDs checked | Findings | Settlement discrepancy |
|---|---|---:|---:|---:|
| Daily baseline | — | 500 | 0 | 0 sen |
| Version 1 | 5 applied | 1 | 3 | 1 sen |
| Version 2 | 5 applied | 1 | 0 | 0 sen |
| Repeat version 2 | 5 replays | 0 | 0 | 0 sen |

Run `make dashboard` in the same shell. Select **Financial Reconciliation** for decisions and work counts or **Data Lineage** for the source batches behind `2026-03-02-0000001`. To see all three initial findings, pause after version 1 or query its report ID in `report_exceptions`.

## Submit a batch

Place one or more complete Parquet files in `var/<ST_ENV>/transactions/YYYY-MM-DD/`. The default environment is `local`. Move previous inputs out before staging a new set. Finish writing every file before invoking `make transaction-delta DAY=YYYY-MM-DD` or triggering the manual `settletrace_transactions` DAG with `{"day":"2026-03-02"}`. All Parquet files in the directory form one batch. Omitted feeds and records retain their state.

| File | Key within date | Other fields required for UPSERT |
|---|---|---|
| `payments.parquet` | `id` | `account_id`, `merchant_id`, `channel`, `sen`, `currency`, `status`, `event_at`, `needs_refund` |
| `settlements.parquet` | `reference_id` | `id`, `sen`, `settled_at` |
| `gateway.parquet` | `id` | `sen`, `status` |
| `ledger.parquet` | `id`, `leg` | `signed_sen` |

- Include a positive integer `version` on each row. Start each date, source and key independently. Supply at most one distinct change per key in a file. Identical rows collapse. Unknown columns, empty files and conflicting changes fail the batch.
- `operation` defaults to `UPSERT` when the column is absent. Send the complete replacement row. For `DELETE`, include the key, version and operation only. Non-key fields must be null if present. To change a key, delete the old key and insert the new one together.
- Use positive integer MYR sen for `sen`, signed integer sen for ledger amounts, and +1 or −1 for `leg`. The matcher checks direction and principal separately. Use local Malaysia timestamps. Payment events must fall on the batch date. Accounts, merchants and channel/currency combinations must exist on that date.
- Payments accept optional `refund_due_sen`. An omitted or null value means the full principal when `needs_refund` is true and zero otherwise. Repeat any partial approval when replacing a payment. Payment IDs remain unique across dates. The resulting date must retain at least 90% of its baseline expected payment count and at least one payment.
- Merchant sales are an independent source. Adding a payment does not invent a sale or a payout. A missing counterpart can create a legitimate REVIEW until the source is supplied. Merchant sales and dimensions still use daily snapshots.

For a single gateway correction, run this after the example in the same shell. It changes a different payment.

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

A higher version is APPLIED. A matching current version is REPLAY. A lower version is STALE. Reusing an applied version with different normalized data or operation fails, including after deletion. An unchanged higher version advances the version history without rewriting the Silver row. A delete for an absent key still records its version.

A failure rolls back the whole batch, including version decisions, merchant totals, reconciliation and linked refund reports. Check `audit.error` and `files`. Correct malformed source data in the inbox and submit a new batch. To retry a complete archived batch after a transient failure, use `make recover BATCH=<transaction-delta-batch-id>` or `settletrace_recover` with that batch ID. Recovery verifies each archived checksum, ignores the current inbox and applies the same version rules. Restore a missing or damaged cached object from the verified Bronze copy before retrying.

**Full date recovery and backfill replace the daily snapshot.** Include all intended corrections in the replacement. Version history survives replacement. Replaying an already accepted version cannot restore an overwritten change. Send a higher version if needed.

Run `.venv/bin/python -m pytest -W error -q tests/test_transaction_delta.py` for local coverage and `make integration` for [Airflow and MinIO checks](integration.md).
