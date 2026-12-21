# Standalone refund ingestion

Use this when a processor sends refunds or reversals separately from the bank's daily extracts. SettleTrace expects **one complete standalone snapshot per delivery date**. A replacement can remove rows. Keep all references that still belong to that standalone date, even if you are correcting just one amount.

## Reproduce the month-end case

After `make setup`, run these commands in the repository root. They use the filesystem backend and a dedicated synthetic environment.

```sh
make refund-only-demo
ST_ENV=refund-only-demo STORE=file make refunds DAY=2026-04-01
ST_ENV=refund-only-demo STORE=file make dashboard
```

The demo generates 500 payments on 31 March. Payment `2026-03-31-0000202` has an approval for 23,246 sen. Only 11,623 sen arrive on that date. On 1 April a single file supplies the rest. The March report changes from REVIEW to OK and retains the original detection. The second command replays the April file. The payment still has two references and 23,246 sen returned. The demo resets its synthetic snapshots when repeated.

## Deliver a file

The default path is `var/local/refunds/YYYY-MM-DD/refunds.parquet`. With custom settings the prefix is `ST_DATA_DIR/ST_ENV`. Use the delivery date in Malaysia time. Keep the payment ID from the original transaction. The file requires these four columns.

| Column | Type | Meaning |
|---|---|---|
| id | string | Original payment ID |
| reference_id | string | Stable return reference, globally unique across the feeds |
| sen | integer | Positive MYR minor units |
| kind | string | REFUND or REVERSAL |

After placing the synthetic file, run `make refunds DAY=2026-04-01` with your configured storage backend. For MinIO run `make storage` first. For Airflow trigger `settletrace_refunds` with `{"day":"2026-04-01"}` in the matching environment. No payment file, settlement file or count manifest is required. The daily pipeline continues to require all its sources.

- The batch archives the one file and replaces only `silver_refund_only` for that date. The daily feed keeps its own `silver_refunds` rows. Complete daily backfills preserve standalone deliveries.
- Reusing a reference with identical data counts once across feeds and dates. Contradictory valid records for one active reference fail the batch. Unknown payments raise an orphan finding until an eligible payment is backfilled.
- Invalid individual rows go to quarantine under `refund_only`. The valid subset becomes the active snapshot and the date requires review. A schema-valid empty file withdraws all standalone references for the date. A missing file or missing required column fails without replacing the published data.
- A delivery report with no payment snapshot has zero payment volume. The dashboard shows delivered amounts before cross-file deduplication. Check the original payment date for financial exceptions. A successful delivery can still trigger a REVIEW on a linked payment report.

## Inspect and recover

Run this in DuckDB against `var/refund-only-demo/bank.db` after the demo. A replay with no allocation changes creates a delivery audit entry without another linked refresh.

```sql
select d.batch, d.state as delivery_state, f.checksum,
       p.day as payment_date, p.state as payment_state, r.problems
from audit d
left join files f on d.batch = f.batch
left join refund_refreshes x on d.batch = x.trigger_batch
left join audit p on x.run_id = p.batch
left join reports r on r.run_id = x.run_id
where d.action = 'refunds'
order by d.started desc;
```

Correct the file and repeat `make refunds DAY=2026-04-01`. Alternatively run `make recover BATCH=<batch-id>` with the actual batch ID or trigger `settletrace_recover` with that batch. Recovery reads the current inbox. Use the explicit refunds command or batch ID when both feeds exist on a date. To correct the approval itself, update the original payment source and run the daily pipeline for that payment date.

Run `.venv/bin/python -m pytest -q tests/test_refund_only.py` for focused regression coverage and `make integration` for Airflow and MinIO.
