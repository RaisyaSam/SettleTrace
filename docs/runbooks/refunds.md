# Standalone refund ingestion

Use this when a processor sends refunds or reversals separately from the bank's daily extracts. Choose `make refund-delta` for [individual changes](#incremental-refunds). Use `make refunds` only when supplying **one complete standalone snapshot for a delivery date**. Omitting references from a full replacement removes them.

## Reproduce the month-end case

After `make setup`, run these commands in the repository root. They use the filesystem backend and a dedicated synthetic environment.

```sh
make refund-only-demo
ST_ENV=refund-only-demo STORE=file make refunds DAY=2026-04-01
ST_ENV=refund-only-demo STORE=file make dashboard
```

The demo generates 500 payments on 31 March. Payment `2026-03-31-0000202` has an approval for 23,246 sen. Only 11,623 sen arrive on that date. On 1 April a single file supplies the rest. The March report changes from REVIEW to OK and retains the original detection. The second command replays the April file. The payment still has two references and 23,246 sen returned. The demo resets its synthetic snapshots when repeated.

## Deliver a full snapshot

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

Correct the file and repeat `make refunds DAY=2026-04-01`. Alternatively run `make recover BATCH=<batch-id>` with the actual batch ID or trigger `settletrace_recover` with that batch. Recovery for a full standalone snapshot reads the current inbox. Incremental recovery by batch uses the archived change file. Use the explicit refunds command or batch ID when both feeds exist on a date. To change the approval, submit a [payment change](transactions.md) on the original payment date.

Run `.venv/bin/python -m pytest -q tests/test_refund_only.py` for focused regression coverage and `make integration` for Airflow and MinIO.

## Incremental refunds

Write only the affected references to `var/local/refunds/YYYY-MM-DD/changes.parquet` and run `make refund-delta DAY=YYYY-MM-DD`. Use the **delivery date** of the affected row, even when the payment was made earlier. With Airflow, trigger `settletrace_refunds` with `{"day":"2026-04-01","mode":"delta"}`. The original daily files are unnecessary. For [source completeness checks](completeness.md), send a separate manifest with source `refunds` and its own sequence for this delivery date. Both feeds share the file count. Omit `expected_payments`. Submit one complete change file at a time and wait for ingestion before replacing it.

| Column | Rule |
|---|---|
| id, reference_id | Required original payment ID and stable return reference |
| sen, kind | Required columns. For UPSERT supply the entire replacement amount in positive integer sen and REFUND or REVERSAL. For DELETE set both to null. |
| feed | Defaults to STANDALONE. Use DAILY for the daily refund feed. Both feeds work on an empty date and before any payment has arrived. |
| operation | Defaults to UPSERT. Use DELETE for an explicit withdrawal. |
| version | Defaults to 1. Increase this positive integer for each change to the same delivery date, feed and reference. |

Defaults apply to absent columns. Use the exact column names above. Extra columns, malformed records, conflicting rows for one key, changing a reference's payment ID and conflicting reuse of a version fail the entire change file. Correct the input and rerun the incremental command. Previous committed data and existing quarantine records survive a failure.

An empty file with the required schema changes nothing. Identical rows collapse within a file. Newer versions are APPLIED, identical current versions are REPLAY and older versions are STALE. Only APPLIED rows can change Silver. To restore a withdrawn reference, upsert it at a higher version. If the same reference is present in another feed or on another date it can still count. Update both copies together when necessary. A subsequent full snapshot supersedes the active rows for that feed and date but retains the version history. Use a higher version for subsequent corrections.

### Try a one-sen correction

Run these commands after setup in an isolated environment. The first command creates the same two-instalment example as above. The new file contains one extra reference, leaving the original instalment untouched.

```sh
make refund-only-demo
export STORE=file ST_ENV=refund-only-demo
.venv/bin/python - <<'PY'
import duckdb
from pipeline import refund_inbox
path = refund_inbox("2026-04-01") / "changes.parquet"
duckdb.sql("""select '2026-03-31-0000202' id, 'extra' reference_id,
                     1 sen, 'REFUND' kind""").write_parquet(str(path))
PY
make refund-delta DAY=2026-04-01
```

The March report now shows a one-sen excess. Withdraw only the extra reference.

```sh
.venv/bin/python - <<'PY'
import duckdb
from pipeline import refund_inbox
path = refund_inbox("2026-04-01") / "changes.parquet"
duckdb.sql("""select '2026-03-31-0000202' id, 'extra' reference_id,
                     null::bigint sen, null::varchar kind,
                     2 as version, 'DELETE' as operation""").write_parquet(str(path))
PY
make refund-delta DAY=2026-04-01
make dashboard
```

Select 1 April to see both decisions. On 31 March, payment `2026-03-31-0000202` again shows two references and RM232.46 returned. For a repeated demo in the same environment, use a fresh reference in both commands or increase the versions. Inspect the accepted version history before producing another change.

```sql
select a.started, c.feed, c.reference_id, c.version, c.operation, c.sen,
       c.outcome, c.run_id, f.checksum
from refund_changes c join audit a on a.batch=c.run_id
join files f on f.batch=c.run_id and f.source='refunds'
where c.business_date=date '2026-04-01'
order by a.started, c.reference_id;
```

For an exact replay, run `make recover BATCH=<run_id>` with the incremental batch ID, or use `settletrace_recover` with `{"batch":"<run_id>"}`. Keep the local Bronze cache available. Recovery verifies the archived bytes against the recorded checksum and ignores the current inbox. Replaying version 1 after version 2 records STALE and cannot restore the withdrawn amount. Use the incremental command for a corrected file. A delivery report can be OK while the payment date needs REVIEW.

Run `.venv/bin/python -m pytest -q tests/test_refund_delta.py` for the incremental regression suite.
