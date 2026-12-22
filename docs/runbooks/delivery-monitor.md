# Detect silent producers

The daily ingestion DAG can skip an empty inbox. An independent Airflow DAG, `settletrace_delivery_monitor`, checks each scheduled source every 15 minutes even if the warehouse has never received data. A healthy DAG run means that the check and notification steps ran. Consult the findings to assess producer health.

## Run the demonstration

After `make setup`, run `make delivery-demo`. The isolated filesystem demo uses a fixed Malaysia clock, a real manifested payment and synthetic signals. It prints a dashboard command. Open **Pipeline Health** and inspect the event IDs.

| Local time | Payment evidence | Result |
|---|---|---|
| June 1, 09:15 | No file, manifest or close | SILENT |
| June 2, 00:14 | One accepted delivery, no close | MISSING_EOD |
| June 2, 00:15 | Producer declares two deliveries, only one received | EOD_MISMATCH |
| June 2, 00:16 | Corrected signal matches one delivery | CLOSED |

The other seven producers with no changes explicitly report zero. The merchant sale arrives with the payment. The demo leaves both records waiting for reference data. Delivery health and financial readiness answer different questions.

## Enable automatic checking

1. Use [manifested incremental ingestion](completeness.md) from the first delivery of a monitored date. Set `REQUIRE_DELTA_MANIFEST=1` in `.env` for enforcement. A snapshot, failed batch, replay or another source in the same inbox cannot satisfy a checkpoint.
2. Review the [sample schedules](../../data_quality/delivery_schedule.json). They are synthetic daily commitments in **Asia/Kuala_Lumpur**, including weekends. To override them, set `DELIVERY_SCHEDULE` to a JSON file readable by the worker. Inside Compose the project is mounted at `/opt/project`. Only listed sources are checked. Use the same schedule for the CLI and scheduler.
3. Follow [Airflow setup](deploy.md#airflow). Start the scheduler with `docker compose --profile scheduler up -d airflow`, then unpause `settletrace_delivery_monitor` in the UI. Recreate the container after changing environment variables. Keep the monitor enabled separately from ingestion. It does not create input data or run the loader.
4. Airflow logs incident transitions by default. To receive a JSON POST with a `text` field, configure `DELIVERY_WEBHOOK` with a trusted endpoint in the worker environment. Keep secrets out of Git. `FAILURE_WEBHOOK` remains for task failures. The integration suite mocks both endpoints.

For a manual check use `make check-deliveries DAY=2026-06-01` or trigger the DAG with `{"day":"2026-06-01"}`. Without DAY, the CLI uses the automatic window. The CLI records evidence and prints JSON. It exits nonzero on open findings. Airflow delivers pending transitions, including those recorded by CLI checks.

Automatic scans cover today, yesterday, missed calendar dates since the last automatic scan and older dates with unresolved findings. On first activation yesterday is included, so supply its signals or expect alerts. To reconsider a correction on a previously closed historical date outside that window, check that date explicitly. The monitor uses the actual evaluation time. It cannot reconstruct transient lateness that cleared while the scheduler was offline.

## Schedule contract

A valid single-source override looks like this.

```json
{
  "payments": {
    "checkpoints": {"09:00": 1, "17:00": 2},
    "close_by": "23:59",
    "grace_minutes": 15
  }
}
```

Checkpoints are increasing cumulative minimum counts of committed, non-replayed bundles containing that source. Both OK and REVIEW count. Time keys use 24-hour HH:MM before close. Use an empty checkpoints object for an infrequent producer. The grace period is an integer from 0 to 1439 minutes, applied to each deadline. The example requires one payment delivery by 09:15 and two by 17:15. The closing deadline is 00:14 the next day. Alerts appear on the first scan at or after the deadline, subject to scheduler delay.

## Producer end-of-day contract

After the final delivery, each producer writes a separate UTF-8 JSON file to `var/<ST_ENV>/signals/YYYY-MM-DD/<source>.json` under the configured data root. Stage and rename it atomically. For example, here is `signals/2026-06-01/ledger.json` for a two-leg ledger in the second transaction bundle.

```json
{"day":"2026-06-01","source":"ledger","deliveries":1,"rows":2,"last_sequence":2}
```

- Count only bundles containing this source. Sum physical change rows across those bundles, including deletes. Use the highest manifest sequence containing the source. Refunds use their own sequence. These controls come from the producer's export history.
- Explicitly close a no-change date with three zeros. For example, `{"day":"2026-06-01","source":"refunds","deliveries":0,"rows":0,"last_sequence":0}`. No empty Parquet file is needed.
- A matching close supersedes intraday minimums, even on an early close. The monitor retains the last observed signal when its file is removed. Replace malformed or incorrect signals atomically. Corrections after close require updated totals. A producer declaration can be wrong, so investigate discrepancies against the upstream export log before changing one.

## Diagnose and recover

| Status | Action |
|---|---|
| WAITING or ON_TRACK | No overdue commitment. Continue polling. |
| SILENT | No verified first delivery or visible first file by the deadline. Check the producer job, transport and inbox. |
| UNCOMMITTED | A first file is present without a committed delivery at the deadline or contradicts a zero close. Check ingestion and `audit.error`. |
| BEHIND | Some deliveries arrived. Restore the missing sequences in order. |
| MISSING_EOD | A delivery arrived but the closing signal is overdue. Request the producer close. |
| INVALID_EOD | Repair malformed JSON, wrong day/source, invalid counts or duplicate fields. |
| EOD_MISMATCH | Compare all three final controls. Restore missing batches or obtain a corrected signal. Replays cannot increase delivery counts. |
| UNVERIFIED | An accepted delta lacked a manifest. Independent full-day verification is unavailable. Investigate that date and enforce manifests for future dates. |
| CLOSED | All three producer totals agree, including an explicit zero day. |

An operator can inspect the last known state without a transaction report.

```sql
select day, source, status, deliveries, required_deliveries, received_rows,
       last_sequence, close_due at time zone 'Asia/Kuala_Lumpur' as due_myt, signal
from producer_status where incident order by day, source;

select event_id, day, source, transition, status, changed_at, notified_at
from delivery_events where transition <> 'OBSERVED' order by event_id desc;

select * from delivery_scans order by checked_at desc limit 10;
```

After repair, recheck or wait for the next scan. A transition opens, changes or resolves a finding. An unchanged poll records a scan and sends no repeat alert. A failed notification stays pending. Delivery is at least once, so deduplicate on event ID per environment if the endpoint accepts a message before acknowledgement fails. A scheduler outage requires separate monitoring of the scan heartbeat.

[Monitor implementation](../../data_quality/delivery.py) · [Regression tests](../../tests/test_delivery.py) · [Docker verification](integration.md)
