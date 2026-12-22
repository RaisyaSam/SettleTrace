# Verify a change delivery without a daily snapshot

A producer can tell SettleTrace how many changes it sent, exactly which files it exported and how many payments should now exist. Only that metadata and the changed rows travel to the warehouse. A complete delivery can still have a missing settlement, an unmatched refund or an unresolved account.

## Reproduce a missing file

After `make setup`, use a fresh environment from the repository root. The example producer writes each delivery and its manifest. The consumer never derives expectations from received files.

```sh
export DAY=2026-06-01 STORE=file REQUIRE_DELTA_MANIFEST=1
export ST_ENV=controls-$(date +%s)
.venv/bin/python -m scripts.incremental_example payment --manifest
make transaction-delta
.venv/bin/python -m scripts.incremental_example complete --manifest
dir="var/$ST_ENV/transactions/$DAY"
mv "$dir/ledger.parquet" "$dir/ledger.held"
if make transaction-delta; then echo "Unexpected success"; exit 1; fi
mv "$dir/ledger.held" "$dir/ledger.parquet"
make transaction-delta
.venv/bin/python -m scripts.incremental_example refund --manifest
make refund-delta
make refund-delta
```

1. Sequence 1 delivers one payment and one merchant sale. Both wait for references. Payment completeness is **0.00%** because zero of one expected payments has published.
2. Sequence 2 declares six sources. With the ledger missing, the attempt fails. No references publish and both waiting rows stay in place.
3. Restore the ledger and retry sequence 2. Its two legs count as two changes. Both waiting rows publish. Payment completeness reaches **100.00%**. The RM5 refund is still missing.
4. Refund sequence 1 clears the finding. Replaying the same bundle checks zero transaction IDs.

Open **Data Quality → Incremental source checks** with `make dashboard`, or inspect the attempts in DuckDB.

```sql
select a.started, a.action, m.seq, m.is_replay, c.source,
       c.expected_rows, c.received_rows, c.expected_sha256 = c.received_sha256 as checksum_ok,
       m.expected_payments, r.transactions as published, p.payments as waiting,
       a.state, a.error, a.batch
from audit a
left join delta_manifests m using (batch)
left join source_checks c using (batch)
left join reports r on r.run_id = a.batch
left join pending_counts p on p.run_id = a.batch
where a.day = date '2026-06-01' and a.action in ('transaction-delta','refund-delta')
order by a.started, c.source;
```

A null observed count means file validation did not reach that source. The error identifies missing files. Failed attempts remain visible even before the first report commits.

## Producer contract

Place `manifest.json` beside the completed files, then trigger the corresponding command or Airflow DAG. Stage each bundle in isolation. Keep it unchanged until the writer finishes. Generate counts from the upstream change log and compute SHA-256 over the exact exported Parquet bytes before transport. Deriving a new manifest from a partial inbox would erase the very signal these checks need.

| Field | Producer supplies |
|---|---|
| `day` | The inbox date in YYYY-MM-DD format. For refunds use the delivery date. |
| `sequence` | Consecutive positive integer starting at 1 for each date **and** inbox. A transaction bundle and a refund bundle can both have sequence 1. |
| `sources` | Nonempty object keyed by logical source name. Each entry has positive integer `rows` and a 64-character lowercase hexadecimal `sha256`. |
| `expected_payments` | Required only for transaction bundles, including reference-only updates. Count all active payment IDs on the date after applying this bundle. Include waiting payments, exclude deletes and count each correction once. Zero is valid. |

[Transaction bundles](transactions.md#submit-a-batch) list exactly the submitted Parquet stems, for example `payments` and `merchant_sales`. [Refund bundles](refunds.md#incremental-refunds) use just `refunds` for `changes.parquet`, covering both DAILY and STANDALONE changes together. An independent `refunds.parquet` snapshot is outside this check. See the [sample producer](../../scripts/incremental_example.py) for executable examples.

Count one row per distinct change including deletes. A ledger leg is one key. Each refund feed and reference pair is one key. A repeated key within a controlled file fails even if both rows are identical. Valid stale versions and replays each receive one decision. Payment totals use the incremental report and pending counts, so the warehouse needs no full input scan to establish the denominator.

## Enforcement and recovery

- Set `REQUIRE_DELTA_MANIFEST=1` in the writer environment or `.env` to require a manifest from the first delta. Recreate an existing Airflow container to load a changed environment. The default permits legacy deliveries until the first controlled success for that date and inbox. Later submissions there always require a manifest. Sequence 1 can start mid-day if its payment total includes prior active records.
- A manifest alone triggers validation even when all declared files are missing. The daily router still prefers a daily count, then transactions, then refund changes. Use the explicit commands or DAGs when multiple inboxes are populated.
- Only a committed OK or REVIEW advances the sequence. Restore missing deliveries in order. Correct rejected data and resubmit with the uncommitted sequence. Never reuse a committed sequence for different content. Issue a new sequence and higher record versions for corrections.
- For a transient failure after archiving, use `make recover BATCH=<batch-id>`. Recovery verifies the saved manifest and archived files independently of the live inbox. An old replay cannot replace a newer payment denominator. Missing files rejected before archiving require a fresh submission.
- Published payments divided by the latest controlled active total measures availability. The dashboard shows **0 of 0** for verified zero and **—** without a known control. A later daily snapshot supplies its own count. Its 90% volume guard remains separate.
- The manifest verifies delivery against the producer declaration. Enable the independent [delivery monitor](delivery-monitor.md) to catch silent producers, missing closes and missing final bundles even when there is no later sequence. A producer can still declare incorrect totals. Checksums detect changed bytes and do not authenticate the producer.

Run `.venv/bin/python -m pytest -q tests/test_completeness.py` for the [regression suite](../../tests/test_completeness.py).
