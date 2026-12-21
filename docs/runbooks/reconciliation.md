# Verify incremental reconciliation

After `make setup`, run this from the repository root. The subshell isolates the synthetic data from your existing warehouse.

```sh
(
set -e
export ST_DATA_DIR=$(mktemp -d) ST_ENV=trial STORE=file DAY=2026-03-01
unset BATCH
make demo
make recover
make recover
.venv/bin/python - <<'PY'
import pipeline as p
with p.duckdb.connect(str(p.ROOT / "bank.db"), read_only=True) as db:
    print(p.ROOT / "bank.db")
    print(db.sql("""
        select revision, checked, upserts, removed, problems, discrepancy
        from reconciliation_runs join reports using (business_date, run_id)
        where business_date = '2026-03-01' order by revision
    """).fetchall())
PY
)
```

Expected rows in revision order, with the final column in sen

```text
[(1, 10000, 10000, 0, 2, 25000), (2, 2, 2, 0, 0, 0), (3, 0, 0, 0, 0, 0)]
```

- `checked` counts distinct transaction IDs evaluated for this date, including deletions. Multiple findings on one transaction count once.
- `upserts` counts new or rewritten facts. `removed` counts previous facts that no longer have any matching source. A payment removed from the bank feed can remain as an orphan if external records survive.
- A zero-work report can still show open findings. The figures represent the state of the entire date after the change. Existing databases start with a revision zero whose work counts are unknown.

## Trace a late refund

After [applying a refund change](refunds.md#incremental-refunds), run this query in that environment's DuckDB warehouse. The same trigger identifies the delivery report and any linked revisions. A delivery on 1 April can check zero April transactions and one March transaction.

```sql
select coalesce(f.trigger_batch, r.run_id) as trigger_id,
       r.business_date, r.revision, r.checked, r.upserts, r.removed,
       t.problems, r.run_id
from reconciliation_runs r
join reports t using (run_id, business_date)
left join refund_refreshes f using (run_id)
join audit a on a.batch = r.run_id
where a.action in ('refund-delta', 'refunds', 'refund_refresh')
order by a.started desc, r.business_date;
```

Use the report's `run_id` to inspect `report_exceptions` and `report_refund_history`. For current facts, filter by business date and transaction ID. The fact keeps the run ID of its last evaluation. The [warehouse dictionary](../architecture/model.md) explains the evidence tables and views.

## Investigate unexpected work

Check the source changes, `sla_hours` and `rules_hash` against the previous revision for the same date. A change to the matching SQL invalidates every transaction on that date when it next publishes. A failure rolls back the entire publication, including linked reports. Inspect the failed attempt in `audit`, correct the source and retry using the [recovery instructions](refunds.md).

Run `.venv/bin/python -m pytest -W error -q tests/test_incremental.py` to compare incremental results with a complete match from Silver after corrections, removals and backfills. The [Docker integration](integration.md) also verifies how many original fact run IDs survive across 110,000 payments.
