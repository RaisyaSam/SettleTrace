# Failure lab

Use a dedicated date. Run `make simulate-incident INCIDENT=volume DAY=2026-04-10` then `make recover DAY=2026-04-10`. The simulator creates clean inputs and a separate damaged delivery. Contract failures return a nonzero exit. Reviewable financial discrepancies publish with REVIEW. A duplicate replay should succeed. Recovery republishes the clean input for that date. Use `make recover BATCH=...` to locate the business date from a prior attempt. This uses the current approved snapshot for that date, not historical bytes from that attempt.

Inspect var/local/bank.db. Substitute the date in the queries. Each row below names its test parameter in tests/test_bank.py.

| INCIDENT | Cause and impact | Detection and query | Repair before replay in a real feed | Prevention |
|---|---|---|---|---|
| missing | Gateway export absent, cannot confirm captures | A, F missing source | Request export | Producer manifest |
| duplicate | Retried delivery risks double counting | F identical digest | Reuse existing object | Conditional writes |
| schema | Missing amount field blocks valuation | A schema drift | Restore sen mapping | Version contracts |
| late | One bank payment trails its settlement | E orphan | Merge late row into dated input | Overlap extraction windows |
| partial | Injected crash after staging risks incomplete publication | A interrupted | Retry transaction | Atomic publish |
| amount | Payout inflated by 50 sen | E amount mismatch | Request signed correction | Per-ID checks |
| empty | Header-only payment feed | A empty payments | Re-export partition | Row-count gate |
| volume | Half the extract lost | A volume drop | Rebuild complete export | Compare to control count |
| watermark | Cursor set to stream maximum skips every row | A watermark omitted | Reset cursor and replay date | Check candidate coverage |
| historical | Revised historical payout inflated by 100 sen | E and R | Reissue prior-day snapshot | Preserve prior versions |

```sql
-- A
select batch,state,error,scenario from audit where day='2026-04-10' order by started desc;
-- F
select source,checksum,count(*) from files join audit using(batch) where day='2026-04-10' group by all;
-- E
select id,category,difference_sen,evidence from report_exceptions
where run_id = (select run_id from reconciliation_runs
                where business_date='2026-04-10' order by revision desc limit 1);
-- R
select started,action,problems,discrepancy from reports join audit on batch=run_id where day='2026-04-10' order by started;
```
