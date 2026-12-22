"""Exercise daily, refund, recovery and backfill DAGs against a dedicated MinIO bucket."""

import hashlib
import os
from unittest.mock import patch
from datetime import datetime, timezone
from pathlib import Path

import boto3
from airflow.models import DagBag
from airflow.utils.state import DagRunState

import pipeline as p
from data_generator.bank import defer_instalment
from scripts.transaction_example import write_changes
from scripts.incremental_example import write_step
from scripts.delivery_demo import close


def check():
    assert os.environ["ST_ENV"].startswith("integration-")
    client = boto3.client("s3", endpoint_url=os.environ["S3_ENDPOINT"])
    bucket = os.environ["BUCKET"]
    assert bucket.startswith("integration-")
    client.create_bucket(Bucket=bucket)
    bag = DagBag(os.environ["AIRFLOW__CORE__DAGS_FOLDER"], include_examples=False)
    assert not bag.import_errors, bag.import_errors

    first = bag.get_dag("settletrace_daily").get_task("transaction_ingestion")
    assert first.retries == 2
    with patch.dict(os.environ, FAILURE_WEBHOOK="https://example.invalid/test"), patch(
        "urllib.request.urlopen"
    ) as send, patch("logging.error") as alert_log:
        first.on_failure_callback(
            {"task_instance": first, "run_id": "synthetic-failure"}
        )
        alert_log.assert_called_once_with(
            "SettleTrace failed: transaction_ingestion synthetic-failure"
        )
        send.assert_called_once()
        assert b"synthetic-failure" in send.call_args.args[0].data

    def execute(workflow, number, **conf):
        dag = bag.get_dag("settletrace_" + workflow)
        run = dag.test(
            execution_date=datetime(2026, 5, number, tzinfo=timezone.utc), run_conf=conf
        )
        assert run.state == DagRunState.SUCCESS
        assert len(run.get_task_instances()) == (
            2
            if workflow == "delivery_monitor"
            else 3 if workflow in ("refunds", "transactions") else 6
        )
        assert all(t.state == "success" for t in run.get_task_instances())

    day = "2026-03-01"
    later = "2026-03-02"
    p.prepare(day, 10000, mystery=True)
    p.prepare(later, 100000)
    defer_instalment(p.inbox(day), p.inbox(later), day)
    solo = "2026-03-03"
    defer_instalment(p.inbox(later), p.refund_inbox(solo), later, refund_only=True)
    broken = p.run(day, "demo", n=10000)
    assert broken[5:10] == (0, 25000, 1, 1, 3)
    execute("daily", 1, day=later)
    with p.duckdb.connect(str(p.ROOT / "bank.db"), read_only=True) as db:
        assert db.sql(
            """select problems,discrepancy from reports join refund_refreshes using(run_id)"""
        ).fetchall() == [(2, 25000)]
        assert (
            db.sql(
                """select count(distinct delivery_date),sum(sen)
               from report_refund_history join refund_refreshes using(run_id)
               where id='2026-03-01-0000202'"""
            ).fetchone()
            == (2, 23246)
        )
    execute("refunds", 4, day=solo)
    assert not p.inbox(solo).exists()
    with p.duckdb.connect(str(p.ROOT / "bank.db"), read_only=True) as db:
        assert (
            db.sql(
                """
            select source,transactions,problems from files join audit using(batch)
            join reports on run_id=batch where action='refunds'
        """
            ).fetchall()
            == [("refunds", 0, 0)]
        )
        assert (
            db.sql(
                """
            select a.day::varchar,a.state from refund_refreshes x join audit a on x.run_id=a.batch
            join audit t on x.trigger_batch=t.batch where t.action='refunds'
        """
            ).fetchall()
            == [(later, "OK")]
        )
        refund_batch = db.sql(
            "select batch from audit where action='refunds'"
        ).fetchone()[0]
    execute("recover", 5, batch=refund_batch)
    assert not p.inbox(solo).exists()
    # Submit an extra sen, withdraw just that reference, then replay the old
    # archived patch through recovery after the inbox has changed.
    change_file = p.refund_inbox(solo) / "changes.parquet"
    with p.duckdb.connect() as db:
        db.sql(
            """select '2026-03-02-0000202' id,'extra' reference_id,1 sen,'REFUND' kind"""
        ).write_parquet(str(change_file))
    execute("refunds", 6, day=solo, mode="delta")
    with p.duckdb.connect(str(p.ROOT / "bank.db"), read_only=True) as db:
        original = db.sql("select run_id from refund_changes").fetchone()[0]
        assert (
            db.sql(
                """select category,difference_sen from exceptions join fact using(run_id,id)
                         where id='2026-03-02-0000202'"""
            ).fetchall()
            == [("double refund", 1)]
        )
    with p.duckdb.connect() as db:
        db.sql(
            """select '2026-03-02-0000202' id,'extra' reference_id,null::bigint sen,
                         null::varchar kind,2 as version,'DELETE' as operation"""
        ).write_parquet(str(change_file))
    execute("refunds", 7, day=solo, mode="delta")
    execute("recover", 8, batch=original)
    assert not p.inbox(solo).exists()
    execute("backfill", 2, day=later)
    execute("recover", 3, batch=broken[1])
    with p.duckdb.connect(str(p.ROOT / "bank.db"), read_only=True) as db:
        assert db.sql("select count(*) from fact").fetchone()[0] == 110000
        assert db.sql("select count(*) from audit where state='OK'").fetchone()[0] == 9
        assert db.sql(
            """select outcome,count(*) from refund_changes group by 1 order by 1"""
        ).fetchall() == [("APPLIED", 2), ("STALE", 1)]
        assert (
            db.sql(
                """select count(*),count(distinct checksum) from files join audit using(batch)
                         where action='refunds' and source='refunds'"""
            ).fetchone()
            == (2, 1)
        )
        assert db.sql("select count(*) from refund_refreshes").fetchone() == (4,)
        # Four single-reference changes, two corrected settlements. A replay
        # must neither rematch the other payments nor restamp their run IDs.
        assert (
            db.sql(
                """
            select checked,upserts,removed,count(*) from reconciliation_runs
            group by 1,2,3 order by checked
        """
            ).fetchall()
            == [
                (0, 0, 0, 6),
                (1, 1, 0, 4),
                (2, 2, 0, 1),
                (10000, 10000, 0, 1),
                (100000, 100000, 0, 1),
            ]
        )
        assert (
            db.sql(
                """
            select count(*) from fact join reconciliation_runs using(run_id)
            where revision=1
        """
            ).fetchone()
            == (109996,)
        )
        assert (
            db.sql(
                "select discrepancy from reports join audit on run_id=batch where action='recover'"
            ).fetchone()[0]
            == 0
        )
        # Daily, backfill and recovered dates must retain both parts exactly once.
        assert (
            db.sql(
                """select business_date, refund_due_sen, refunds, returned
               from fact where id like '%-0000202' order by business_date"""
            ).fetchall()
            == [
                (datetime(2026, 3, day_number).date(), 23246, 2, 23246)
                for day_number in (1, 2)
            ]
        )
    write_changes(later, 1, with_reference=True)
    execute("transactions", 9, day=later)
    with p.duckdb.connect(str(p.ROOT / "bank.db"), read_only=True) as db:
        batch, checked, problems, affected = db.sql(
            """
            select run_id,checked,problems,affected from reconciliation_runs
            join reports using(run_id) join audit on batch=run_id
            where action='transaction-delta'
        """
        ).fetchone()
        assert (checked, problems, affected) == (1, 4, 1)
        assert (
            db.execute(
                """
            select count(*) from silver_payments p
            join silver_accounts a using(business_date,account_id,run_id)
            join silver_reference r using(business_date,channel,currency,run_id)
            join silver_merchants m using(business_date,merchant_id,run_id)
            join silver_merchant_sales s using(business_date,id,merchant_id,run_id)
            where p.run_id=? and s.sen=p.sen+1""",
                [batch],
            ).fetchone()
            == (1,)
        )
    write_changes(later, 2, correct=True, with_reference=True)
    execute("transactions", 10, day=later)
    execute("recover", 11, batch=batch)
    with p.duckdb.connect(str(p.ROOT / "bank.db"), read_only=True) as db:
        assert (
            db.sql(
                """select checked,problems,discrepancy from reconciliation_runs
            join reports using(run_id) join audit on batch=run_id
            where action='transaction-delta' order by revision"""
            ).fetchall()
            == [(1, 4, 1), (1, 0, 0), (0, 0, 0)]
        )
        assert db.sql(
            """select outcome,count(*) from transaction_changes group by 1 order by 1"""
        ).fetchall() == [("APPLIED", 18), ("STALE", 9)]
        assert (
            db.sql(
                """select source,count(*),count(distinct checksum) from files join audit using(batch)
        where action='transaction-delta' group by 1 order by 1"""
            ).fetchall()
            == [(src, 3, 2) for src in sorted(set(p.contracts) - {"refunds"})]
        )
        for table, condition in [
            ("dim_account", "account_id=501"),
            ("silver_merchants", "merchant_id=80"),
            ("silver_reference", "channel='DuitNow Online'"),
        ]:
            assert db.sql(
                f"select count(*) from {table} where {condition}"
            ).fetchone() == (0,)
    # Prove the first publication works without any prior tables, files or counts.
    with patch.object(p, "ROOT", p.ROOT / "incremental"):
        cold = "2026-03-04"
        write_step(cold, "payment", controlled=True)
        execute("transactions", 12, day=cold)
        with p.duckdb.connect(str(p.ROOT / "bank.db"), read_only=True) as db:
            original = db.sql(
                "select batch from audit where state='REVIEW'"
            ).fetchone()[0]
            assert db.sql("select count(*) from pending_records").fetchone() == (2,)
        write_step(cold, "complete", controlled=True)
        execute("daily", 13, day=cold)
        write_step(cold, "refund", controlled=True)
        execute("refunds", 14, day=cold, mode="delta")
        execute("recover", 15, batch=original)
        assert not p.inbox(cold).exists()
        with p.duckdb.connect(str(p.ROOT / "bank.db"), read_only=True) as db:
            assert (
                db.sql(
                    """
                select count(*),sum(received_rows) from source_checks
                where expected_rows=received_rows and expected_sha256=received_sha256
            """
                ).fetchone()
                == (11, 12)
            )
            assert db.sql(
                "select count(*) from delta_manifests where is_replay"
            ).fetchone() == (1,)
            assert db.sql("select count(*) from snapshot_controls").fetchone() == (0,)
            assert db.sql("select count(*) from deferred_releases").fetchone() == (2,)
            assert (
                db.sql(
                    """select checked,transactions,problems,pc.payments,pc.merchant_sales,state
                from reports join reconciliation_runs using(run_id)
                join pending_counts pc using(run_id) join audit on batch=run_id
                order by revision"""
                ).fetchall()
                == [
                    (0, 0, 0, 1, 1, "REVIEW"),
                    (1, 1, 1, 0, 0, "REVIEW"),
                    (1, 1, 0, 0, 0, "OK"),
                    (0, 1, 0, 0, 0, "OK"),
                ]
            )
        # No new input files are needed for a scheduled close check. Deliberately
        # omit the final refund signal, then verify exactly one alert and recovery.
        for source in set(p.contracts) - {"refunds"}:
            seq = 1 if source in ("payments", "merchant_sales") else 2
            close(p.ROOT, cold, source, 1, 2 if source == "ledger" else 1, seq)
        with patch.dict(
            os.environ,
            DELIVERY_WEBHOOK="https://example.invalid/test",
            DELIVERY_SCHEDULE="",
        ), patch("urllib.request.urlopen") as send:
            execute("delivery_monitor", 16, day=cold)
            execute("delivery_monitor", 17, day=cold)
            send.assert_called_once()
            assert b"refunds OPEN MISSING_EOD" in send.call_args.args[0].data
            close(p.ROOT, cold, "refunds", 1, 1, 1)
            execute("delivery_monitor", 18, day=cold)
            assert send.call_count == 2
            assert b"refunds RESOLVED CLOSED" in send.call_args.args[0].data
        with p.duckdb.connect(str(p.ROOT / "bank.db"), read_only=True) as db:
            assert db.sql(
                "select count(*) from producer_status where status='CLOSED'"
            ).fetchone() == (9,)
            assert db.sql(
                "select count(*) from delivery_events where notified_at is not null"
            ).fetchone() == (2,)
        objects = client.list_objects_v2(Bucket=bucket)["Contents"]
        assert len(objects) == 47, len(objects)
        for obj in objects:
            body = client.get_object(Bucket=bucket, Key=obj["Key"])["Body"].read()
            assert hashlib.sha256(body).hexdigest() == Path(obj["Key"]).stem
    print("PASS: 18 DAG runs, 75 tasks, 47 verified objects, 110001 payments")


if __name__ == "__main__":
    check()
