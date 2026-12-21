import logging
import pendulum
from datetime import timedelta
from airflow.decorators import dag, task
from airflow.operators.python import get_current_context


def alert(context):
    import os, urllib.request, json

    message = (
        f"SettleTrace failed: {context['task_instance'].task_id} {context['run_id']}"
    )
    logging.error(message)
    if os.getenv("FAILURE_WEBHOOK"):
        urllib.request.urlopen(
            urllib.request.Request(
                os.environ["FAILURE_WEBHOOK"],
                json.dumps({"text": message}).encode(),
                {"Content-Type": "application/json"},
            ),
            timeout=5,
        ).close()


def workflow(mode):
    @dag(
        dag_id="settletrace_" + mode,
        start_date=pendulum.datetime(2026, 1, 1, tz="Asia/Kuala_Lumpur"),
        schedule="@daily" if mode == "daily" else None,
        catchup=False,
        max_active_runs=1,
        default_args={
            "retries": 2,
            "retry_delay": timedelta(minutes=2),
            "on_failure_callback": alert,
        },
    )
    def flow():
        @task
        def business_date():
            import pipeline as p

            ctx = get_current_context()
            conf = ctx["dag_run"].conf or {}
            day = (
                conf.get("day")
                or pendulum.instance(ctx["logical_date"])
                .in_timezone("Asia/Kuala_Lumpur")
                .to_date_string()
            )
            if mode == "recover" and conf.get("batch"):
                with p.duckdb.connect(str(p.ROOT / "bank.db"), read_only=True) as c:
                    day = str(
                        c.execute(
                            "select day from audit where batch=?", [conf["batch"]]
                        ).fetchone()[0]
                    )
            p.inbox(day)
            return day

        @task
        def create_sources(day):
            import pipeline as p

            if mode != "recover" and not (p.inbox(day) / "count").exists():
                p.prepare(day, 100000)
            return day

        @task
        def ingest(day, settlement):
            import pipeline as p

            for src in p.contracts:
                if (src == "settlements") == settlement:
                    p.archive(
                        p.inbox(day) / (src + ".parquet"), p.ROOT, f"day={day}/{src}"
                    )

        @task
        def transform_validate_reconcile(day):
            import pipeline as p

            return p.main("recover" if mode == "recover" else "pipeline", day)[1]

        @task
        def exception_report(batch):
            import pipeline as p

            with p.duckdb.connect(str(p.ROOT / "bank.db"), read_only=True) as c:
                return c.execute(
                    """select business_date::varchar,category,count(*) from exceptions
                       where run_id=? or run_id in
                         (select run_id from refund_refreshes where trigger_batch=?)
                       group by 1,2 order by 1,2""",
                    [batch, batch],
                ).fetchall()

        day = create_sources(business_date())
        batch = transform_validate_reconcile(day)
        ingest.override(task_id="transaction_ingestion")(day, False) >> batch
        ingest.override(task_id="settlement_ingestion")(day, True) >> batch
        exception_report(batch)

    return flow()


daily = workflow("daily")
backfill = workflow("backfill")
recover = workflow("recover")
