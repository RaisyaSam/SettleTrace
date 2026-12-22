import logging
import pendulum
from datetime import timedelta
from airflow.decorators import dag, task
from airflow.operators.python import get_current_context


def alert(context):
    message = (
        f"SettleTrace failed: {context['task_instance'].task_id} {context['run_id']}"
    )
    logging.error(message)
    post("FAILURE_WEBHOOK", message)


def post(variable, message):
    import os, urllib.request, json

    if os.getenv(variable):
        urllib.request.urlopen(
            urllib.request.Request(
                os.environ[variable],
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
            p.inbox(day)
            action = "pipeline"
            replay_batch = None
            if mode in ("daily", "backfill"):
                action = p.daily_action(day)
                if action is None and conf.get("generate_if_missing") is True:
                    action = "pipeline"
                if action is None:
                    from airflow.exceptions import AirflowSkipException

                    raise AirflowSkipException("No new files on incremental date")
            if mode == "transactions":
                action = "transaction-delta"
            if mode == "refunds":
                delivery = conf.get("mode", "snapshot")
                if delivery not in ("snapshot", "delta"):
                    raise ValueError("refund mode must be snapshot or delta")
                action = "refund-delta" if delivery == "delta" else "refunds"
            if mode == "recover":
                day, action, replay_batch = p.recovery_target(day, conf.get("batch"))
            return {"day": day, "action": action, "replay_batch": replay_batch}

        @task
        def create_sources(target):
            import pipeline as p

            day = target["day"]
            if target["action"] == "pipeline" and not (p.inbox(day) / "count").exists():
                p.prepare(day, 100000)
            return target

        @task
        def ingest(target, settlement):
            import pipeline as p

            if target["action"] in ("refunds", "refund-delta", "transaction-delta"):
                return
            day = target["day"]
            for src in p.contracts:
                if (src == "settlements") == settlement:
                    p.archive(
                        p.inbox(day) / (src + ".parquet"), p.ROOT, f"day={day}/{src}"
                    )

        @task
        def transform_validate_reconcile(target):
            import pipeline as p

            return p.main(
                target["action"], target["day"], replay_batch=target["replay_batch"]
            )[1]

        @task
        def exception_report(batch):
            import pipeline as p

            with p.duckdb.connect(str(p.ROOT / "bank.db"), read_only=True) as c:
                return c.execute(
                    """with published as (
                           select ? run_id union all
                           select run_id from refund_refreshes where trigger_batch=?
                       )
                       select business_date::varchar,category,count(*) from report_exceptions
                       semi join published using(run_id) group by 1,2
                       union all
                       select business_date::varchar,'awaiting reference data',payments+merchant_sales
                       from pending_counts semi join published using(run_id)
                       where payments+merchant_sales>0 order by 1,2""",
                    [batch, batch],
                ).fetchall()

        target = business_date()
        if mode not in ("refunds", "transactions"):
            target = create_sources(target)
        batch = transform_validate_reconcile(target)
        if mode not in ("refunds", "transactions"):
            ingest.override(task_id="transaction_ingestion")(target, False) >> batch
            ingest.override(task_id="settlement_ingestion")(target, True) >> batch
        exception_report(batch)

    return flow()


daily = workflow("daily")
backfill = workflow("backfill")
recover = workflow("recover")
refunds = workflow("refunds")
transactions = workflow("transactions")


@dag(
    dag_id="settletrace_delivery_monitor",
    start_date=pendulum.datetime(2026, 1, 1, tz="Asia/Kuala_Lumpur"),
    schedule="*/15 * * * *",
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=2),
        "on_failure_callback": alert,
    },
)
def delivery_monitor():
    @task
    def check_producers():
        import pipeline as p
        from data_quality.delivery import monitor

        conf = get_current_context()["dag_run"].conf or {}
        result = monitor(p.ROOT, conf.get("day"))
        return len(result["findings"])

    @task
    def report_changes(open_count):
        import pipeline as p
        from data_quality.delivery import notify

        def send(message):
            logging.info("%s", message)
            post("DELIVERY_WEBHOOK", message)

        notify(p.ROOT, send)
        logging.info("Open producer findings in scan: %s", open_count)

    report_changes(check_producers())


monitor_dag = delivery_monitor()
