import os, time, json, uuid, fcntl, sys, hashlib
from pathlib import Path
from datetime import date
import duckdb
from dotenv import load_dotenv
from data_generator.bank import generate
from data_quality import completeness
from data_quality.contracts import stage, contracts
from ingestion.store import archive
from ingestion import transaction_delta, deferred
from ingestion.refund_delta import stage_changes
from reconciliation.publication import publish

BASE = Path(__file__).resolve().parent
load_dotenv(BASE / ".env")
ROOT = Path(os.getenv("ST_DATA_DIR", BASE / "var")) / os.getenv("ST_ENV", "local")
DAY = os.getenv("DAY", "2026-03-01")


def inbox(day):
    return ROOT / "input" / date.fromisoformat(day).isoformat()


def transaction_inbox(day):
    return ROOT / "transactions" / date.fromisoformat(day).isoformat()


def refund_inbox(day):
    return ROOT / "refunds" / date.fromisoformat(day).isoformat()


def validate_daily(db, n, scenario):
    count = db.execute("select count(*) from payments").fetchone()[0]
    if not count:
        raise ValueError("empty payments")
    if count < n * 0.9:
        raise ValueError("volume drop")
    if db.execute(
        """select 1 from payments left join accounts using(account_id) left join merchants using(merchant_id)
    left join reference using(channel,currency) where city is null or merchant_name is null or scale_digits is distinct from 2 limit 1"""
    ).fetchone():
        raise ValueError("broken reference")
    if db.sql(
        """select 1 from merchant_sales anti join merchants using(merchant_id) limit 1"""
    ).fetchone():
        raise ValueError("broken reference in merchant_sales to merchants")
    if scenario == "partial":
        raise RuntimeError("interrupted after silver")
    if scenario == "watermark":
        cutoff = db.execute("select max(event_at) from payments").fetchone()[0]
        if (
            db.execute(
                "select count(*) from payments where event_at>?", [cutoff]
            ).fetchone()[0]
            != count
        ):
            raise ValueError("watermark omitted rows")


def run(
    day, action="pipeline", scenario="", n=100000, folder=None, *, replay_batch=None
):
    delta = action == "refund-delta"
    refund_only = action in ("refunds", "refund-delta")
    transactions = action == "transaction-delta"
    if transactions:
        folder = folder or transaction_inbox(day)
        n = 0
    elif refund_only:
        folder = folder or refund_inbox(day)
        n = 0
    else:
        folder = folder or inbox(day)
    ROOT.mkdir(exist_ok=True, parents=True)
    batch = uuid.uuid4().hex
    start = time.monotonic()
    with (ROOT / "writer.lock").open("w") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        with duckdb.connect(str(ROOT / "bank.db")) as c:
            sql = c.execute
            sql(
                """create table if not exists audit(batch varchar,day date,action varchar,scenario varchar,started timestamptz,duration double,state varchar,error varchar,expected_rows bigint);
            create table if not exists files(batch varchar,source varchar,path varchar,checksum varchar,received timestamptz);
            create table if not exists quarantine(day date,source varchar,payload varchar)"""
            )
            sql(
                "insert into audit values (?,?,?,?,now(),0,'RUNNING','',?)",
                [batch, day, action, scenario, n],
            )

            def finish(state, error=""):
                sql(
                    "update audit set duration=?,state=?,error=? where batch=?",
                    [time.monotonic() - start, state, error, batch],
                )
                print(
                    json.dumps(dict(batch=batch, day=day, state=state, error=error)),
                    flush=True,
                )

            try:
                manifest = None
                if transactions or delta:
                    manifest = completeness.prepare(
                        c, day, batch, action, folder, replay_batch
                    )
                paths = {}
                if transactions:
                    files = transaction_delta.collect(
                        c, folder, ROOT, day, replay_batch
                    )
                    # A crash must never leave a replayable partial manifest.
                    sql("begin")
                    for name, (dest, digest) in files.items():
                        paths[name] = dest
                        sql(
                            "insert into files values (?,?,?,?,now())",
                            [batch, name, str(dest), digest],
                        )
                    sql("commit")
                else:
                    for name in ("refunds",) if refund_only else contracts:
                        p = folder / ("changes.parquet" if delta else name + ".parquet")
                        if delta and replay_batch:
                            original = sql(
                                """select path,checksum from files join audit using(batch)
                                   where batch=?
                                   and day=? and action='refund-delta' and source='refunds'""",
                                [replay_batch, day],
                            ).fetchone()
                            if not original:
                                raise ValueError(
                                    "no archived delta for this batch, submit a new change file"
                                )
                            dest, digest = Path(original[0]), original[1]
                            if hashlib.sha256(dest.read_bytes()).hexdigest() != digest:
                                raise ValueError(
                                    "archived refund delta checksum mismatch"
                                )
                        else:
                            if (
                                action == "recover"
                                and name == "settlements"
                                and (folder / "corrected.parquet").exists()
                            ):
                                p = folder / "corrected.parquet"
                            dest, digest = archive(p, ROOT, f"day={day}/{name}")
                        paths[name] = dest
                        sql(
                            "insert into files values (?,?,?,?,now())",
                            [batch, name, str(dest), digest],
                        )
                if manifest:
                    completeness.check_files(c, batch, manifest, paths)
                sql("begin")
                if delta:
                    stage_changes(c, paths["refunds"])
                elif not transactions:
                    sql(
                        "delete from quarantine where day=? and (source='refund_only')=?",
                        [day, refund_only],
                    )
                    for name, path in paths.items():
                        stage(
                            c,
                            name,
                            path,
                            day,
                            quarantine_source="refund_only" if refund_only else name,
                        )
                if not refund_only and not transactions:
                    validate_daily(c, n, scenario)
                # Backfill old snapshots once, atomically with the first new publication.
                legacy = sql(
                    """select table_name from information_schema.columns
                    where table_schema='main' and table_name in ('silver_payments','fact')
                    group by table_name having countif(column_name='refund_due_sen')=0"""
                ).fetchall()
                for (table,) in legacy:
                    principal = "sen" if table == "silver_payments" else "expected"
                    sql(f"alter table {table} add column refund_due_sen bigint")
                    sql(
                        f"update {table} set refund_due_sen=case when needs_refund "
                        f"then {principal} when not needs_refund then 0 end"
                    )

                result = publish(
                    c,
                    day,
                    batch,
                    int(os.getenv("SLA_HOURS", "48")),
                    refund_only=refund_only,
                    delta=delta,
                    transaction_paths=paths if transactions else None,
                )
                if manifest:
                    completeness.check_publication(c, batch, result)
                sql((BASE / "reconciliation" / "dim_account.sql").read_text())
                finish(deferred.report_state(c, result))
                sql("commit")
                return result
            except Exception as e:
                try:
                    sql("rollback")
                except duckdb.TransactionException:
                    pass
                finish("FAILED", str(e))
                raise


SCENARIOS = [
    "missing",
    "duplicate",
    "schema",
    "late",
    "partial",
    "amount",
    "empty",
    "volume",
    "watermark",
    "historical",
]


def prepare(day, n, mystery=False):
    folder = inbox(day)
    if not mystery:
        (folder / "corrected.parquet").unlink(missing_ok=True)
    generate(folder, day, n, mystery)
    (folder / "count").write_text(str(n))


def simulate(day, scenario, n=100000):
    import shutil

    assert scenario in SCENARIOS
    prepare(day, n)
    source = inbox(day)
    target = source.parent / (day + "-fault")
    shutil.copytree(source, target, dirs_exist_ok=True)
    if scenario in ("duplicate", "historical"):
        run(day, n=n)
    if scenario == "missing":
        (target / "gateway.parquet").unlink()
    edits = {
        "schema": "select * exclude (sen) from t",
        "late": "select * from t where id not like '%0000001'",
        "amount": "select * replace(sen+if(id like '%0000001',50,0) as sen) from t",
        "empty": "select * from t limit 0",
        "volume": f"select * from t limit {n//2}",
        "historical": "select * replace(sen+if(id like '%0000002',100,0) as sen) from t",
    }
    if scenario in edits:
        file = (
            "settlements" if scenario in ("amount", "historical") else "payments"
        ) + ".parquet"
        with duckdb.connect() as c:
            c.read_parquet(str(source / file)).create_view("t")
            c.sql(edits[scenario]).write_parquet(str(target / file))
    return run(day, "simulate", scenario, n, target)


def has_transactions(day):
    folder = transaction_inbox(day)
    return (folder / "manifest.json").exists() or any(folder.glob("*.parquet"))


def has_refund_delta(day):
    folder = refund_inbox(day)
    return (folder / "manifest.json").exists() or (folder / "changes.parquet").exists()


def daily_action(day):
    """Never synthesize daily files over an incremental date."""
    if (inbox(day) / "count").exists():
        return "pipeline"
    if has_transactions(day):
        return "transaction-delta"
    if has_refund_delta(day):
        return "refund-delta"
    return None


def recovery_target(day, batch=None):
    if batch:
        with duckdb.connect(str(ROOT / "bank.db"), read_only=True) as c:
            row = c.execute(
                "select day,expected_rows,action from audit where batch=?", [batch]
            ).fetchone()
        if row is None:
            raise ValueError("unknown recovery batch")
        day, expected, prior_action = str(row[0]), row[1], row[2]
        if prior_action in ("refund-delta", "transaction-delta"):
            return day, prior_action, batch
        if prior_action == "refunds":
            return day, "refunds", None
        if prior_action == "refund_refresh":
            with duckdb.connect(str(ROOT / "bank.db"), read_only=True) as c:
                source = c.execute(
                    "select source_batch from refund_refreshes where run_id=?", [batch]
                ).fetchone()[0]
            return recovery_target(day, source)
        if expected != int((inbox(day) / "count").read_text()):
            raise ValueError("restore original input size first")
    elif not (inbox(day) / "count").exists():
        if has_transactions(day):
            if (
                has_refund_delta(day)
                or (refund_inbox(day) / "refunds.parquet").exists()
            ):
                raise ValueError("multiple inboxes for this date, recover by batch ID")
            return day, "transaction-delta", None
        if has_refund_delta(day):
            return day, "refund-delta", None
        if (refund_inbox(day) / "refunds.parquet").exists():
            return day, "refunds", None
    return day, "recover", None


def main(action, day=DAY, *, replay_batch=None):
    if action == "pipeline" and not (inbox(day) / "count").exists():
        mode = daily_action(day)
        if mode in ("transaction-delta", "refund-delta"):
            return run(day, mode)
        raise ValueError("no change files or daily count for this date")
    if action == "demo":
        prepare(day, 10000, True)
        return run(day, "demo", n=10000)
    if action in ("refunds", "refund-delta", "transaction-delta"):
        return run(day, action, replay_batch=replay_batch)
    n = int(os.getenv("ROWS", "100000"))
    if action == "generate":
        return prepare(day, n)
    if action == "simulate-incident":
        return simulate(day, os.getenv("INCIDENT", "amount"), n)
    if action == "recover":
        day, mode, replay_batch = recovery_target(day, os.getenv("BATCH"))
        if mode in ("refunds", "refund-delta", "transaction-delta"):
            return run(day, mode, replay_batch=replay_batch)
    if action == "recover" and (inbox(day) / "corrected.parquet").exists():
        import shutil

        shutil.copyfile(
            inbox(day) / "corrected.parquet", inbox(day) / "settlements.parquet"
        )
    return run(day, action, n=int((inbox(day) / "count").read_text()))


if __name__ == "__main__":
    print(main(sys.argv[1]))
