import os, time, json, uuid, fcntl, sys
from pathlib import Path
from datetime import date
import duckdb
from dotenv import load_dotenv
from data_generator.bank import generate
from data_quality.contracts import stage, contracts
from ingestion.store import archive

BASE = Path(__file__).resolve().parent
load_dotenv(BASE / ".env")
ROOT = Path(os.getenv("ST_DATA_DIR", BASE / "var")) / os.getenv("ST_ENV", "local")
DAY = os.getenv("DAY", "2026-03-01")


def inbox(day):
    return ROOT / "input" / date.fromisoformat(day).isoformat()


def run(day, action="pipeline", scenario="", n=100000, folder=None):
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
                paths = {}
                for name in contracts:
                    p = folder / (name + ".parquet")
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
                sql("begin")
                sql("delete from quarantine where day=?", [day])
                for name, path in paths.items():
                    stage(c, name, path, day)
                count = sql("select count(*) from payments").fetchone()[0]
                if not count:
                    raise ValueError("empty payments")
                if count < n * 0.9:
                    raise ValueError("volume drop")
                if sql(
                    """select 1 from payments left join accounts using(account_id) left join merchants using(merchant_id)
                left join reference using(channel,currency) where city is null or merchant_name is null or scale_digits is distinct from 2 limit 1"""
                ).fetchone():
                    raise ValueError("broken reference")
                if scenario == "partial":
                    raise RuntimeError("interrupted after silver")
                if scenario == "watermark":
                    cutoff = sql("select max(event_at) from payments").fetchone()[0]
                    if (
                        sql(
                            "select count(*) from payments where event_at>?", [cutoff]
                        ).fetchone()[0]
                        != count
                    ):
                        raise ValueError("watermark omitted rows")
                sql(
                    (BASE / "reconciliation/check.sql").read_text(),
                    {"sla": int(os.getenv("SLA_HOURS", "48"))},
                )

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

                def save(table, query, history=False):
                    q = f"select date '{day}' business_date,'{batch}' run_id,* from ({query})"
                    sql(f"create table if not exists {table} as {q} limit 0")
                    if not history:
                        sql(f"delete from {table} where business_date=?", [day])
                    sql(f"insert into {table} {q}")

                for src in contracts:
                    save("silver_" + src, "select * from " + src)
                save("exceptions", "select * from issues", True)
                save("fact", "select * from matched")
                save(
                    "merchant_daily",
                    "select merchant_id,count(*) orders,sum(sen) gross from payments group by 1",
                )
                save(
                    "reports",
                    """select count(expected) transactions,sum(expected) gross,sum(payouts) settlements,
                sum(actual)-sum(coalesce(expected,0)) net,sum(abs(actual-coalesce(expected,0))) discrepancy,
                countif(payouts=0 and expected is not null) missing,countif(payouts>1) duplicates,
                (select count(*) from issues) problems,
                (select count(distinct id) from issues where id in (select id from payments)) affected,
                (select count(*) from quarantine where day=date '"""
                    + day
                    + """') rejected,
                max(event_at) latest from matched""",
                    True,
                )
                sql(
                    """create or replace view dim_account as with changes as (
                select * from silver_accounts qualify lag(city||alias) over(partition by account_id order by business_date) is distinct from city||alias)
                select *,lead(business_date) over(partition by account_id order by business_date) valid_until from changes"""
                )
                result = sql("select * from reports where run_id=?", [batch]).fetchone()
                finish("REVIEW" if result[9] or result[11] else "OK")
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


def main(action, day=DAY):
    if action == "demo":
        prepare(day, 10000, True)
        return run(day, "demo", n=10000)
    n = int(os.getenv("ROWS", "100000"))
    if action == "generate":
        return prepare(day, n)
    if action == "simulate-incident":
        return simulate(day, os.getenv("INCIDENT", "amount"), n)
    if action == "recover" and os.getenv("BATCH"):
        with duckdb.connect(str(ROOT / "bank.db"), read_only=True) as c:
            day, expected = c.execute(
                "select day,expected_rows from audit where batch=?",
                [os.environ["BATCH"]],
            ).fetchone()
            day = str(day)
        if expected != int((inbox(day) / "count").read_text()):
            raise ValueError("restore original input size first")
    if action == "recover" and (inbox(day) / "corrected.parquet").exists():
        import shutil

        shutil.copyfile(
            inbox(day) / "corrected.parquet", inbox(day) / "settlements.parquet"
        )
    return run(day, action, n=int((inbox(day) / "count").read_text()))


if __name__ == "__main__":
    print(main(sys.argv[1]))
