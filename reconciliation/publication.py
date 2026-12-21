"""Publish the input day and any changed payment reports in the writer transaction."""

import time
import uuid
from pathlib import Path

from data_quality.contracts import contracts

SQL = Path(__file__).parent


def save(db, table, query, day, batch, *, history=False):
    snapshot = f"select ?::date business_date, ?::varchar run_id,* from ({query})"
    db.execute(
        f"create table if not exists {table} as {snapshot} limit 0", [day, batch]
    )
    if not history:
        db.execute(f"delete from {table} where business_date=?", [day])
    db.execute(f"insert into {table} {snapshot}", [day, batch])


def publish_sources(db, day, batch):
    # Seed lineage for reports active at upgrade before replacing any delivery.
    db.execute(
        """
        create table if not exists silver_refunds as
            select null::date business_date,null::varchar run_id,* from refunds limit 0;
        create table if not exists report_refunds as
            select business_date,run_id,business_date delivery_date,run_id delivery_run_id,
                   id,reference_id,sen,kind from silver_refunds;
        create table if not exists refund_refreshes (
            run_id varchar,trigger_batch varchar,source_batch varchar
        )
    """
    )
    for src in contracts:
        save(db, "silver_" + src, "select * from " + src, day, batch)
    save(
        db,
        "merchant_daily",
        "select merchant_id,count(*) orders,sum(sen) gross from payments group by 1",
        day,
        batch,
    )
    if db.sql(
        """
        select 1 from silver_payments group by id having count(*)>1 limit 1
    """
    ).fetchone():
        raise ValueError("ambiguous payment id across business dates")
    if db.sql(
        """
        select 1 from silver_refunds group by reference_id
        having count(distinct (id,sen,kind))>1 limit 1
    """
    ).fetchone():
        raise ValueError("conflicting refund reference across business dates")
    db.execute((SQL / "refunds.sql").read_text())


def report(db, day, batch, sla):
    db.execute(
        """
        create or replace temp table refunds as
        select id,reference_id,sen,kind from allocations where business_date=?
    """,
        [day],
    )
    db.execute((SQL / "check.sql").read_text(), {"sla": sla})
    save(db, "exceptions", "select * from issues", day, batch, history=True)
    save(db, "fact", "select * from matched", day, batch)
    db.execute(
        """
        insert into report_refunds
        select business_date,?,delivery_date,delivery_run_id,id,reference_id,sen,kind
        from allocations where business_date=?
    """,
        [batch, day],
    )
    db.execute(
        "create or replace temp table rejects as select count(*) n from quarantine where day=?",
        [day],
    )
    save(
        db,
        "reports",
        """select count(expected) transactions,sum(expected) gross,sum(payouts) settlements,
            sum(actual)-sum(coalesce(expected,0)) net,sum(abs(actual-coalesce(expected,0))) discrepancy,
            countif(payouts=0 and expected is not null) missing,countif(payouts>1) duplicates,
            (select count(*) from issues) problems,
            (select count(distinct id) from issues where id in (select id from payments)) affected,
            (select n from rejects) rejected,max(event_at) latest from matched""",
        day,
        batch,
        history=True,
    )
    return db.execute("select * from reports where run_id=?", [batch]).fetchone()


def publish(db, day, batch, sla):
    publish_sources(db, day, batch)
    result = report(db, day, batch, sla)
    # Reuse the owner's committed source snapshot, never its mutable inbox.
    changed = db.execute(
        """
        select distinct p.business_date,p.run_id,a.expected_rows
        from changed_dates join silver_payments p using(business_date)
        join audit a on p.run_id=a.batch where p.business_date<>?
        order by p.business_date
    """,
        [day],
    ).fetchall()
    for owner, source, expected_rows in changed:
        started = time.monotonic()
        run_id = uuid.uuid4().hex
        for src in contracts:
            if src != "refunds":
                db.execute(
                    f"""create or replace temp table {src} as
                    select * exclude(business_date,run_id) from silver_{src}
                    where business_date=?""",
                    [owner],
                )
        refreshed = report(db, owner, run_id, sla)
        state = "REVIEW" if refreshed[9] or refreshed[11] else "OK"
        db.execute(
            """
            insert into audit values (?,?,'refund_refresh','',now(),?,?,'',?)
        """,
            [run_id, owner, time.monotonic() - started, state, expected_rows],
        )
        db.execute(
            "insert into refund_refreshes values (?,?,?)", [run_id, batch, source]
        )
    return result
