"""Publish the input day and any changed payment reports in the writer transaction."""

import time
import uuid
from pathlib import Path

from data_quality.contracts import contracts, column_type
from ingestion.refund_delta import apply_changes

SQL = Path(__file__).parent


def save(db, table, query, day, batch, *, history=False):
    snapshot = f"select ?::date business_date, ?::varchar run_id,* from ({query})"
    db.execute(
        f"create table if not exists {table} as {snapshot} limit 0", [day, batch]
    )
    if not history:
        db.execute(f"delete from {table} where business_date=?", [day])
    db.execute(f"insert into {table} {snapshot}", [day, batch])


def load_committed(db, day):
    """Use the committed daily sources, including an empty schema on a cold start."""
    for src, fields in contracts.items():
        if src == "refunds":
            continue
        cols = fields.split()
        if src == "payments":
            cols.append("refund_due_sen")
        schema = ",".join(f"{k} {column_type(k)}" for k in cols)
        db.execute(
            f"""create table if not exists silver_{src}
                    (business_date date, run_id varchar, {schema})"""
        )
        db.execute(
            f"""create or replace temp table {src} as
                    select * exclude(business_date,run_id) from silver_{src}
                    where business_date=?""",
            [day],
        )


def publish_sources(db, day, batch, refund_only, delta):
    # Seed lineage for reports active at upgrade before replacing any delivery.
    db.execute(
        """
        create table if not exists silver_refunds as
            select null::date business_date,null::varchar run_id,* from refunds limit 0;
        create table if not exists silver_refund_only as
            select * from silver_refunds limit 0;
        create table if not exists report_refunds as
            select business_date,run_id,business_date delivery_date,run_id delivery_run_id,
                   id,reference_id,sen,kind from silver_refunds;
        create table if not exists refund_refreshes (
            run_id varchar,trigger_batch varchar,source_batch varchar
        )
    """
    )
    if refund_only:
        load_committed(db, day)
        if delta:
            apply_changes(db, day, batch)
        else:
            save(db, "silver_refund_only", "select * from refunds", day, batch)
    else:
        for src in contracts:
            save(db, "silver_" + src, "select * from " + src, day, batch)
        save(
            db,
            "merchant_daily",
            "select merchant_id,count(*) orders,sum(sen) gross from payments group by 1",
            day,
            batch,
        )
    db.execute(
        """
        create temp view deliveries as
        select *,false is_supplement from silver_refunds
        union all select *,true is_supplement from silver_refund_only
    """
    )
    if db.sql(
        """
        select 1 from silver_payments group by id having count(*)>1 limit 1
    """
    ).fetchone():
        raise ValueError("ambiguous payment id across business dates")
    if db.sql(
        """
        select 1 from deliveries group by reference_id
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
        """select count(expected) transactions,coalesce(sum(expected),0) gross,coalesce(sum(payouts),0) settlements,
            coalesce(sum(actual-coalesce(expected,0)),0) net,coalesce(sum(abs(actual-coalesce(expected,0))),0) discrepancy,
            count(*) filter (where payouts=0 and expected is not null) missing,
            count(*) filter (where payouts>1) duplicates,
            (select count(*) from issues) problems,
            (select count(distinct id) from issues where id in (select id from payments)) affected,
            (select n from rejects) rejected,max(event_at) latest from matched""",
        day,
        batch,
        history=True,
    )
    return db.execute("select * from reports where run_id=?", [batch]).fetchone()


def publish(db, day, batch, sla, *, refund_only=False, delta=False):
    publish_sources(db, day, batch, refund_only, delta)
    result = report(db, day, batch, sla)
    # Reuse the owner's committed source snapshot, never its mutable inbox.
    changed = db.execute(
        """
        select business_date,a.batch,a.expected_rows
        from changed_dates join audit a on a.day=business_date
        where business_date<>? and a.state in ('OK','REVIEW')
          and a.action<>'refund_refresh'
        qualify row_number() over(partition by business_date
            order by (a.action in ('refunds','refund-delta')),a.started desc)=1
        order by business_date
    """,
        [day],
    ).fetchall()
    for owner, source, expected_rows in changed:
        started = time.monotonic()
        run_id = uuid.uuid4().hex
        load_committed(db, owner)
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
