"""Reconcile affected transaction keys inside the Silver publication transaction."""

import hashlib
import time
import uuid
from pathlib import Path

from ingestion import deferred
from .sources import INPUTS, publish_sources
from .state import history_views

SQL = Path(__file__).parent


def scope(db, day, sla, previous, rules_hash):
    db.execute(
        """create or replace temp table scope as
        select distinct id from dirty where business_date=?""",
        [day],
    )
    if not previous:
        return
    _, _, old_sla, old_hash = previous
    if old_hash is not None and old_hash != rules_hash:
        # A new rule can change every decision, including previously clean IDs.
        db.execute(
            "insert into scope select id from fact where business_date=? except select id from scope",
            [day],
        )
    elif old_sla != sla:
        # For pre-upgrade dates the recorded issue is the source of truth.
        db.execute(
            """
            insert into scope
            select f.id from fact f where f.business_date=? and f.expected is not null
            and f.last_paid is not null and
              (f.last_paid>f.event_at + ? * interval 1 hour) <>
              (exists (select 1 from exceptions e where e.run_id=f.run_id
                       and e.id=f.id and e.category='delayed settlement'))
            except select id from scope
        """,
            [day, sla],
        )


def contributions(db, facts, issues):
    # Count an affected bank payment once, even if several controls fired.
    return db.sql(
        f"""
        select count(expected),sum(expected),sum(payouts),
               sum(actual-coalesce(expected,0)),sum(abs(actual-coalesce(expected,0))),
               count(*) filter(where payouts=0 and expected is not null),
               count(*) filter(where payouts>1),sum(n),
               count(*) filter(where expected is not null and n>0)
        from {facts} left join (select id,count(*) n from {issues} group by id) using(id)
    """
    ).fetchone()


def reconcile(db, day, batch, revision, rules, sla):
    for src in INPUTS:
        db.execute(
            f"""
            create or replace temp table {src} as
            select * exclude(business_date,run_id) from silver_{src}
            semi join scope using(id) where business_date=?
        """,
            [day],
        )
    db.execute(
        """
        create or replace temp table receipts as
        select * from active_refunds semi join scope using(id) where business_date=?
    """,
        [day],
    )
    db.execute(
        """create or replace temp table refunds as
                  select id,reference_id,sen,kind from receipts"""
    )
    db.execute(rules, {"sla": sla})
    db.execute(
        """
        create table if not exists fact as select null::date business_date,
            null::varchar run_id,* from matched limit 0;
        create table if not exists exceptions as select null::date business_date,
            null::varchar run_id,* from issues limit 0
    """
    )
    db.execute(
        """create or replace temp table prior_facts as
        select * from fact semi join scope using(id) where business_date=?""",
        [day],
    )
    db.execute(
        """create or replace temp table prior_issues as
        select * from exceptions semi join prior_facts using(run_id,id)"""
    )
    before = contributions(db, "prior_facts", "prior_issues")
    after = contributions(db, "matched", "issues")
    difference = [(b or 0) - (a or 0) for a, b in zip(before, after)]
    removed = db.sql(
        "select count(*) from prior_facts anti join matched using(id)"
    ).fetchone()[0]
    upserts = db.sql("select count(*) from matched").fetchone()[0]

    db.execute(
        "delete from fact where business_date=? and id in (select id from scope)", [day]
    )
    db.execute("insert into fact select ?,?,* from matched", [day, batch])
    db.execute("insert into exceptions select ?,?,* from issues", [day, batch])
    db.execute(
        """insert into report_refunds
        select business_date,?,delivery_date,delivery_run_id,id,reference_id,sen,kind from receipts""",
        [batch],
    )
    db.execute(
        """update evidence_windows set end_rev=?
        where business_date=? and end_rev is null and id in (select id from scope)""",
        [revision, day],
    )
    db.execute(
        """insert into evidence_windows
        select ?,id,?,?,null from (select id from issues union select id from receipts)""",
        [day, batch, revision],
    )
    return difference, upserts, removed


def report(db, day, batch, sla):
    rules = (SQL / "check.sql").read_text()
    rules_hash = hashlib.sha256(rules.encode()).hexdigest()
    previous = db.execute(
        """
        select run_id,revision,sla_hours,rules_hash from reconciliation_runs
        where business_date=? order by revision desc limit 1
    """,
        [day],
    ).fetchone()
    revision = previous[1] + 1 if previous else 1
    scope(db, day, sla, previous, rules_hash)
    checked = db.sql("select count(*) from scope").fetchone()[0]
    if (
        checked
        or not db.sql(
            "select 1 from information_schema.tables where table_name='fact'"
        ).fetchone()
    ):
        diff, upserts, removed = reconcile(db, day, batch, revision, rules, sla)
    else:
        diff, upserts, removed = [0] * 9, 0, 0

    db.execute(
        """create table if not exists reports(
        business_date date,run_id varchar,transactions bigint,gross hugeint,
        settlements hugeint,net hugeint,discrepancy hugeint,missing bigint,
        duplicates bigint,problems bigint,affected bigint,rejected bigint,latest timestamp)"""
    )
    prior = (
        db.execute("select * from reports where run_id=?", [previous[0]]).fetchone()
        if previous
        else None
    )
    totals = [x + y for x, y in zip(prior[2:11] if prior else [0] * 9, diff)]
    rejected = db.execute(
        "select count(*) from quarantine where day=?", [day]
    ).fetchone()[0]
    incoming = db.execute(
        "select latest from input_latest where business_date=?", [day]
    ).fetchone()
    latest = incoming[0] if incoming else (prior[-1] if prior else None)
    db.execute(
        "insert into reports values (?,?,?,?,?,?,?,?,?,?,?,?,?)",
        [day, batch, *totals, rejected, latest],
    )
    db.execute(
        "insert into reconciliation_runs values (?,?,?,?,?,?,?,?)",
        [day, batch, revision, sla, rules_hash, checked, upserts, removed],
    )
    deferred.record_counts(db, day, batch)
    history_views(db)
    return db.execute("select * from reports where run_id=?", [batch]).fetchone()


def publish(
    db, day, batch, sla, *, refund_only=False, delta=False, transaction_paths=None
):
    publish_sources(db, day, batch, refund_only, delta, transaction_paths)
    db.execute((SQL / "refunds.sql").read_text())
    result = report(db, day, batch, sla)
    # Reuse the owner's committed source snapshot, never its mutable inbox.
    changed = db.execute(
        """
        select business_date,a.batch,a.expected_rows
        from (select distinct business_date from dirty) dates join audit a on a.day=business_date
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
        refreshed = report(db, owner, run_id, sla)
        state = deferred.report_state(db, refreshed)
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
