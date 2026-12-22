"""Derive affected keys before each snapshot is replaced."""

from data_quality.contracts import contracts
from ingestion.refund_delta import apply_changes
from ingestion import transaction_delta, deferred
from .state import initialize

# Inputs used by the matching rules. Exclude unrelated account/dimension changes.
INPUTS = {
    "payments": "id,sen,status,event_at,needs_refund,refund_due_sen",
    "gateway": "id,sen,status",
    "ledger": "id,leg,signed_sen",
    "merchant_sales": "id,sen",
    "settlements": "id,reference_id,sen,settled_at",
}


def replace(db, table, query, day, batch):
    db.execute(f"delete from {table} where business_date=?", [day])
    db.execute(f"insert into {table} select ?,?,* from ({query})", [day, batch])


def snapshot_diff(db, day, table, src, columns, key):
    # Silver has already collapsed exact duplicates. EXCEPT compares exact typed
    # values, with no row-order dependency and no probabilistic hash comparisons.
    target = "changed_refs" if key == "reference_id" else "dirty"
    projection = key if target == "changed_refs" else "?,id"
    db.execute(
        f"""
        insert into {target}
        with old_rows as (select {columns} from {table} where business_date=?),
             new_rows as (select {columns} from {src})
        select {projection} from (
            (select * from old_rows except select * from new_rows)
            union all
            (select * from new_rows except select * from old_rows)
        )
    """,
        [day] if target == "changed_refs" else [day, day],
    )


def publish_sources(db, day, batch, refund_only, delta, transaction_paths):
    initialize(db)
    deferred.initialize(db)
    db.execute(
        """
        create table if not exists transaction_changes(
            business_date date,run_id varchar,source varchar,record_key varchar,
            version bigint,operation varchar,payload varchar,outcome varchar
        );
        create table if not exists snapshot_controls as
            select day business_date,batch run_id,expected_rows from audit
            where state in ('OK','REVIEW') and action not in
                ('transaction-delta','refund-delta','refunds','refund_refresh')
            qualify row_number() over(partition by day order by started desc)=1
    """
    )
    db.execute(
        """create table if not exists merchant_daily(
        business_date date,run_id varchar,merchant_id bigint,orders bigint,gross hugeint)"""
    )
    # Before row-level writes, all payments on a date shared a single run ID.
    db.execute(
        """create table if not exists payment_revisions as
                  select distinct business_date,run_id from silver_payments"""
    )
    if transaction_paths:
        db.execute(
            """update audit set expected_rows=coalesce(
            (select expected_rows from snapshot_controls where business_date=?),0)
            where batch=?""",
            [day, batch],
        )
        transaction_delta.apply(db, day, batch, transaction_paths, INPUTS)
    elif delta:
        apply_changes(db, day, batch)
        db.execute(
            "insert into changed_refs select reference_id from decisions where outcome='APPLIED'"
        )
    else:
        table = "silver_refund_only" if refund_only else "silver_refunds"
        snapshot_diff(
            db, day, table, "refunds", "id,reference_id,sen,kind", "reference_id"
        )
        replace(db, table, "select * from refunds", day, batch)
    if not refund_only and not transaction_paths:
        for src in deferred.PARENTS:
            db.execute(f"delete from pending_{src} where business_date=?", [day])
        db.execute("delete from snapshot_controls where business_date=?", [day])
        db.execute(
            """insert into snapshot_controls select day,batch,expected_rows
                      from audit where batch=?""",
            [batch],
        )
        db.execute("delete from payment_revisions where business_date=?", [day])
        db.execute("insert into payment_revisions values (?,?)", [day, batch])
        db.execute(
            "insert into input_latest select ?,max(event_at) from payments", [day]
        )
        for src, columns in INPUTS.items():
            snapshot_diff(db, day, "silver_" + src, src, columns, "id")
        # Only changes in payment membership can shift an unchanged reference.
        db.execute(
            """
            create temp table owners_changed as
            select id from (
                select id from silver_payments where business_date=?
                union all select id from payments
            ) group by id having count(*)=1
        """,
            [day],
        )
        for src in contracts:
            if src != "refunds":
                replace(db, "silver_" + src, "select * from " + src, day, batch)
        replace(
            db,
            "merchant_daily",
            "select merchant_id,count(*),sum(sen) from payments group by 1",
            day,
            batch,
        )
    if not refund_only:
        db.execute(
            "insert into changed_refs select reference_id from deliveries semi join owners_changed using(id)"
        )
        if db.sql(
            """
            select 1 from silver_payments semi join owners_changed using(id)
            group by id having count(*)>1 limit 1
        """
        ).fetchone():
            raise ValueError("ambiguous payment id across business dates")
    if db.sql(
        """
        select 1 from deliveries semi join changed_refs using(reference_id)
        group by reference_id having count(distinct (id,sen,kind))>1 limit 1
    """
    ).fetchone():
        raise ValueError("conflicting refund reference across business dates")
