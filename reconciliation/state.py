"""Persist current allocations and the validity of sparse per-transaction evidence."""

from data_quality.contracts import contracts, column_type


def initialize(db):
    for src, fields in contracts.items():
        cols = fields.split()
        if src == "payments":
            cols.append("refund_due_sen")
        schema = ",".join(f"{k} {column_type(k)}" for k in cols)
        db.execute(
            f"""create table if not exists silver_{src}
                       (business_date date, run_id varchar, {schema})"""
        )
    db.execute(
        """
        create table if not exists silver_refund_only as
            select * from silver_refunds limit 0;
        create table if not exists report_refunds as
            select business_date,run_id,business_date delivery_date,run_id delivery_run_id,
                   id,reference_id,sen,kind from silver_refunds;
        create table if not exists refund_refreshes (
            run_id varchar,trigger_batch varchar,source_batch varchar
        );
        create temp view deliveries as
            select *,false is_supplement from silver_refunds
            union all select *,true is_supplement from silver_refund_only;
        create temp table dirty(business_date date,id varchar);
        create temp table changed_refs(reference_id varchar);
        create temp table input_latest(business_date date,latest timestamp)
    """
    )
    if db.sql(
        "select 1 from information_schema.tables where table_name='reconciliation_runs'"
    ).fetchone():
        return

    db.execute(
        """
        create table reconciliation_runs(
            business_date date,run_id varchar,revision bigint,sla_hours bigint,
            rules_hash varchar,checked bigint,upserts bigint,removed bigint
        );
        create table evidence_windows(
            business_date date,id varchar,run_id varchar,start_rev bigint,end_rev bigint
        );
        create table active_refunds as
            select * exclude(run_id) from report_refunds limit 0
    """
    )
    if db.sql(
        "select 1 from information_schema.tables where table_name='fact'"
    ).fetchone():
        # A previous release materialized every row at the latest run per date.
        # Keep those reports intact and seed only their current state once.
        db.execute(
            """
            insert into reconciliation_runs
            select r.business_date,r.run_id,0,null,null,null,null,null
            from reports r join audit a on r.run_id=a.batch
            qualify row_number() over(partition by r.business_date order by a.started desc)=1;
            insert into active_refunds
            select rr.* exclude(run_id) from report_refunds rr
            semi join reconciliation_runs using(run_id);
            insert into evidence_windows
            select business_date,id,run_id,0,null from (
                select business_date,id,run_id from exceptions
                union select business_date,id,run_id from report_refunds
            ) e semi join reconciliation_runs using(run_id)
        """
        )


def history_views(db):
    # Physical evidence is append-only. Expand unchanged evidence only on reads.
    for view, table in (
        ("report_exceptions", "exceptions"),
        ("report_refund_history", "report_refunds"),
    ):
        db.execute(
            f"""
            create view if not exists {view} as
            select * from {table}
            union all
            select e.* replace(r.run_id as run_id)
            from reconciliation_runs r join evidence_windows w
              on r.business_date=w.business_date and r.revision>w.start_rev
              and (w.end_rev is null or r.revision<w.end_rev)
            join {table} e on e.run_id=w.run_id and e.id=w.id
        """
        )
