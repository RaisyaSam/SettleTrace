"""Hold new child records until their same-day reference keys are available."""

from data_quality.contracts import contracts

PARENTS = {
    "payments": ("accounts", "merchants", "reference"),
    "merchant_sales": ("merchants",),
}


def initialize(db):
    for src in PARENTS:
        db.execute(
            f"""create table if not exists pending_{src} as
            select *,null::varchar reason from silver_{src} limit 0"""
        )
    db.execute(
        """
        create table if not exists pending_counts(
            business_date date,run_id varchar,payments bigint,merchant_sales bigint);
        create table if not exists deferred_releases(
            business_date date,run_id varchar,source varchar,id varchar,original_batch varchar);
        create view if not exists pending_records as
            select business_date,run_id,'payments' as source,id,reason from pending_payments
            union all
            select business_date,run_id,'merchant_sales',id,reason from pending_merchant_sales
    """
    )


def record_counts(db, day, batch):
    db.execute(
        """
        insert into pending_counts
        select ?,?,count(*) filter(where source='payments'),count(*) filter(where source='merchant_sales')
        from pending_records where business_date=?
    """,
        [day, batch, day],
    )


def report_state(db, report):
    pending = db.execute(
        "select payments+merchant_sales from pending_counts where run_id=?", [report[1]]
    ).fetchone()[0]
    return "REVIEW" if report[9] or report[11] or pending else "OK"


def prepare(db, day, batch, src, supplied, changed):
    """Combine this patch with just the waiting keys touched by parent changes."""
    fields = contracts[src].split()
    if src == "payments":
        fields.append("refund_due_sen")
    cols = ",".join(fields)
    if not supplied:
        db.execute(
            f"""create or replace temp table decisions as
            select {cols},null::varchar operation,null::varchar outcome
            from silver_{src} limit 0"""
        )

    # A newer delete or replacement supersedes the queued value. Old retries do not.
    db.execute(
        f"""delete from pending_{src} q using decisions d
        where q.business_date=? and q.id=d.id and d.outcome='APPLIED'""",
        [day],
    )
    affected = {
        "accounts": "account_id in (select account_id from touched_accounts)",
        "merchants": "merchant_id in (select merchant_id from touched_merchants)",
        "reference": "(channel,currency) in (select channel,currency from touched_reference)",
    }
    conditions = [affected[parent] for parent in PARENTS[src] if parent in changed]
    if conditions:
        db.execute(
            f"""create or replace temp table retry_rows as
            select run_id,{cols} from pending_{src}
            where business_date=? and ({" or ".join(conditions)})""",
            [day],
        )
        db.execute(
            f"""delete from pending_{src} where business_date=?
                      and id in (select id from retry_rows)""",
            [day],
        )
    else:
        db.execute(
            f"""create or replace temp table retry_rows as
            select run_id,{cols} from pending_{src} limit 0"""
        )

    joins = ["left join silver_merchants m using(business_date,merchant_id)"]
    missing = ["if(m.merchant_id is null,'merchants',null)"]
    if src == "payments":
        joins.extend(
            [
                "left join silver_accounts a using(business_date,account_id)",
                "left join silver_reference r using(business_date,channel,currency)",
            ]
        )
        missing.extend(
            [
                "if(a.account_id is null,'accounts',null)",
                "if(r.scale_digits is distinct from 2,'reference',null)",
            ]
        )
    db.execute(
        f"""
        create or replace temp table evaluated as
        select c.*,concat_ws(',',{','.join(missing)}) reason from (
            select ?::date business_date,? as run_id,{cols} from decisions
            where operation='UPSERT' and outcome='APPLIED'
            union all select ?::date,* from retry_rows
        ) c {' '.join(joins)}
    """,
        [day, batch, day],
    )
    # A previously published child must remain valid throughout a correction.
    if db.execute(
        f"""select 1 from evaluated e semi join silver_{src}
          using(business_date,id) where e.reason<>'' limit 1"""
    ).fetchone():
        raise ValueError(f"broken reference in {src} delta")
    db.execute(f"insert into pending_{src} select * from evaluated where reason<>''")
    db.execute(
        """update transaction_changes set outcome='PENDING'
        where run_id=? and source=? and outcome='APPLIED' and record_key in (select id from evaluated where reason<>'')""",
        [batch, src],
    )
    db.execute(
        """insert into deferred_releases
                 select business_date,?,?,id,run_id from evaluated
                 where reason='' and run_id<>?""",
        [batch, src, batch],
    )
    db.execute(
        f"""create or replace temp table decisions as
        select {cols}, operation,outcome from decisions where operation='DELETE'
        union all select {cols},'UPSERT','APPLIED' from evaluated where reason=''"""
    )
    return fields
