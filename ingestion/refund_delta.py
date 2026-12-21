"""Versioned patches to the daily or standalone refund delivery for one date."""

from data_quality.contracts import contracts


def stage_changes(db, path):
    raw = db.read_parquet(str(path), hive_partitioning=False)
    # Reject misspelled controls instead of silently defaulting a mutation.
    required = set(contracts["refunds"].split())
    defaults = {"operation": "'UPSERT'", "version": "1", "feed": "'STANDALONE'"}
    if not required <= set(raw.columns) <= required | set(defaults):
        raise ValueError("schema drift refund changes")
    db.register("patch_input", raw)
    extra = "".join(
        f", {value} as {key}"
        for key, value in defaults.items()
        if key not in raw.columns
    )
    db.execute(
        f"""
        create temp table patch as
        with supplied as (select * {extra} from patch_input)
        select distinct nullif(trim(id::varchar),'') id,
               nullif(trim(reference_id::varchar),'') reference_id,
               trim(feed::varchar) feed, trim(operation::varchar) operation,
               case when regexp_full_match(trim(version::varchar),'[0-9]+')
                    then try_cast(version as bigint) end as version,
               case when regexp_full_match(trim(sen::varchar),'[0-9]+')
                    then try_cast(sen as bigint) end sen,
               trim(kind::varchar) kind, sen is null as omitted_amount
        from supplied
    """
    )
    if db.sql(
        """
        select 1 from patch where (
            id is not null and reference_id is not null
            and feed in ('DAILY','STANDALONE') and version > 0
            and ((operation='UPSERT' and sen>0 and kind in ('REFUND','REVERSAL'))
              or (operation='DELETE' and omitted_amount and kind is null))
        ) is not true limit 1
    """
    ).fetchone():
        raise ValueError("invalid refund change")
    if db.sql(
        """
        select 1 from patch group by feed,reference_id having count(*)>1 limit 1
    """
    ).fetchone():
        raise ValueError("ambiguous refund change")
    # Same four-column schema as daily ingestion for a first-ever delivery.
    db.execute(
        "create temp table refunds as select id,reference_id,sen,kind from patch limit 0"
    )


def apply_changes(db, day, batch):
    """Validate the entire patch before updating either feed inside the writer transaction."""
    db.execute(
        """
        create table if not exists refund_changes(
            business_date date, run_id varchar, feed varchar, reference_id varchar,
            id varchar, version bigint, operation varchar, sen bigint, kind varchar,
            outcome varchar
        )
    """
    )
    if (
        db.sql("select 1 from patch where feed='DAILY' limit 1").fetchone()
        and not db.execute(
            "select 1 from silver_payments where business_date=? limit 1", [day]
        ).fetchone()
    ):
        raise ValueError("DAILY refund change requires an existing daily snapshot")

    # Deleted references keep their highest version, even after a full snapshot.
    db.execute(
        """
        create temp table decisions as
        with previous as (
            select feed, reference_id, max(version) as last_version
            from refund_changes semi join patch using(feed,reference_id) where business_date=? group by feed,reference_id
        )
        select p.* exclude(omitted_amount),
               case when p.version < h.last_version then 'STALE'
                    when p.version = h.last_version then 'REPLAY'
                    else 'APPLIED' end outcome
        from patch p left join previous h using(feed,reference_id)
    """,
        [day],
    )
    if db.execute(
        """
        select 1 from patch p join refund_changes h using(feed,reference_id)
        where h.business_date=? and (
            p.id<>h.id or (p.version=h.version and
            (p.operation,p.sen,p.kind) is distinct from (h.operation,h.sen,h.kind))
        ) limit 1
    """,
        [day],
    ).fetchone():
        raise ValueError("conflicting refund change history")

    for feed, table in (
        ("DAILY", "silver_refunds"),
        ("STANDALONE", "silver_refund_only"),
    ):
        if db.execute(
            f"""
            select 1 from decisions d join {table} s using(reference_id)
            where d.feed=? and s.business_date=? and d.id<>s.id limit 1
        """,
            [feed, day],
        ).fetchone():
            raise ValueError("refund change cannot move a reference to another payment")
        db.execute(
            f"""
            delete from {table} s using decisions d
            where s.business_date=? and s.reference_id=d.reference_id
              and d.feed=? and d.outcome='APPLIED'
        """,
            [day, feed],
        )
        db.execute(
            f"""
            insert into {table}
            select ?,?,id,reference_id,sen,kind from decisions
            where feed=? and outcome='APPLIED' and operation='UPSERT'
        """,
            [day, batch, feed],
        )
    db.execute(
        """
        insert into refund_changes
        select ?,?,feed,reference_id,id,version,operation,sen,kind,outcome from decisions
    """,
        [day, batch],
    )
