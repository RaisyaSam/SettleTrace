"""Versioned, atomic updates to individual records with or without a daily snapshot."""

import hashlib
from pathlib import Path

from data_quality.contracts import contracts, column_type
from ingestion.store import archive
from ingestion import deferred

KEYS = {
    "payments": ("id",),
    "settlements": ("reference_id",),
    "gateway": ("id",),
    "ledger": ("id", "leg"),
    "merchant_sales": ("id",),
    "accounts": ("account_id",),
    "merchants": ("merchant_id",),
    "reference": ("channel", "currency"),
}


# Dependents can be inserted, moved or deleted in the same batch as their parents.
DEPENDENTS = {
    "accounts": ("payments",),
    "merchants": ("payments", "merchant_sales"),
    "reference": ("payments",),
}


def collect(db, folder, root, day, replay_batch):
    """Only expose a complete, verified file set for replay."""
    if replay_batch:
        saved = db.execute(
            """select source,path,checksum from files join audit using(batch)
               where batch=? and day=? and action='transaction-delta'""",
            [replay_batch, day],
        ).fetchall()
        if not saved:
            raise ValueError("no archived transaction delta for this batch")
        files = {}
        for src, path, digest in saved:
            if (
                src not in KEYS
                or hashlib.sha256(Path(path).read_bytes()).hexdigest() != digest
            ):
                raise ValueError("archived transaction delta checksum mismatch")
            files[src] = (Path(path), digest)
        return files

    paths = sorted(folder.glob("*.parquet"))
    if not paths or any(path.stem not in KEYS for path in paths):
        raise ValueError("expected transaction delta files for " + ", ".join(KEYS))
    return {path.stem: archive(path, root, f"day={day}/{path.stem}") for path in paths}


def typed_field(name):
    kind = column_type(name)
    text = f"trim({name}::varchar)"
    if kind == "bigint":
        pattern = "-?[0-9]+" if name in ("signed_sen", "leg") else "[0-9]+"
        return f"case when regexp_full_match({text},'{pattern}') then try_cast({name} as bigint) end"
    if kind == "boolean":
        return f"case lower({text}) when 'true' then true when 'false' then false end"
    if kind == "timestamp":
        return f"try_cast({name} as timestamp)"
    return f"nullif({text},'')"


def stage(db, src, path, day):
    raw = db.read_parquet(str(path), hive_partitioning=False)
    db.register("incoming", raw)
    fields = contracts[src].split()
    if src == "payments":
        fields.append("refund_due_sen")
    keys = KEYS[src]
    if set(raw.columns) - set(fields) - {"version", "operation"} or not set(
        (*keys, "version")
    ).issubset(raw.columns):
        raise ValueError("schema drift in " + src + " delta")
    projection = [
        f"{typed_field(k) if k in raw.columns else 'null::'+column_type(k)} as {k}"
        for k in fields
    ]
    op = "trim(operation::varchar)" if "operation" in raw.columns else "'UPSERT'"
    # Reject non-null payload on deletes before any try_cast can erase it.
    supplied = (
        " or ".join(
            f"{k} is not null" for k in fields if k not in keys and k in raw.columns
        )
        or "false"
    )
    due = "refund_due_sen is not null" if "refund_due_sen" in raw.columns else "false"
    db.execute(
        f"""
        create or replace temp table patch as
        select {','.join(projection)}, {op} as operation,
               case when regexp_full_match(trim(version::varchar),'[0-9]+')
                    then try_cast(version as bigint) end as version,
               ({supplied}) as has_values, {due} as has_due
        from incoming
    """
    )
    valid = [f"{k} is not null" for k in contracts[src].split()]
    if "sen" in fields:
        valid.append("sen>0")
    if src == "payments":
        valid.extend(
            [
                "currency='MYR'",
                "isfinite(event_at)",
                "event_at::date=?",
                "(not has_due or (needs_refund and refund_due_sen between 1 and sen) or (not needs_refund and refund_due_sen=0))",
            ]
        )
    if src == "settlements":
        valid.append("isfinite(settled_at)")
    key_checks = [f"{k} is not null" for k in keys]
    if src == "reference":
        key_checks.append("currency='MYR'")
        valid.append("scale_digits=2")
    if src == "ledger":
        key_checks.append("leg in (-1,1)")
    if db.execute(
        f"""
        select 1 from patch where (
          version>0 and {' and '.join(key_checks)}
          and ((operation='UPSERT' and {' and '.join(valid)})
               or (operation='DELETE' and not has_values))
        ) is not true limit 1
    """,
        [day] if src == "payments" else [],
    ).fetchone():
        raise ValueError("invalid " + src + " change")
    if src == "payments":
        db.execute(
            """update patch set refund_due_sen=if(needs_refund,sen,0)
                      where operation='UPSERT' and refund_due_sen is null"""
        )
    # Serialize typed columns in contract order, independent of Parquet column order.
    key = {
        "ledger": "id||':'||leg::varchar",
        "reference": "to_json([channel,currency])::varchar",
    }.get(src, keys[0] + "::varchar")
    packed = ",".join(f"{k}:={k}" for k in fields)
    db.execute(
        f"""
        create or replace temp table candidates as
        select distinct {','.join(fields)},operation,version,{key} as record_key,
               to_json(struct_pack({packed}))::varchar as payload
        from patch
    """
    )
    if not db.sql("select 1 from candidates limit 1").fetchone():
        raise ValueError("empty " + src + " change file")
    if db.sql(
        "select 1 from candidates group by record_key having count(*)>1 limit 1"
    ).fetchone():
        raise ValueError("ambiguous " + src + " change")
    return fields


def decide(db, day, batch, src):
    db.execute(
        """
        create or replace temp table history as
        select * from transaction_changes semi join candidates using(record_key)
        where business_date=? and source=? and outcome in ('APPLIED','PENDING')
    """,
        [day, src],
    )
    if db.sql(
        """
        select 1 from candidates c join history h using(record_key,version)
        where c.operation<>h.operation or c.payload<>h.payload limit 1
    """
    ).fetchone():
        raise ValueError("conflicting " + src + " version")
    db.execute(
        """
        create or replace temp table decisions as
        select c.*,case when version<latest then 'STALE'
                        when version=latest then 'REPLAY' else 'APPLIED' end as outcome
        from candidates c left join (
            select record_key,max(version) latest from history group by record_key
        ) h using(record_key)
    """
    )
    db.execute(
        """
        insert into transaction_changes
        select ?,?,?,record_key,version,operation,payload,outcome from decisions
    """,
        [day, batch, src],
    )


def merge(db, day, batch, src, fields, matching):
    cols = ",".join(fields)
    keys = ",".join(KEYS[src])
    db.execute(
        f"""
        create or replace temp table prior_rows as
        select {cols} from silver_{src}
        semi join (select * from decisions where outcome='APPLIED') d using({keys})
        where business_date=?
    """,
        [day],
    )
    db.execute(
        f"""
        create or replace temp table replacements as
          select {cols} from decisions where outcome='APPLIED' and operation='UPSERT';
        create or replace temp table withdrawn as
          select * from prior_rows except select * from replacements;
        create or replace temp table added as
          select * from replacements except select * from prior_rows
    """
    )
    if not db.sql(
        "select 1 from withdrawn union all select 1 from added limit 1"
    ).fetchone():
        return False
    if src in DEPENDENTS:
        db.execute(
            f"""create temp table touched_{src} as
                select {keys} from added union select {keys} from withdrawn"""
        )
        # Renames retain the key. Only actual removals can strand existing rows.
        db.execute(
            f"""create temp table removed_{src} as
                       select {keys} from withdrawn except select {keys} from added"""
        )
    else:
        # A settlement correction can move a reference from one payment to another.
        db.execute(
            f"""
            insert into dirty select ?,id from (
               (select {matching} from withdrawn except select {matching} from added)
               union all
               (select {matching} from added except select {matching} from withdrawn)
            )
        """,
            [day],
        )
    predicate = " and ".join(f"s.{k}=w.{k}" for k in KEYS[src])
    db.execute(
        f"delete from silver_{src} s using withdrawn w where s.business_date=? and {predicate}",
        [day],
    )
    if src in deferred.PARENTS:
        db.execute(
            f"""insert into silver_{src}
            select ?,coalesce(r.original_batch,?),a.* from added a
            left join (select id,original_batch from deferred_releases
                       where run_id=? and source=?) r using(id)""",
            [day, batch, batch, src],
        )
    else:
        db.execute(f"insert into silver_{src} select ?,?,* from added", [day, batch])
    if src == "payments":
        payment_updates(db, day, batch)
    return True


def validate_links(db, day, batch, changed):
    """Validate new child rows and deleted parent keys against the final batch."""
    for parent, children in DEPENDENTS.items():
        keys = ",".join(KEYS[parent])
        scale = "and scale_digits=2" if parent == "reference" else ""
        for child in children:
            if (
                child in changed
                and db.execute(
                    f"""
                select 1 from silver_{child} c anti join
                    (select {keys} from silver_{parent} where business_date=? {scale}) p
                    using({keys})
                where c.business_date=? and c.run_id=? limit 1
            """,
                    [day, day, batch],
                ).fetchone()
            ):
                raise ValueError(f"broken reference in {child} delta to {parent}")
            if (
                parent in changed
                and db.execute(
                    f"""
                select 1 from silver_{child} semi join removed_{parent} using({keys})
                where business_date=? limit 1
            """,
                    [day],
                ).fetchone()
            ):
                raise ValueError(f"cannot delete {parent} key still used by {child}")


def payment_updates(db, day, batch):
    db.execute(
        """
        create or replace temp table owners_changed as
          (select id from withdrawn except select id from added)
          union all (select id from added except select id from withdrawn);
        create temp table changed_merchants as
          select merchant_id from withdrawn union select merchant_id from added
    """
    )
    db.execute(
        """create temp table merchant_totals as
            select merchant_id,sum(orders) orders,sum(gross) gross from (
                select merchant_id,orders,gross from merchant_daily
                semi join changed_merchants using(merchant_id) where business_date=?
                union all select merchant_id,-1,-sen from withdrawn
                union all select merchant_id,1,sen from added
            ) group by merchant_id""",
        [day],
    )
    db.execute(
        """delete from merchant_daily where business_date=?
                  and merchant_id in (select merchant_id from changed_merchants)""",
        [day],
    )
    db.execute(
        """insert into merchant_daily select ?,?,* from merchant_totals
                  where orders>0""",
        [day, batch],
    )

    # The last material payment revision already has exact volume and freshness.
    previous = db.execute(
        "select run_id from payment_revisions where business_date=?", [day]
    ).fetchone()
    count, latest = (0, None)
    if previous:
        count, latest = db.execute(
            "select transactions,latest from reports where run_id=?", previous
        ).fetchone()
    removed, old_max = db.sql("select count(*),max(event_at) from withdrawn").fetchone()
    inserted, new_max = db.sql("select count(*),max(event_at) from added").fetchone()
    count += inserted - removed
    if not count:
        latest = None
    elif new_max is not None and (latest is None or new_max >= latest):
        latest = new_max
    elif old_max is not None and old_max == latest:
        # A retraction of the maximum requires a new maximum on just this date.
        latest = db.execute(
            "select max(event_at) from silver_payments where business_date=?", [day]
        ).fetchone()[0]
    db.execute("delete from payment_revisions where business_date=?", [day])
    db.execute("insert into payment_revisions values (?,?)", [day, batch])
    expected = db.execute(
        "select expected_rows from audit where batch=?", [batch]
    ).fetchone()[0]
    if expected and (not count or count * 10 < expected * 9):
        raise ValueError("volume drop after payments delta")
    db.execute("insert into input_latest values (?,?)", [day, latest])


def apply(db, day, batch, paths, inputs):
    db.execute("create temp table owners_changed(id varchar)")
    snapshot = db.execute(
        "select 1 from snapshot_controls where business_date=?", [day]
    ).fetchone()
    changed = set()
    # Resolve all master data first, regardless of file order in a replayed manifest.
    for src in (*DEPENDENTS, "gateway", "settlements", "ledger", *deferred.PARENTS):
        supplied = src in paths
        if supplied:
            fields = stage(db, src, paths[src], day)
            decide(db, day, batch, src)
        if (
            not snapshot
            and src in deferred.PARENTS
            and (supplied or changed.intersection(deferred.PARENTS[src]))
        ):
            fields = deferred.prepare(db, day, batch, src, supplied, changed)
        elif not supplied:
            continue
        if merge(db, day, batch, src, fields, inputs.get(src)):
            changed.add(src)
    validate_links(db, day, batch, changed)
