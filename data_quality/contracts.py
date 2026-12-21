contracts = {
    "payments": "id account_id merchant_id channel sen currency status event_at needs_refund",
    "accounts": "account_id alias city",
    "merchants": "merchant_id merchant_name",
    "gateway": "id sen status",
    "reference": "channel currency scale_digits",
    "merchant_sales": "id merchant_id sen",
    "settlements": "id reference_id sen settled_at",
    "ledger": "id leg signed_sen",
    "refunds": "id reference_id sen kind",
}


def column_type(k):
    if (
        k
        in "account_id merchant_id sen signed_sen leg scale_digits refund_due_sen".split()
    ):
        return "bigint"
    if k.endswith("_at"):
        return "timestamp"
    return "boolean" if k == "needs_refund" else "varchar"


def stage(c, name, path, day, *, quarantine_source=None):
    raw = c.read_parquet(str(path), hive_partitioning=False)
    c.register("incoming", raw)
    cols = contracts[name].split()
    if set(cols) - set(raw.columns):
        raise ValueError("schema drift " + name)
    projection = []
    for k in cols:
        typ = column_type(k)
        # Do not let a fractional payout round to a matching whole sen.
        if name == "refunds" and k == "sen":
            projection.append(
                "case when regexp_full_match(trim(sen::varchar), '[0-9]+') "
                "then try_cast(sen as bigint) end as sen"
            )
            continue
        projection.append(
            f"try_cast({k} as {typ}) as {k}"
            if typ != "varchar"
            else f"nullif(trim({k}),'') as {k}"
        )
    if name == "payments":
        # Legacy snapshots and null overrides retain the original full-or-zero rule.
        due = "null::bigint"
        if "refund_due_sen" in raw.columns:
            due = "try_cast(refund_due_sen as bigint)"
            if c.sql(
                "select 1 from incoming where refund_due_sen is not null and "
                "(not regexp_full_match(trim(refund_due_sen::varchar), '[0-9]+') "
                "or try_cast(refund_due_sen as bigint) is null) limit 1"
            ).fetchone():
                raise ValueError("invalid refund_due_sen format")
        projection.append(f"{due} as refund_due_sen")
    c.execute(
        "create or replace temp table typed as select "
        + ",".join(projection)
        + " from incoming"
    )
    invalid = " or ".join(k + " is null" for k in cols)
    if "sen" in cols:
        invalid += " or sen<=0"
    if name == "payments":
        if c.sql(
            "select 1 from typed where refund_due_sen is not null and "
            "((needs_refund and refund_due_sen not between 1 and sen) "
            "or (not needs_refund and refund_due_sen<>0)) limit 1"
        ).fetchone():
            raise ValueError("refund_due_sen inconsistent with payment")
        c.execute(
            "update typed set refund_due_sen=if(needs_refund,sen,0) "
            "where refund_due_sen is null"
        )
        invalid += f" or currency!='MYR' or event_at::date!=date '{day}'"
    if name == "refunds":
        invalid += " or kind not in ('REFUND','REVERSAL')"
    c.execute(
        f"insert into quarantine select ?,?,to_json(t) from typed t where {invalid}",
        [day, quarantine_source or name],
    )
    c.execute(
        f"create temp table {name} as select distinct * from typed where not ({invalid})"
    )
    key = {
        "ledger": "id,leg",
        "settlements": "reference_id",
        "refunds": "reference_id",
        "reference": "channel,currency",
    }.get(name, cols[0])
    if c.execute(
        f"select 1 from {name} group by {key} having count(*)>1 limit 1"
    ).fetchone():
        raise ValueError("ambiguous key " + name)
