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


def stage(c, name, path, day):
    raw = c.read_parquet(str(path), hive_partitioning=False)
    c.register("incoming", raw)
    cols = contracts[name].split()
    if set(cols) - set(raw.columns):
        raise ValueError("schema drift " + name)
    projection = []
    for k in cols:
        typ = (
            "bigint"
            if k in "account_id merchant_id sen signed_sen leg scale_digits".split()
            else (
                "timestamp"
                if k.endswith("_at")
                else "boolean" if k == "needs_refund" else "varchar"
            )
        )
        projection.append(
            f"try_cast({k} as {typ}) as {k}"
            if typ != "varchar"
            else f"nullif(trim({k}),'') as {k}"
        )
    c.execute(
        "create or replace temp table typed as select "
        + ",".join(projection)
        + " from incoming"
    )
    invalid = " or ".join(k + " is null" for k in cols)
    if "sen" in cols:
        invalid += " or sen<=0"
    if name == "payments":
        invalid += f" or currency!='MYR' or event_at::date!=date '{day}'"
    c.execute(
        f"insert into quarantine select ?,?,to_json(t) from typed t where {invalid}",
        [day, name],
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
