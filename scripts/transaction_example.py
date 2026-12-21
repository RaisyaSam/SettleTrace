"""Write one synthetic payment's changes to a dedicated transaction inbox."""

import duckdb

import pipeline as p


def write_changes(day, version, *, correct=False, with_reference=False):
    folder = p.transaction_inbox(day)
    folder.mkdir(parents=True, exist_ok=True)
    # Read the original synthetic row for a repeatable before/after demonstration.
    edits = {
        "payments": "event_at+interval 1 second as event_at,'Card' as channel",
        "settlements": "sen+1 as sen",
        "gateway": "'FAILED' as status",
        "ledger": "signed_sen+leg as signed_sen",
    }
    if with_reference:
        edits[
            "payments"
        ] = """event_at+interval 1 second as event_at,
            'DuitNow Online' as channel,501 as account_id,80 as merchant_id"""
        edits["merchant_sales"] = "sen+1 as sen,80 as merchant_id"
    with duckdb.connect() as db:
        if with_reference:
            for name, key, attributes in (
                ("accounts", "501 account_id", "'SIM-501' as alias,'Ipoh' as city"),
                ("merchants", "80 merchant_id", "'Kedai 80' as merchant_name"),
                (
                    "reference",
                    "'DuitNow Online' channel,'MYR' currency",
                    "2 as scale_digits",
                ),
            ):
                payload = "'DELETE' as operation" if correct else attributes
                db.sql(
                    f"select {key},{payload},{int(version)} as version"
                ).write_parquet(str(folder / (name + ".parquet")))
        for name, edit in edits.items():
            db.read_parquet(str(p.inbox(day) / (name + ".parquet"))).create_view(
                "original", replace=True
            )
            replace = "" if correct else f"replace({edit})"
            db.sql(
                f"""select * {replace}, {int(version)} as version from original
                     where id like '%-0000001'"""
            ).write_parquet(str(folder / (name + ".parquet")))


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("version", type=int)
    parser.add_argument("--correct", action="store_true")
    parser.add_argument(
        "--with-reference",
        action="store_true",
        help="Include merchant sales, merchants, accounts and channel reference changes",
    )
    args = parser.parse_args()
    write_changes(
        p.DAY, args.version, correct=args.correct, with_reference=args.with_reference
    )
