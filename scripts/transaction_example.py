"""Write one synthetic payment's changes to a dedicated transaction inbox."""

import duckdb

import pipeline as p


def write_changes(day, version, *, correct=False):
    folder = p.transaction_inbox(day)
    folder.mkdir(parents=True, exist_ok=True)
    # Read the original synthetic row for a repeatable before/after demonstration.
    edits = {
        "payments": "event_at+interval 1 second as event_at,'Card' as channel",
        "settlements": "sen+1 as sen",
        "gateway": "'FAILED' as status",
        "ledger": "signed_sen+leg as signed_sen",
    }
    with duckdb.connect() as db:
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
    args = parser.parse_args()
    write_changes(p.DAY, args.version, correct=args.correct)
