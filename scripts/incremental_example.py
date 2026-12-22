"""Small, deterministic changes that never generate a daily snapshot."""

import sys
import json
import hashlib
from datetime import date

import duckdb

import pipeline as p


def write_step(day, step, *, controlled=False):
    day = date.fromisoformat(day).isoformat()
    tx = f"'{day}-sample'"
    steps = {
        "payment": {
            "payments": f"{tx} id,1 account_id,7 merchant_id,'FPX' channel,12500 sen,'MYR' currency,'SUCCESS' status,timestamp '{day} 11:00:00' event_at,true needs_refund,500 refund_due_sen",
            "merchant_sales": f"{tx} id,7 merchant_id,12500 sen",
        },
        "complete": {
            "accounts": "1 account_id,'SIM-001' as alias,'Ipoh' city",
            "merchants": "7 merchant_id,'Kedai 7' merchant_name",
            "reference": "'FPX' channel,'MYR' currency,2 scale_digits",
            "settlements": f"{tx} id,'S-001' reference_id,12500 sen,timestamp '{day} 17:00:00' settled_at",
            "gateway": f"{tx} id,12500 sen,'SUCCESS' status",
            "ledger": f"{tx} id,leg,12500*leg signed_sen",
        },
        "refund": {
            "changes": f"{tx} id,'R-{day}' reference_id,500 sen,'REFUND' kind,'DAILY' feed",
        },
        "withdraw": {"payments": f"{tx} id,'DELETE' as operation"},
    }
    folder = p.refund_inbox(day) if step == "refund" else p.transaction_inbox(day)
    folder.mkdir(parents=True, exist_ok=True)
    if controlled and step == "withdraw":
        for src in steps["complete"]:
            path = folder / (src + ".parquet")
            if path.exists():
                path.rename(path.with_suffix(".sent"))
    if step == "complete":
        # Set aside the first bundle so only the six new files are submitted.
        for src in steps["payment"]:
            path = folder / (src + ".parquet")
            if path.exists():
                path.rename(path.with_suffix(".sent"))
    with duckdb.connect() as db:
        for src, fields in steps[step].items():
            suffix = " from (values (-1),(1)) t(leg)" if src == "ledger" else ""
            version = 2 if step == "withdraw" else 1
            db.sql(f"select {fields},{version} as version{suffix}").write_parquet(
                str(folder / (src + ".parquet"))
            )

    if controlled:
        # Producer-side expectations come from the fixture definitions.
        doc = {
            "day": day,
            "sequence": {"payment": 1, "complete": 2, "withdraw": 3, "refund": 1}[step],
            "sources": {
                ("refunds" if src == "changes" else src): {
                    "rows": 2 if src == "ledger" else 1,
                    "sha256": hashlib.sha256(
                        (folder / (src + ".parquet")).read_bytes()
                    ).hexdigest(),
                }
                for src in steps[step]
            },
        }
        if step != "refund":
            doc["expected_payments"] = 0 if step == "withdraw" else 1
        (folder / "manifest.json").write_text(json.dumps(doc, indent=2))


def demo():
    import tempfile

    p.ROOT.parent.mkdir(exist_ok=True, parents=True)
    p.ROOT = p.Path(tempfile.mkdtemp(prefix="incremental-", dir=p.ROOT.parent))
    for step in ("payment", "complete", "refund"):
        write_step(p.DAY, step, controlled=True)
        p.main("refund-delta" if step == "refund" else "transaction-delta")
    p.main("refund-delta")
    with duckdb.connect(str(p.ROOT / "bank.db"), read_only=True) as db:
        results = db.sql(
            """
            select revision, pc.payments+pc.merchant_sales as waiting,
                   checked, transactions, problems, state
            from reports join reconciliation_runs using (run_id)
            join pending_counts pc using (run_id) join audit on batch=run_id
            order by revision
        """
        )
        results.show()
        db.sql(
            """
            select action,seq,is_replay,source,sc.expected_rows,received_rows,
                   expected_sha256=received_sha256 as checksum_ok
            from source_checks sc join delta_manifests using(batch)
            join audit using(batch) order by started,source
        """
        ).show()
    print(f"ST_ENV={p.ROOT.name} STORE=file make dashboard")


if __name__ == "__main__":
    if sys.argv[1] == "demo":
        demo()
    else:
        write_step(p.DAY, sys.argv[1], controlled="--manifest" in sys.argv[2:])
