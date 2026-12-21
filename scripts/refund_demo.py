"""Run the month-end example in a dedicated demo environment."""

import pipeline as p
from data_generator.bank import defer_instalment


def demo(refund_only=False):
    first, later = "2026-03-31", "2026-04-01"
    p.prepare(first, 500)
    if refund_only:
        destination = p.refund_inbox(later)
        action = "refunds"
        if (p.ROOT / "bank.db").exists():
            destination.mkdir(exist_ok=True, parents=True)
            with p.duckdb.connect() as db:
                db.read_parquet(str(p.inbox(first) / "refunds.parquet")).limit(
                    0
                ).write_parquet(str(destination / "refunds.parquet"))
    else:
        destination = p.inbox(later)
        action = "pipeline"
        p.prepare(later, 500)
    # Reset the delivery snapshot if the demo has already been run.
    if (p.ROOT / "bank.db").exists():
        p.main(action, later)
    defer_instalment(p.inbox(first), destination, first, refund_only=refund_only)
    before = p.main("pipeline", first)
    after = p.main(action, later)
    with p.duckdb.connect(str(p.ROOT / "bank.db"), read_only=True) as db:
        rows = db.execute(
            """
            select a.action, a.state, count(*) as refund_references,
                   sum(r.sen) as returned_sen, max(r.delivery_date) as latest_delivery
            from report_refund_history r join audit a on a.batch=r.run_id
            where r.id=? and (r.run_id=? or r.run_id in
              (select run_id from refund_refreshes where trigger_batch=?))
            group by a.started,a.action,a.state order by a.started
        """,
            [first + "-0000202", before[1], after[1]],
        ).fetchall()
        print("Latest delivery  Action          State    References  Returned (sen)")
        for action, state, count, amount, latest in rows:
            print(f"{latest}       {action:<15} {state:<8} {count:>10}  {amount:>14}")


if __name__ == "__main__":
    if p.ROOT.name not in {"refund-demo", "refund-only-demo"}:
        raise SystemExit("Use make refund-demo to isolate the generated snapshots.")
    demo(refund_only=p.ROOT.name == "refund-only-demo")
