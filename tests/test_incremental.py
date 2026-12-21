"""Check actual transaction scope, financial outputs and point-in-time evidence."""

import duckdb
import pytest
import pipeline as p

DAY = "2026-06-01"
NEXT = "2026-06-02"
TX = DAY + "-0000202"


@pytest.fixture(autouse=True)
def isolate(tmp_path, monkeypatch):
    monkeypatch.setattr(p, "ROOT", tmp_path)
    monkeypatch.setenv("STORE", "file")
    monkeypatch.setenv("SLA_HOURS", "48")
    monkeypatch.delenv("BATCH", raising=False)


def query(statement, *args):
    with duckdb.connect(str(p.ROOT / "bank.db"), read_only=True) as db:
        return db.execute(statement, args).fetchall()


def edit(source, statement, day=DAY):
    path = p.inbox(day) / f"{source}.parquet"
    with duckdb.connect() as db:
        db.read_parquet(str(path)).create("src")
        db.execute(statement)
        db.table("src").write_parquet(str(path))


def patch(amount, version=1):
    folder = p.refund_inbox(NEXT)
    folder.mkdir(exist_ok=True, parents=True)
    with duckdb.connect() as db:
        db.sql(
            f"""select '{TX}' id,'extra' reference_id,{amount} sen,
                      'REFUND' kind,{version} as version"""
        ).write_parquet(str(folder / "changes.parquet"))
    return p.main("refund-delta", NEXT)


def work(run):
    return query(
        "select checked,upserts,removed from reconciliation_runs where run_id=?", run[1]
    )


def test_delta_reconciles_only_one_owner_and_skips_replay():
    p.prepare(DAY, 1000)
    original = p.main("pipeline", DAY)
    p.prepare(NEXT, 500)
    delivery = p.main("pipeline", NEXT)
    changed = patch(1)
    assert work(original) == [(1000, 1000, 0)]
    assert work(changed) == [(0, 0, 0)]
    assert (
        query(
            """select checked,upserts,removed from reconciliation_runs
        join refund_refreshes using(run_id) where trigger_batch=?""",
            changed[1],
        )
        == [(1, 1, 0)]
    )
    assert query("select count(*) from fact where run_id=?", original[1]) == [(999,)]
    assert query("select count(*) from fact where run_id=?", delivery[1]) == [(500,)]
    assert query("select category,difference_sen from exceptions") == [
        ("double refund", 1)
    ]
    before = query("select * from fact order by id")
    assert work(patch(1)) == [(0, 0, 0)]
    assert query("select * from fact order by id") == before
    assert query("select count(*) from refund_refreshes") == [(1,)]


def test_two_failed_rules_count_one_payment_and_preserve_prior_issue():
    p.prepare(DAY, 500)
    edit("settlements", "delete from src where id like '%0000001'")
    first = p.main("pipeline", DAY)
    edit("gateway", f"update src set status='FAILED' where id='{TX}'")
    edit("ledger", f"update src set signed_sen=leg*3 where id='{TX}'")
    second = p.main("pipeline", DAY)
    assert work(second) == [(1, 1, 0)]
    assert second[9:11] == (3, 2)
    assert query(
        "select count(*) from exceptions where run_id=? and category='missing settlement'",
        second[1],
    ) == [(0,)]
    replay = p.main("pipeline", DAY)
    assert replay[2:] == second[2:]
    assert work(replay) == [(0, 0, 0)]
    p.prepare(DAY, 500)
    fixed = p.main("recover", DAY)
    assert fixed[5:12] == (0,) * 7
    assert work(fixed) == [(2, 2, 0)]
    for run, count in [(first, 1), (second, 3), (replay, 3), (fixed, 0)]:
        assert query(
            "select count(*) from report_exceptions where run_id=?", run[1]
        ) == [(count,)]
        assert query(
            "select count(*) from report_refund_history where run_id=? and id=?",
            run[1],
            TX,
        ) == [(2,)]


def test_orphan_removal_and_latest_event():
    p.prepare(DAY, 500)
    first = p.main("pipeline", DAY)
    edit("gateway", "insert into src values ('external',200,'SUCCESS')")
    added = p.main("pipeline", DAY)
    assert work(added) == [(1, 1, 0)]
    assert added[9:11] == (1, 0)
    edit("gateway", "delete from src where id='external'")
    assert work(p.main("pipeline", DAY)) == [(1, 0, 1)]
    assert query("select count(*) from fact where id='external'") == [(0,)]
    edit(
        "payments",
        "update src set event_at=event_at-interval 10 second where id like '%0000500'",
    )
    result = p.main("pipeline", DAY)
    assert work(result) == [(1, 1, 0)]
    assert result[12] < first[12]


def test_sla_change_rechecks_only_crossing_transactions(monkeypatch):
    p.prepare(DAY, 500)
    edit(
        "settlements",
        "update src set settled_at=settled_at+interval 15 hour where id like '%0000001'",
    )
    p.main("pipeline", DAY)
    monkeypatch.setenv("SLA_HOURS", "36")
    changed = p.main("pipeline", DAY)
    assert work(changed) == [(1, 1, 0)]
    assert changed[9] == 1
    monkeypatch.setenv("SLA_HOURS", "48")
    assert work(p.main("pipeline", DAY)) == [(1, 1, 0)]


def assert_full_match(day):
    """Rebuild from all Silver rows, ignoring cached allocations and prior totals."""
    with duckdb.connect(str(p.ROOT / "bank.db"), read_only=True) as db:
        run_id = db.execute(
            """
            select run_id from reconciliation_runs where business_date=?
            order by revision desc limit 1""",
            [day],
        ).fetchone()[0]
        for source in (
            "payments",
            "gateway",
            "ledger",
            "merchant_sales",
            "settlements",
        ):
            db.execute(
                f"create temp table {source} as select * exclude(run_id,business_date) from silver_{source} where business_date=?",
                [day],
            )
        db.execute(
            """
            create temp table refunds as
            with all_rows as (
                select * from silver_refunds union all select * from silver_refund_only
            ), first_delivery as (
                select id,reference_id,sen,kind,min(business_date) delivered
                from all_rows group by all
            )
            select r.* exclude(delivered) from first_delivery r left join silver_payments p
            on p.id=r.id and p.business_date<=r.delivered
            where coalesce(p.business_date,r.delivered)=?""",
            [day],
        )
        db.execute((p.BASE / "reconciliation/check.sql").read_text(), {"sla": 48})
        assert (
            db.sql("from matched order by id").fetchall()
            == db.execute(
                "select * exclude(business_date,run_id) from fact where business_date=? order by id",
                [day],
            ).fetchall()
        )
        assert (
            db.sql(
                "select * exclude(detected_at) from issues order by id,category"
            ).fetchall()
            == db.execute(
                """select * exclude(business_date,run_id,detected_at) from report_exceptions
               where run_id=? order by id,category""",
                [run_id],
            ).fetchall()
        )
        assert (
            db.sql("select * from refunds order by reference_id").fetchall()
            == db.execute(
                """select id,reference_id,sen,kind from report_refund_history
               where run_id=? order by reference_id""",
                [run_id],
            ).fetchall()
        )
        totals = db.execute(
            """
            select count(expected),coalesce(sum(expected),0),coalesce(sum(payouts),0),
                   coalesce(sum(actual-coalesce(expected,0)),0),
                   coalesce(sum(abs(actual-coalesce(expected,0))),0),
                   count(*) filter(where expected is not null and payouts=0),
                   count(*) filter(where payouts>1),
                   (select count(*) from issues),
                   (select count(distinct id) from issues semi join payments using(id)),
                   (select count(*) from quarantine where day=?),max(event_at)
            from matched""",
            [day],
        ).fetchone()
        assert (
            db.execute("select * from reports where run_id=?", [run_id]).fetchone()[2:]
            == totals
        )


def test_full_rebuild_parity_through_replacements_and_backfills():
    # A later file arrives before the payment and is initially an orphan.
    patch(5)
    assert_full_match(NEXT)
    p.prepare(DAY, 500)
    p.main("pipeline", DAY)
    assert_full_match(DAY)
    assert_full_match(NEXT)
    edit(
        "settlements",
        "delete from src where id like '%0000001'; insert into src select * replace('extra' as reference_id) from src where id like '%0000002'",
    )
    edit("ledger", "update src set signed_sen=leg*50 where id like '%0000002'")
    edit("merchant_sales", "update src set sen=1 where id like '%0000003'")
    edit("gateway", "delete from src where id like '%0000004'")
    edit("payments", "update src set sen=null where id like '%0000005'")
    assert work(p.main("pipeline", DAY)) == [(5, 5, 0)]
    assert_full_match(DAY)
    patch(1, 2)
    assert_full_match(DAY)
    assert_full_match(NEXT)
    # Replace the standalone snapshot, withdrawing the only late reference.
    with duckdb.connect() as db:
        db.sql(
            "select 'x' id,'r' reference_id,1 sen,'REFUND' kind where false"
        ).write_parquet(str(p.refund_inbox(NEXT) / "refunds.parquet"))
    p.main("refunds", NEXT)
    assert_full_match(DAY)
    assert_full_match(NEXT)
    p.prepare(DAY, 500)
    fixed = p.main("recover", DAY)
    assert work(fixed) == [(5, 5, 0)]
    assert fixed[5:12] == (0,) * 7
    assert_full_match(DAY)


def test_replay_does_not_call_matcher(monkeypatch):
    from reconciliation import publication

    p.prepare(DAY, 500)
    p.main("pipeline", DAY)

    def unexpected(*args):
        pytest.fail("reconciliation ran for an unchanged snapshot")

    monkeypatch.setattr(publication, "reconcile", unexpected)
    assert work(p.main("recover", DAY)) == [(0, 0, 0)]


def test_rule_change_invalidates_existing_ids(monkeypatch, tmp_path):
    from reconciliation import publication
    import shutil

    p.prepare(DAY, 210)
    p.main("pipeline", DAY)
    rules = tmp_path / "rules"
    shutil.copytree(publication.SQL, rules)
    monkeypatch.setattr(publication, "SQL", rules)
    check = rules / "check.sql"
    check.write_text(
        check.read_text().replace(
            "gateway_status<>bank_status", "gateway_status=bank_status"
        )
    )
    changed = p.main("pipeline", DAY)
    assert work(changed) == [(210, 210, 0)]
    assert changed[9:11] == (210, 210)


def test_upgrade_seeds_current_evidence_and_allocations():
    p.prepare(DAY, 500)
    edit("settlements", "delete from src where id like '%0000001'")
    first = p.main("pipeline", DAY)
    with duckdb.connect(str(p.ROOT / "bank.db")) as db:
        db.execute(
            """drop view report_exceptions; drop view report_refund_history;
                   drop table reconciliation_runs; drop table active_refunds; drop table evidence_windows"""
        )
    patch(1)
    assert query(
        "select checked from reconciliation_runs join refund_refreshes using(run_id)"
    ) == [(1,)]
    assert query("select category from report_exceptions where run_id=?", first[1]) == [
        ("missing settlement",)
    ]
    assert_full_match(DAY)
