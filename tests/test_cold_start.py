"""The original warehouse and daily inputs are deliberately absent."""

import duckdb
import pytest

import pipeline as p
from scripts.incremental_example import write_step

DAY = "2026-06-01"
NEXT = "2026-06-02"
LAST = "2026-06-03"
TX = DAY + "-sample"


@pytest.fixture(autouse=True)
def isolate(monkeypatch, tmp_path):
    monkeypatch.setattr(p, "ROOT", tmp_path)
    monkeypatch.setenv("STORE", "file")
    monkeypatch.delenv("BATCH", raising=False)


def rows(statement, *args):
    with duckdb.connect(str(p.ROOT / "bank.db"), read_only=True) as db:
        return db.execute(statement, args).fetchall()


def write(src, sql, day=DAY):
    folder = p.transaction_inbox(day)
    folder.mkdir(exist_ok=True, parents=True)
    with duckdb.connect() as db:
        db.sql(sql).write_parquet(str(folder / (src + ".parquet")))


def step(name):
    write_step(DAY, name)
    return p.main("refund-delta" if name == "refund" else "transaction-delta", DAY)


def apply(day=DAY):
    return p.main("transaction-delta", day)


def test_pending_release_recovery_without_inboxes(monkeypatch):
    initial = step("payment")
    assert initial[2:12] == (0,) * 10
    assert rows("select state,expected_rows from audit") == [("REVIEW", 0)]
    assert rows("select count(*) from silver_payments") == [(0,)]
    assert rows("select source,reason from pending_records order by source") == [
        ("merchant_sales", "merchants"),
        ("payments", "merchants,accounts,reference"),
    ]
    assert apply()[2:] == initial[2:]
    released = step("complete")
    assert rows(
        "select payments,merchant_sales from pending_counts where run_id=?", released[1]
    ) == [(0, 0)]
    assert released[2:5] == (1, 12500, 1)
    assert rows(
        "select category from report_exceptions where run_id=?", released[1]
    ) == [("missing refund",)]
    assert (
        rows("select original_batch,run_id from deferred_releases")
        == [(initial[1], released[1])] * 2
    )
    assert rows("select run_id from silver_payments") == [(initial[1],)]
    assert rows("select run_id from payment_revisions") == [(released[1],)]
    final = step("refund")
    assert final[5:12] == (0,) * 7
    p.transaction_inbox(DAY).rename(p.ROOT / "offline")
    p.refund_inbox(DAY).rename(p.ROOT / "offline-refunds")
    monkeypatch.setenv("BATCH", initial[1])
    assert p.main("recover")[2:] == final[2:]
    assert rows("select checked from reconciliation_runs order by revision") == [
        (0,),
        (0,),
        (1,),
        (1,),
        (0,),
    ]
    assert rows("select count(*) from pending_records") == [(0,)]
    assert not p.inbox(DAY).exists()
    assert p.daily_action(DAY) is None


def test_external_records_first_then_one_payment():
    step("complete")
    assert rows("select category from exceptions") == [("orphan transaction",)]
    step("refund")
    write_step(DAY, "payment")
    result = apply()
    assert result[2:5] == (1, 12500, 1)
    assert result[5:12] == (0,) * 7
    assert rows("select orders,gross from merchant_daily") == [(1, 12500)]
    assert rows("select count(*) from snapshot_controls") == [(0,)]
    assert rows("select count(*) from pending_records") == [(0,)]


def test_final_payment_delete_and_restore():
    step("payment")
    step("complete")
    ready = step("refund")
    deleted = step("withdraw")
    assert deleted[2:4] == (0, 0) and deleted[-1] is None
    assert rows("select count(*) from merchant_daily") == [(0,)]
    assert rows("select run_id from payment_revisions") == [(deleted[1],)]
    assert rows(
        "select category from report_exceptions where run_id=?", deleted[1]
    ) == [("orphan transaction",)]
    assert step("payment")[2:] == deleted[2:]
    write(
        "payments",
        f"""select '{TX}' id,1 account_id,7 merchant_id,'FPX' channel,
        12500 sen,'MYR' currency,'SUCCESS' status,timestamp '{DAY} 11:00:00' event_at,
        true needs_refund,500 refund_due_sen,3 as version""",
    )
    assert apply()[2:] == ready[2:]


def test_pending_newer_value_stale_replay_and_delete():
    write("merchant_sales", "select 'a' id,7 merchant_id,10 sen,1 as version")
    original = apply()
    write("merchant_sales", "select 'a' id,8 merchant_id,15 sen,2 as version")
    newer = apply()
    write("merchants", "select 7 merchant_id,'First' merchant_name,1 as version")
    apply()
    p.main("transaction-delta", DAY, replay_batch=original[1])
    assert rows("select run_id,merchant_id,sen from pending_merchant_sales") == [
        (newer[1], 8, 15)
    ]
    assert rows("select count(*) from silver_merchant_sales") == [(0,)]
    write("merchant_sales", "select 'a' id,3 as version,'DELETE' as operation")
    apply()
    write("merchants", "select 8 merchant_id,'Second' merchant_name,1 as version")
    apply()
    p.main("transaction-delta", DAY, replay_batch=newer[1])
    assert rows("select count(*) from pending_records") == [(0,)]
    assert rows("select count(*) from fact") == [(0,)]


def test_partial_parents_stay_scoped_to_date_and_key():
    step("payment")
    write(
        "merchants",
        "select 7 merchant_id,'Another date' merchant_name,1 as version",
        NEXT,
    )
    apply(NEXT)
    assert rows("select count(*) from pending_records") == [(2,)]
    write("merchants", "select 7 merchant_id,'Today' merchant_name,1 as version")
    partial = apply()
    assert rows("select source,reason from pending_records") == [
        ("payments", "accounts,reference")
    ]
    assert rows(
        "select outcome from transaction_changes where run_id=? and source='payments'",
        partial[1],
    ) == [("REPLAY",)]
    write("accounts", "select 1 account_id,'SIM' as alias,'Ipoh' city,1 as version")
    apply()
    assert rows("select reason from pending_records") == [("reference",)]
    write(
        "reference", "select 'FPX' channel,'MYR' currency,2 scale_digits,1 as version"
    )
    assert apply()[2] == 1
    assert rows("select count(*) from deferred_releases") == [(2,)]


def test_conflicting_pending_and_failed_release_rollback(monkeypatch):
    from reconciliation import publication

    step("payment")
    write("merchant_sales", f"select '{TX}' id,7 merchant_id,1 sen,1 as version")
    with pytest.raises(ValueError, match="conflicting merchant_sales"):
        apply()
    original = publication.report

    def interrupt(*args):
        original(*args)
        raise RuntimeError("after release")

    with monkeypatch.context() as m:
        m.setattr(publication, "report", interrupt)
        with pytest.raises(RuntimeError, match="after release"):
            step("complete")
    assert rows("select count(*) from pending_records") == [(2,)]
    assert rows("select count(*) from deferred_releases") == [(0,)]
    assert rows("select count(*) from silver_accounts") == [(0,)]
    assert rows("select count(*) from reports") == [(1,)]
    batch = rows("select batch from audit where error='after release'")[0][0]
    monkeypatch.setenv("BATCH", batch)
    assert p.main("recover")[2] == 1


def test_invalid_update_and_in_use_delete_remain_atomic():
    step("payment")
    step("complete")
    write(
        "payments",
        f"""select '{TX}' id,2 account_id,7 merchant_id,'FPX' channel,
        12500 sen,'MYR' currency,'SUCCESS' status,timestamp '{DAY} 11:00:00' event_at,
        false needs_refund,2 as version""",
    )
    with pytest.raises(ValueError, match="broken reference"):
        apply()
    p.transaction_inbox(DAY).rename(p.ROOT / "first")
    write("accounts", "select 1 account_id,2 as version,'DELETE' as operation")
    with pytest.raises(ValueError, match="still used"):
        apply()
    assert rows("select account_id from silver_payments") == [(1,)]
    assert rows("select count(*) from pending_records") == [(0,)]


def test_snapshot_takeover_clears_pending_and_restores_volume_control():
    first = step("payment")
    p.prepare(DAY, 210)
    daily = p.main("pipeline", DAY)
    assert rows("select count(*) from pending_records") == [(0,)]
    assert p.main("transaction-delta", DAY, replay_batch=first[1])[2:] == daily[2:]
    assert rows("select expected_rows from snapshot_controls") == [(210,)]
    write(
        "payments",
        f"""select '{DAY}-'||lpad(i::varchar,7,'0') id,2 as version,
                    'DELETE' as operation from range(1,23) t(i)""",
    )
    with pytest.raises(ValueError, match="volume drop"):
        apply()
    assert rows("select count(*) from silver_payments") == [(210,)]


def test_sparse_account_dates_and_explicit_tombstone():
    account = "select 1 account_id,'SIM' as alias,'Ipoh' city,1 as version"
    write("accounts", account)
    apply()
    write("accounts", account, LAST)
    apply(LAST)
    write(
        "accounts",
        "select 2 account_id,'Other' as alias,'Ipoh' city,1 as version",
        NEXT,
    )
    apply(NEXT)
    history = "select business_date::varchar,valid_until::varchar from dim_account where account_id=1 order by 1"
    assert rows(history) == [(DAY, None)]
    write("accounts", "select 1 account_id,1 as version,'DELETE' as operation", NEXT)
    apply(NEXT)
    assert rows(history) == [(DAY, NEXT), (LAST, None)]
    write("accounts", account.replace("1 as version", "2 as version"), NEXT)
    apply(NEXT)
    assert rows(history) == [(DAY, None)]


def test_refund_first_on_another_date_and_recovery():
    folder = p.refund_inbox(NEXT)
    folder.mkdir(parents=True)
    with duckdb.connect() as db:
        db.sql(
            f"select '{TX}' id,'late' reference_id,500 sen,'REFUND' kind,'DAILY' feed"
        ).write_parquet(str(folder / "changes.parquet"))
    initial = p.main("refund-delta", NEXT)
    assert initial[9] == 1
    step("payment")
    assert step("complete")[9] == 0
    assert rows("select business_date::varchar,returned from fact") == [(DAY, 500)]
    assert rows("select count(*) from refund_refreshes") == [(1,)]
    assert rows("select source_batch from refund_refreshes") == [(initial[1],)]
    assert p.main("recover", DAY)[9] == 0
    assert not p.inbox(DAY).exists()


def test_pending_dashboard_and_completeness():
    from streamlit.testing.v1 import AppTest

    step("payment")
    app = AppTest.from_file("dashboard/app.py", default_timeout=30).run()
    assert not app.exception
    assert "2 records awaiting" in app.warning[0].value
    for page in app.radio[0].options:
        app.radio[0].set_value(page).run()
        assert not app.exception
        if page == "Data Quality":
            assert {m.label: m.value for m in app.metric}["Payment completeness"] == "—"
    step("complete")
    app.radio[0].set_value("Recovery History").run()
    assert not app.exception
    assert any("original_batch" in frame.value for frame in app.dataframe)


def test_waiting_reasons_follow_reference_withdrawal():
    write("accounts", "select 1 account_id,'SIM' as alias,'Ipoh' city,1 as version")
    write(
        "payments",
        f"select '{TX}' id,1 account_id,7 merchant_id,'FPX' channel,12500 sen,'MYR' currency,'SUCCESS' status,timestamp '{DAY} 11:00:00' event_at,false needs_refund,1 as version",
    )
    apply()
    assert rows("select reason from pending_records") == [("merchants,reference",)]
    write("accounts", "select 1 account_id,2 as version,'DELETE' as operation")
    apply()
    assert rows("select reason from pending_records") == [
        ("merchants,accounts,reference",)
    ]


def test_pipeline_routes_new_date_and_updates_payment_metrics():
    write_step(DAY, "complete")
    assert p.main("pipeline", DAY)[2] == 0
    write_step(DAY, "payment")
    assert p.main("pipeline", DAY)[2] == 1
    for version, second, sen in [(1, 40, 120), (2, 5, 80)]:
        write(
            "payments",
            f"""select 'another' id,1 account_id,7 merchant_id,'FPX' channel,
              {sen} sen,'MYR' currency,'SUCCESS' status,timestamp '{DAY} 11:00:{second:02}' event_at,
              false needs_refund,{version} as version""",
        )
        report = apply()
        assert report[2:4] == (2, 12500 + sen)
        assert report[-1].second == second
        assert rows("select orders,gross from merchant_daily") == [report[2:4]]
    write("payments", "select 'another' id,'DELETE' as operation,3 as version")
    assert apply()[-1].second == 0
    assert rows("select orders,gross from merchant_daily") == [(1, 12500)]
    assert not p.inbox(DAY).exists()


def test_schedule_requires_real_inputs():
    assert p.daily_action(DAY) is None
    write_step(DAY, "refund")
    assert p.daily_action(DAY) == "refund-delta"
    assert p.main("pipeline", DAY)[9] == 1
    assert not p.inbox(DAY).exists()
    write_step(DAY, "payment")
    with pytest.raises(ValueError, match="multiple inboxes"):
        p.main("recover", DAY)
