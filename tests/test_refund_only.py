"""A standalone file must be sufficient, including on an empty warehouse."""

import duckdb
import pytest

import pipeline as p

PAY = "2026-03-31"
DAY = "2026-04-01"
TX = PAY + "-0000202"
LATE = (TX, "R2-" + TX, 11623, "REFUND")


@pytest.fixture(autouse=True)
def isolated(monkeypatch, tmp_path):
    monkeypatch.setattr(p, "ROOT", tmp_path)
    monkeypatch.setenv("STORE", "file")
    monkeypatch.delenv("BATCH", raising=False)


def query(sql, *args):
    with duckdb.connect(str(p.ROOT / "bank.db"), read_only=True) as db:
        return db.execute(sql, args).fetchall()


def deliver(*rows, day=DAY):
    folder = p.ROOT / "refunds" / day
    folder.mkdir(exist_ok=True, parents=True)
    with duckdb.connect() as db:
        db.execute(
            "create table src(id varchar,reference_id varchar,sen bigint,kind varchar)"
        )
        if rows:
            db.executemany("insert into src values (?,?,?,?)", rows)
        db.table("src").write_parquet(str(folder / "refunds.parquet"))
    return p.main("refunds", day)


def payment():
    p.prepare(PAY, 210)
    path = p.inbox(PAY) / "refunds.parquet"
    with duckdb.connect() as db:
        db.read_parquet(str(path)).create("src")
        db.execute("delete from src where reference_id=?", [LATE[1]])
        db.table("src").write_parquet(str(path))
    return p.main("pipeline", PAY)


def totals():
    return query(
        """select f.business_date::varchar,f.refunds,f.returned,a.state
           from fact f join audit a on a.batch=f.run_id where f.id=? order by 1""",
        TX,
    )


def test_standalone_replay_and_recovery(monkeypatch):
    original = payment()
    assert original[9] == 1
    batch = deliver(LATE, LATE)
    assert batch[2:12] == (0,) * 10
    assert not p.inbox(DAY).exists()
    assert totals() == [(PAY, 2, 23246, "OK")]
    assert query("select source from files where batch=?", batch[1]) == [("refunds",)]
    assert query("select count(*) from fact") == [(210,)]
    assert query("select count(*) from silver_payments") == [(210,)]
    assert query(
        "select difference_sen from exceptions where run_id=?", original[1]
    ) == [(-11623,)]
    monkeypatch.setenv("BATCH", batch[1])
    assert p.main("recover")[2:] == batch[2:]
    assert totals() == [(PAY, 2, 23246, "OK")]
    assert query("select count(*) from refund_refreshes") == [(1,)]
    assert query(
        "select count(distinct checksum) from files where batch in (select batch from audit where day=?)",
        DAY,
    ) == [(1,)]


def test_refund_first_then_backfill():
    initial = deliver(LATE)
    assert initial[2:10] == (0, 0, 0, 0, 0, 0, 0, 1)
    assert query("select category from exceptions") == [("orphan transaction",)]
    assert not (p.ROOT / "input").exists()
    assert payment()[9] == 0
    assert totals() == [(PAY, 2, 23246, "OK")]
    assert query(
        "select problems from reports join refund_refreshes using(run_id) where business_date=?",
        DAY,
    ) == [(0,)]
    assert query("select count(*) from exceptions where run_id=?", initial[1]) == [(1,)]


def test_same_day_sources_stay_independent():
    first = payment()
    previous = query("select * from merchant_daily order by merchant_id")
    assert deliver(LATE, day=PAY)[9] == 0
    assert query("select distinct run_id from silver_payments") == [(first[1],)]
    assert query("select * from merchant_daily order by merchant_id") == previous
    assert query("select count(*) from silver_refunds where id=?", TX) == [(1,)]
    assert p.main("pipeline", PAY)[9] == 0
    assert totals() == [(PAY, 2, 23246, "OK")]
    assert deliver(day=PAY)[9] == 1
    assert totals() == [(PAY, 1, 11623, "REVIEW")]


def test_correct_and_withdraw_independent_delivery():
    payment()
    deliver((TX, LATE[1], 11624, "REFUND"))
    assert totals() == [(PAY, 2, 23247, "REVIEW")]
    assert query(
        "select category,difference_sen from exceptions join fact using(run_id,id)"
    ) == [("double refund", 1)]
    deliver(LATE)
    assert totals() == [(PAY, 2, 23246, "OK")]
    deliver()
    assert totals() == [(PAY, 1, 11623, "REVIEW")]


def test_identical_daily_reference_counts_once_and_conflict_rolls_back():
    payment()
    same = (TX, "R" + TX, 11623, "REFUND")
    deliver(same, LATE)
    assert totals() == [(PAY, 2, 23246, "OK")]
    with pytest.raises(ValueError, match="conflicting refund"):
        deliver((TX, same[1], 1, "REFUND"))
    assert totals() == [(PAY, 2, 23246, "OK")]
    assert query("select count(*) from silver_refund_only") == [(2,)]
    assert query("select count(*) from audit where state='FAILED'") == [(1,)]


def test_bad_files_are_audited_and_recoverable(monkeypatch):
    with pytest.raises(FileNotFoundError):
        p.main("refunds", DAY)
    failed = query("select batch from audit where state='FAILED'")[0][0]
    deliver(LATE)
    path = p.ROOT / "refunds" / DAY / "refunds.parquet"
    with duckdb.connect() as db:
        db.sql("select 'bad' as id").write_parquet(str(path))
    with pytest.raises(ValueError, match="schema drift refunds"):
        p.main("refunds", DAY)
    assert query("select count(*) from silver_refund_only") == [(1,)]
    deliver(LATE)
    monkeypatch.setenv("BATCH", failed)
    assert p.main("recover")[9] == 1


def test_quarantine_isolated_by_feed():
    payment()
    deliver((TX, "bad", -1, "REFUND"), LATE, day=PAY)
    assert query("select source from quarantine") == [("refund_only",)]
    assert p.main("pipeline", PAY)[11] == 1
    assert totals() == [(PAY, 2, 23246, "REVIEW")]
    path = p.inbox(PAY) / "refunds.parquet"
    with duckdb.connect() as db:
        db.read_parquet(str(path)).create("src")
        db.execute("insert into src values (?, 'invalid', 0, 'REFUND')", [TX])
        db.table("src").write_parquet(str(path))
    assert p.main("pipeline", PAY)[11] == 2
    assert deliver(LATE, day=PAY)[11] == 1
    assert query("select source from quarantine") == [("refunds",)]


def test_invalid_standalone_batch_rolls_back_all_dates(monkeypatch):
    from reconciliation import publication

    payment()
    previous = query("select * from fact order by id")
    report = publication.report

    def interrupt(db, day, batch, sla):
        result = report(db, day, batch, sla)
        if str(day) == PAY:
            raise RuntimeError("payment refresh failed")
        return result

    monkeypatch.setattr(publication, "report", interrupt)
    with pytest.raises(RuntimeError, match="payment refresh failed"):
        deliver(LATE)
    assert query("select * from fact order by id") == previous
    assert query("select count(*) from reports") == [(1,)]
    assert query("select count(*) from silver_refund_only") == [(0,)]
    assert query("select count(*) from audit where state='FAILED'") == [(1,)]


def test_refund_only_dashboard():
    from streamlit.testing.v1 import AppTest

    payment()
    deliver(LATE)
    app = AppTest.from_file("dashboard/app.py", default_timeout=30).run()
    assert not app.exception
    assert {m.label: m.value for m in app.metric} == {
        "Accepted references": "1",
        "Delivered": "RM116.23",
        "Unlinked references": "0",
    }
    for page in app.radio[0].options:
        app.radio[0].set_value(page).run()
        assert not app.exception
        if page == "Data Quality":
            assert {m.label: m.value for m in app.metric}["Payment completeness"] == "—"
    assert [b.label for b in app.button] == ["Replay standalone refunds"]
    app.button[0].click().run()
    assert not app.exception
    assert totals() == [(PAY, 2, 23246, "OK")]


def test_empty_delivery_and_day_recovery():
    assert deliver()[2:12] == (0,) * 10
    assert p.main("recover", DAY)[2:12] == (0,) * 10
    assert query("select count(*) from fact") == [(0,)]
    assert not p.inbox(DAY).exists()
