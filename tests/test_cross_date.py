"""Delivery snapshots are replaceable. Payment reports retain each published version."""

import duckdb
import pytest

import pipeline as p

FIRST = "2026-03-31"
SECOND = "2026-04-01"
THIRD = "2026-04-03"
TX = FIRST + "-0000202"
REF = "R2-" + TX


def edit(day, operation, source="refunds"):
    path = p.inbox(day) / (source + ".parquet")
    with duckdb.connect() as db:
        db.read_parquet(str(path)).create("src")
        db.execute(operation)
        db.table("src").write_parquet(str(path))


@pytest.fixture(autouse=True)
def snapshots(tmp_path, monkeypatch):
    monkeypatch.setattr(p, "ROOT", tmp_path)
    monkeypatch.setenv("STORE", "file")
    p.prepare(FIRST, 210)
    p.prepare(SECOND, 10)
    edit(FIRST, f"delete from src where reference_id='{REF}'")
    edit(SECOND, f"insert into src values ('{TX}','{REF}',11623,'REFUND')")


def query(statement, *args):
    with duckdb.connect(str(p.ROOT / "bank.db"), read_only=True) as db:
        return db.execute(statement, args).fetchall()


def current():
    return query(
        """select f.business_date::varchar, f.refunds,f.returned,a.state,
                  r.problems,r.affected,r.discrepancy
           from fact f join audit a on f.run_id=a.batch join reports r on r.run_id=f.run_id
           where f.id=? order by 1""",
        TX,
    )


def test_late_instalment_and_replay():
    original = p.main("pipeline", FIRST)
    assert current() == [(FIRST, 1, 11623, "REVIEW", 1, 1, 0)]
    delivery = p.main("pipeline", SECOND)
    assert delivery[5:12] == (0,) * 7
    assert current() == [(FIRST, 2, 23246, "OK", 0, 0, 0)]
    assert query("""select source_batch,trigger_batch from refund_refreshes""") == [
        (original[1], delivery[1])
    ]
    assert (
        query(
            """select delivery_date::varchar,delivery_run_id,sen from report_refunds
           where run_id in (select run_id from refund_refreshes) and id=? order by 1""",
            TX,
        )
        == [(FIRST, original[1], 11623), (SECOND, delivery[1], 11623)]
    )
    assert query(
        "select difference_sen from exceptions where run_id=?", original[1]
    ) == [(-11623,)]
    for day in [SECOND, FIRST, FIRST, SECOND]:
        assert p.main("recover", day)[5:12] == (0,) * 7
        assert current() == [(FIRST, 2, 23246, "OK", 0, 0, 0)]
    assert query("select count(*) from refund_refreshes") == [(1,)]
    assert query("select count(*) from fact") == [(220,)]


def test_refund_first_and_payment_backfill():
    orphan = p.main("pipeline", SECOND)
    assert query("select category from exceptions where run_id=?", orphan[1]) == [
        ("orphan transaction",)
    ]
    assert p.main("pipeline", FIRST)[5:12] == (0,) * 7
    assert current() == [(FIRST, 2, 23246, "OK", 0, 0, 0)]
    assert query(
        "select business_date::varchar,problems from reports join refund_refreshes using(run_id)"
    ) == [(SECOND, 0)]
    assert query("select count(*) from exceptions where run_id=?", orphan[1]) == [(1,)]


def test_cross_date_replay_and_removal():
    p.prepare(THIRD, 10)
    edit(THIRD, f"insert into src values ('{TX}','{REF}',11623,'REFUND')")
    for day in (FIRST, THIRD, SECOND):
        p.main("pipeline", day)
    assert current() == [(FIRST, 2, 23246, "OK", 0, 0, 0)]
    assert query(
        "select delivery_date::varchar from report_refunds join fact using(run_id,id) where reference_id=?",
        REF,
    ) == [(SECOND,)]
    for day in (SECOND, THIRD):
        edit(day, "delete from src")
        p.main("recover", day)
        if day == SECOND:
            assert current() == [(FIRST, 2, 23246, "OK", 0, 0, 0)]
    assert current() == [(FIRST, 1, 11623, "REVIEW", 1, 1, 0)]


@pytest.mark.parametrize("change", ["sen=1", "kind='REVERSAL'", "id='other'"])
def test_conflicting_reference_rolls_back(change):
    p.main("pipeline", FIRST)
    good = p.main("pipeline", SECOND)
    edit(SECOND, f"insert into src values ('{TX}','R{TX}',11623,'REFUND')")
    edit(SECOND, f"update src set {change} where reference_id='R{TX}'")
    with pytest.raises(ValueError, match="conflicting refund"):
        p.main("pipeline", SECOND)
    assert current() == [(FIRST, 2, 23246, "OK", 0, 0, 0)]
    assert query(
        "select run_id,reference_id from silver_refunds where business_date=?", SECOND
    ) == [(good[1], REF)]
    assert query("select count(*) from audit where state='FAILED'") == [(1,)]


@pytest.mark.parametrize(
    "amount,kind,category",
    [
        (11622, "REFUND", "refund amount mismatch"),
        (11624, "REFUND", "double refund"),
        (11623, "REVERSAL", "double refund"),
    ],
)
def test_corrected_delivery_updates_only_owner(amount, kind, category):
    p.prepare(THIRD, 10)
    unrelated = p.main("pipeline", THIRD)
    p.main("pipeline", FIRST)
    p.main("pipeline", SECOND)
    edit(SECOND, f"update src set sen={amount},kind='{kind}'")
    assert p.main("recover", SECOND)[5:12] == (0,) * 7
    assert current() == [(FIRST, 2, 11623 + amount, "REVIEW", 1, 1, 0)]
    assert query(
        """select category,difference_sen from exceptions join fact using(run_id,id) where id=?""",
        TX,
    ) == [(category, amount - 11623)]
    assert query("select distinct run_id from fact where business_date=?", THIRD) == [
        (unrelated[1],)
    ]


def test_multiple_owner_dates_and_atomic_failure(monkeypatch):
    import reconciliation.publication as publication

    # A third day's delivery completes two approvals, one spanning three dates.
    edit(SECOND, "update src set sen=11622")
    second_tx = SECOND + "-0000001"
    edit(
        SECOND,
        f"update src set needs_refund=true,refund_due_sen=100 where id='{second_tx}'",
        "payments",
    )
    p.prepare(THIRD, 10)
    edit(
        THIRD,
        f"insert into src values ('{TX}','last',1,'REFUND'),('{second_tx}','other',100,'REFUND')",
    )
    p.main("pipeline", FIRST)
    p.main("pipeline", SECOND)
    before = query("select * from fact order by id")
    original = publication.report

    def interrupted(db, day, batch, sla):
        result = original(db, day, batch, sla)
        if str(day) == SECOND:
            raise RuntimeError("interrupted second refresh")
        return result

    with monkeypatch.context() as m:
        m.setattr(publication, "report", interrupted)
        with pytest.raises(RuntimeError, match="interrupted second refresh"):
            p.main("pipeline", THIRD)
    assert query("select * from fact order by id") == before
    assert query(
        "select count(*) from silver_refunds where business_date=?", THIRD
    ) == [(0,)]
    assert query("select count(*) from reports") == [(3,)]
    delivery = p.main("recover", THIRD)
    assert (
        query(
            """select day::varchar,state,problems from refund_refreshes
                  join audit on run_id=batch join reports using(run_id)
                  where trigger_batch=? order by 1""",
            delivery[1],
        )
        == [(FIRST, "OK", 0), (SECOND, "OK", 0)]
    )
    assert current() == [(FIRST, 3, 23246, "OK", 0, 0, 0)]


def test_early_return_does_not_fund_a_future_purchase():
    early = "2026-03-30"
    p.prepare(early, 10)
    edit(early, f"insert into src values ('{TX}','early',11623,'REFUND')")
    p.main("pipeline", FIRST)
    assert p.main("pipeline", early)[9] == 1
    assert query("select category from exceptions where business_date=?", early) == [
        ("orphan transaction",)
    ]
    assert current()[-1] == (FIRST, 1, 11623, "REVIEW", 1, 1, 0)


def test_ambiguous_payment_owner_fails():
    p.main("pipeline", FIRST)
    edit(SECOND, f"update src set id='{TX}' where id like '%0000001'", "payments")
    with pytest.raises(ValueError, match="ambiguous payment id"):
        p.main("pipeline", SECOND)
    assert current() == [(FIRST, 1, 11623, "REVIEW", 1, 1, 0)]


def test_dashboard_delivery_lineage():
    from streamlit.testing.v1 import AppTest

    p.main("pipeline", FIRST)
    p.main("pipeline", SECOND)
    app = AppTest.from_file("dashboard/app.py", default_timeout=30).run()
    assert not app.exception
    assert app.dataframe[0].value.payment_date.tolist() == [FIRST]
    app.selectbox[0].set_value(FIRST).run()
    app.radio[0].set_value("Data Lineage").run()
    app.text_input[0].set_value(TX).run()
    assert not app.exception
    assert {m.label: m.value for m in app.metric}["Returned"] == "RM232.46"
    refs = next(t.value for t in app.dataframe if "delivery_run_id" in t.value)
    assert refs.delivery_date.dt.strftime("%Y-%m-%d").tolist() == [FIRST, SECOND]
    assert len(app.dataframe[-1].value) == 2
    app.radio[0].set_value("Data Quality").run()
    assert not app.exception
    assert len(app.dataframe[-1].value) == len(p.contracts)


def test_legacy_warehouse_refresh_without_payment_inbox():
    original = p.main("pipeline", FIRST)
    # Emulate the prior release, which only stored same-day references in Silver.
    with duckdb.connect(str(p.ROOT / "bank.db")) as db:
        db.execute("drop table report_refunds; drop table refund_refreshes")
    (p.inbox(FIRST) / "payments.parquet").unlink()
    p.main("pipeline", SECOND)
    assert current() == [(FIRST, 2, 23246, "OK", 0, 0, 0)]
    assert query(
        "select count(*),sum(sen) from report_refunds where run_id=? and id=?",
        original[1],
        TX,
    ) == [(1, 11623)]


def test_unapproved_late_refund_requires_independent_approval():
    unexpected = FIRST + "-0000001"
    edit(SECOND, f"insert into src values ('{unexpected}','extra',200,'REFUND')")
    p.main("pipeline", FIRST)
    p.main("pipeline", SECOND)
    assert query(
        "select category,difference_sen from exceptions join fact using(run_id,id) where id=?",
        unexpected,
    ) == [("unexpected refund", 200)]
    edit(
        FIRST,
        f"update src set needs_refund=true,refund_due_sen=200 where id='{unexpected}'",
        "payments",
    )
    assert p.main("recover", FIRST)[5:12] == (0,) * 7
    assert query("select refund_due_sen,returned from fact where id=?", unexpected) == [
        (200, 200)
    ]
