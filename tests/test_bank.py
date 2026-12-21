import pytest, duckdb
import pipeline as p


@pytest.fixture(autouse=True)
def isolated(tmp_path, monkeypatch):
    monkeypatch.setattr(p, "ROOT", tmp_path)
    monkeypatch.setenv("STORE", "file")


def edit_source(src, edit):
    path = p.inbox(p.DAY) / (src + ".parquet")
    with duckdb.connect() as c:
        c.execute(f"create table src as from '{path}'")
        c.execute(edit)
        c.table("src").write_parquet(str(path))


def test_mystery():
    d = p.DAY
    p.generate(p.inbox(d), d, 10000, True)
    first = p.run(d, n=10000)
    assert first[2:10] == (10000, 450676043, 10000, 0, 25000, 1, 1, 2)
    with duckdb.connect(str(p.ROOT / "bank.db")) as c:
        assert c.sql("select difference_sen from exceptions order by 1").fetchall() == [
            (-12500,),
            (12500,),
        ]
        assert c.sql(
            "select count(*) from silver_payments where sen=12500"
        ).fetchone() == (2,)
    fixed = p.run(d, "recover", n=10000)
    assert fixed[5:12] == (0,) * 7
    assert p.run(d, "recover", n=10000)[2:] == fixed[2:]
    with duckdb.connect(str(p.ROOT / "bank.db")) as c:
        assert c.sql(
            "select count(*),count(distinct id) from silver_settlements"
        ).fetchone() == (10000, 10000)
        assert c.sql("select count(distinct checksum) from files").fetchone() == (10,)


@pytest.mark.parametrize("incident", p.SCENARIOS)
def test_incident(incident):
    if incident in ["missing", "schema", "partial", "watermark", "volume", "empty"]:
        with pytest.raises((FileNotFoundError, ValueError, RuntimeError)):
            p.simulate(p.DAY, incident, 500)
    else:
        result = p.simulate(p.DAY, incident, 500)
        assert result[9] == (0 if incident == "duplicate" else 1)
    assert p.main("recover")[9] == 0


@pytest.mark.parametrize(
    "src,edit,category",
    [
        ("gateway", "delete from src where id like '%0000001'", "missing transaction"),
        (
            "gateway",
            "update src set status='DECLINED' where id like '%0000001'",
            "incorrect status",
        ),
        (
            "settlements",
            "update src set settled_at=settled_at+interval 3 day where id like '%0000001'",
            "delayed settlement",
        ),
        ("ledger", "delete from src where id like '%0000001'", "missing ledger"),
        (
            "ledger",
            "delete from src where leg=-1 and id like '%0000001'",
            "unbalanced ledger",
        ),
        ("refunds", "delete from src where id like '%0000101'", "missing refund"),
        (
            "refunds",
            "insert into src select * replace('extra' as reference_id) from src limit 1",
            "double refund",
        ),
        (
            "payments",
            "update src set sen=null where id like '%0000001'",
            "orphan transaction",
        ),
    ],
)
def test_rule(src, edit, category):
    d = p.DAY
    p.prepare(d, 500)
    edit_source(src, edit)
    p.main("pipeline")
    with duckdb.connect(str(p.ROOT / "bank.db")) as c:
        assert c.sql("select category from exceptions").fetchall() == [(category,)]
        if src == "payments":
            assert c.sql("select count(*) from quarantine").fetchone() == (1,)


@pytest.mark.parametrize(
    "edit,category,expected,actual",
    [
        ("signed_sen = leg * 10000", "ledger amount mismatch", 12500, 10000),
        ("signed_sen = leg * 12501", "ledger amount mismatch", 12500, 12501),
        ("signed_sen = -signed_sen", "invalid ledger direction", 12500, -12500),
        ("signed_sen = 0", "invalid ledger direction", 12500, 0),
        ("leg = if(leg = -1, 2, leg)", "invalid ledger direction", -12500, 0),
        ("signed_sen = 12500", "unbalanced ledger", 0, 25000),
    ],
)
def test_ledger_principal_and_direction(edit, category, expected, actual):
    p.prepare(p.DAY, 500)
    tx = f"{p.DAY}-0000001"
    edit_source("ledger", f"update src set {edit} where id='{tx}'")
    result = p.main("pipeline")
    assert result[5:12] == (0, 0, 0, 0, 1, 1, 0)
    with duckdb.connect(str(p.ROOT / "bank.db"), read_only=True) as db:
        rows = db.sql(
            """
            select id, category, source_system, severity, expected_sen, actual_sen, difference_sen
            from exceptions
            """
        ).fetchall()
        assert rows == [
            (tx, category, "ledger", "CRITICAL", expected, actual, actual - expected)
        ]


@pytest.mark.parametrize(
    "kind,required,amount,category",
    [
        ("REFUND", True, 1, "refund amount mismatch"),
        ("REVERSAL", True, 12501, "refund amount mismatch"),
        ("REFUND", False, 12500, "unexpected refund"),
        ("REVERSAL", False, 1, "unexpected refund"),
        ("REFUND", True, 12500, None),
        ("REVERSAL", True, 12500, None),
    ],
)
def test_full_refund_contract(kind, required, amount, category):
    p.prepare(p.DAY, 500)
    tx = f"{p.DAY}-0000002"
    if required:
        edit_source("payments", f"update src set needs_refund=true where id='{tx}'")
    edit_source("refunds", f"insert into src values ('{tx}','extra',{amount},'{kind}')")
    result = p.main("pipeline")
    count = int(category is not None)
    assert result[5:12] == (0, 0, 0, 0, count, count, 0)
    expected = 12500 if required else 0
    with duckdb.connect(str(p.ROOT / "bank.db"), read_only=True) as db:
        rows = db.sql(
            """
            select id, category, source_system, severity, expected_sen, actual_sen, difference_sen
            from exceptions
        """
        ).fetchall()
        assert rows == (
            [(tx, category, "refunds", "HIGH", expected, amount, amount - expected)]
            if category
            else []
        )


def test_independent_alerts_and_recovery():
    day = p.DAY
    tx = f"{day}-0000101"
    p.prepare(day, 500)
    clean = p.main("pipeline")
    assert clean[9] == 0
    with duckdb.connect(str(p.ROOT / "bank.db"), read_only=True) as db:
        snapshot = db.sql("select * exclude (run_id) from fact order by id").fetchall()
    edit_source("ledger", f"update src set signed_sen=10000 * leg where id='{tx}'")
    edit_source("refunds", f"update src set sen=1 where id='{tx}'")
    bad = p.main("pipeline")
    assert bad[5:12] == (0, 0, 0, 0, 2, 1, 0)
    p.prepare(day, 500)
    for _ in range(2):
        assert p.main("recover")[2:] == clean[2:]
        with duckdb.connect(str(p.ROOT / "bank.db"), read_only=True) as db:
            assert (
                db.sql("select * exclude (run_id) from fact order by id").fetchall()
                == snapshot
            )
    with duckdb.connect(str(p.ROOT / "bank.db"), read_only=True) as db:
        assert db.execute(
            "select state from audit where batch=?", [bad[1]]
        ).fetchone() == ("REVIEW",)
        assert db.sql("select count(*) from audit where state='OK'").fetchone() == (3,)
        assert db.sql("select count(*),count(distinct id) from fact").fetchone() == (
            500,
            500,
        )
        historical = db.execute(
            "select category,evidence from exceptions where run_id=? and id=?",
            [bad[1], tx],
        ).fetchall()
        evidence = dict(historical)
        assert len(historical) == 2
        assert "debit_sen=10000" in evidence["ledger amount mismatch"]
        assert "credit_sen=-10000" in evidence["ledger amount mismatch"]
        assert "returned_sen=1" in evidence["refund amount mismatch"]


@pytest.mark.parametrize(
    "due,returns,category",
    [
        (1, [("REFUND", 1)], None),
        (5000, [("REFUND", 5000)], None),
        (5000, [("REFUND", 2500), ("REFUND", 2500)], None),
        (12500, [("REFUND", 1), ("REFUND", 12499)], None),
        (5000, [], "missing refund"),
        (5000, [("REFUND", 4999)], "refund amount mismatch"),
        (5000, [("REFUND", 5001)], "refund amount mismatch"),
        (5000, [("REFUND", 1000), ("REFUND", 3999)], "refund amount mismatch"),
        (5000, [("REFUND", 1000), ("REFUND", 4001)], "double refund"),
        (5000, [("REFUND", 5000), ("REFUND", 5000)], "double refund"),
        (5000, [("REVERSAL", 5000)], "invalid reversal"),
        (12500, [("REFUND", 2500), ("REVERSAL", 10000)], "double refund"),
        (12500, [("REVERSAL", 6000), ("REVERSAL", 6500)], "double refund"),
    ],
)
def test_authorized_refund(due, returns, category):
    p.prepare(p.DAY, 10)
    tx = f"{p.DAY}-0000001"
    edit_source(
        "payments",
        f"update src set needs_refund=true, refund_due_sen={due} where id='{tx}'",
    )
    for i, (kind, sen) in enumerate(returns):
        edit_source("refunds", f"insert into src values ('{tx}','r{i}',{sen},'{kind}')")
    result = p.main("pipeline")
    actual = sum(amount for _, amount in returns)
    failures = int(category is not None)
    assert result[5:12] == (0, 0, 0, 0, failures, failures, 0)
    with duckdb.connect(str(p.ROOT / "bank.db"), read_only=True) as db:
        assert db.execute(
            "select expected,refund_due_sen,coalesce(returned,0) from fact where id=?",
            [tx],
        ).fetchall() == [(12500, due, actual)]
        rows = db.sql(
            "select id,category,source_system,severity,expected_sen,actual_sen,"
            "difference_sen,evidence from exceptions"
        ).fetchall()
        if category:
            assert [row[:-1] for row in rows] == [
                (tx, category, "refunds", "HIGH", due, actual, actual - due)
            ]
            assert f"refund_due_sen={due}," in rows[0][-1]
            assert f"refunds={len(returns)}," in rows[0][-1]
        else:
            assert not rows


def test_split_refund_replay_and_correction():
    p.prepare(p.DAY, 500)
    tx = f"{p.DAY}-0000202"
    clean = p.main("pipeline")
    assert clean[5:12] == (0,) * 7
    with duckdb.connect(str(p.ROOT / "bank.db"), read_only=True) as db:
        assert db.execute(
            "select expected,refund_due_sen,refunds,returned from fact where id=?",
            [tx],
        ).fetchone() == (69738, 23246, 2, 23246)
    edit_source("refunds", f"insert into src select * from src where id='{tx}'")
    assert p.main("pipeline")[2:] == clean[2:]
    edit_source("refunds", f"delete from src where id='{tx}' and reference_id='R{tx}'")
    bad = p.main("pipeline")
    assert bad[5:12] == (0, 0, 0, 0, 1, 1, 0)
    p.prepare(p.DAY, 500)
    for _ in range(2):
        assert p.main("recover")[2:] == clean[2:]
    with duckdb.connect(str(p.ROOT / "bank.db"), read_only=True) as db:
        assert db.execute(
            "select category,expected_sen,actual_sen,difference_sen from exceptions "
            "where run_id=? and id=?",
            [bad[1], tx],
        ).fetchall() == [("refund amount mismatch", 23246, 11623, -11623)]
        assert db.execute(
            "select count(*),sum(sen) from silver_refunds where id=?", [tx]
        ).fetchone() == (2, 23246)


@pytest.mark.parametrize(
    "required,amount",
    [
        (True, "0"),
        (True, "-1"),
        (True, "12501"),
        (True, "1.5"),
        (True, "abc"),
        (False, "1"),
    ],
)
def test_bad_authorization_blocks_publication(required, amount):
    p.prepare(p.DAY, 10)
    clean = p.main("pipeline")
    edit_source(
        "payments",
        "alter table src alter refund_due_sen type varchar; "
        f"update src set needs_refund={required},refund_due_sen='{amount}' "
        "where id like '%0000001'",
    )
    with pytest.raises(ValueError, match="refund_due_sen"):
        p.main("pipeline")
    with duckdb.connect(str(p.ROOT / "bank.db"), read_only=True) as db:
        assert db.sql("select distinct run_id from fact").fetchall() == [(clean[1],)]
        assert db.sql("select count(*) from audit where state='FAILED'").fetchone() == (
            1,
        )


def test_legacy_files_and_warehouse_upgrade():
    # A pre-upgrade day has a full reversal and no partial authorizations.
    p.prepare(p.DAY, 101)
    edit_source("payments", "alter table src drop column refund_due_sen")
    before = p.main("pipeline")
    assert before[5:12] == (0,) * 7
    with duckdb.connect(str(p.ROOT / "bank.db")) as db:
        for table in ("silver_payments", "fact"):
            db.execute(f"alter table {table} drop column refund_due_sen")

    other = "2026-04-02"
    p.prepare(other, 500)
    assert p.main("pipeline", other)[5:12] == (0,) * 7
    with duckdb.connect(str(p.ROOT / "bank.db"), read_only=True) as db:
        for table in ("silver_payments", "fact"):
            assert db.execute(
                f"select count(*),countif(refund_due_sen=0),sum(refund_due_sen) "
                f"from {table} where run_id=?",
                [before[1]],
            ).fetchone() == (101, 100, 79919)
        assert db.sql(
            "select refunds,refund_due_sen,returned from fact where id like '%0000404'"
        ).fetchone() == (1, 16458, 16458)
    assert p.main("recover")[2:] == before[2:]


def test_invalid_returns_and_conflicting_reference():
    p.prepare(p.DAY, 500)
    tx = f"{p.DAY}-0000202"
    edit_source(
        "refunds",
        "alter table src alter sen type varchar; "
        f"update src set sen='11622.9' where reference_id='R{tx}'; "
        f"insert into src values ('{tx}','bad','11623','UNKNOWN')",
    )
    result = p.main("pipeline")
    assert result[9:12] == (1, 1, 2)
    with duckdb.connect(str(p.ROOT / "bank.db"), read_only=True) as db:
        assert db.sql("select category,actual_sen from exceptions").fetchall() == [
            ("refund amount mismatch", 11623)
        ]
    p.prepare(p.DAY, 500)
    edit_source("refunds", f"insert into src values ('{tx}','R{tx}',1,'REFUND')")
    with pytest.raises(ValueError, match="ambiguous key refunds"):
        p.main("pipeline")
