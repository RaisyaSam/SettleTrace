import pytest, duckdb
import pipeline as p


@pytest.fixture(autouse=True)
def isolated(tmp_path, monkeypatch):
    monkeypatch.setattr(p, "ROOT", tmp_path)
    monkeypatch.setenv("STORE", "file")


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
    path = p.inbox(d) / (src + ".parquet")
    with duckdb.connect() as c:
        c.execute(f"create table src as from '{path}'")
        c.execute(edit)
        c.table("src").write_parquet(str(path))
    p.main("pipeline")
    with duckdb.connect(str(p.ROOT / "bank.db")) as c:
        assert c.sql("select category from exceptions").fetchall() == [(category,)]
        if src == "payments":
            assert c.sql("select count(*) from quarantine").fetchone() == (1,)
