"""Coverage for date-scoped dimension and merchant transaction changes."""

import duckdb
import pytest

import pipeline as p
from scripts.transaction_example import write_changes

DAY = "2026-03-02"
NEXT = "2026-03-03"
LAST = "2026-03-04"
TX = DAY + "-0000001"


def load(day):
    p.prepare(day, 210)
    return p.main("pipeline", day)


@pytest.fixture(autouse=True)
def baseline(tmp_path, monkeypatch):
    monkeypatch.setattr(p, "ROOT", tmp_path)
    monkeypatch.setenv("STORE", "file")
    monkeypatch.delenv("BATCH", raising=False)
    return load(DAY)


def rows(sql, *args):
    with duckdb.connect(str(p.ROOT / "bank.db"), read_only=True) as db:
        return db.execute(sql, args).fetchall()


def write(src, projection, day=DAY):
    folder = p.transaction_inbox(day)
    folder.mkdir(parents=True, exist_ok=True)
    with duckdb.connect() as db:
        db.sql("select " + projection).write_parquet(str(folder / (src + ".parquet")))


def apply(day=DAY):
    return p.main("transaction-delta", day)


def test_all_sources_same_batch_recovery_and_lineage(baseline, monkeypatch):
    from streamlit.testing.v1 import AppTest

    write_changes(DAY, 1, with_reference=True)
    before = apply()
    assert before[9:11] == (4, 1)
    assert rows(
        "select checked from reconciliation_runs where run_id=?", before[1]
    ) == [(1,)]
    assert rows("select count(*) from files where batch=?", before[1]) == [(8,)]
    assert rows(
        "select count(*) from silver_merchant_sales where run_id=?", baseline[1]
    ) == [(209,)]
    assert rows(
        "select account_id,merchant_id,channel from silver_payments where id=?", TX
    ) == [(501, 80, "DuitNow Online")]
    app = AppTest.from_file("dashboard/app.py", default_timeout=30).run()
    app.radio[0].set_value("Data Lineage").run()
    assert not app.exception
    assert any(
        set(frame.value.source) == set(p.contracts) - {"refunds"}
        for frame in app.dataframe
        if "checksum" in frame.value and "source" in frame.value
    )
    write_changes(DAY, 2, correct=True, with_reference=True)
    assert apply()[2:] == baseline[2:]
    p.transaction_inbox(DAY).rename(p.ROOT / "offline")
    p.inbox(DAY).rename(p.ROOT / "daily")
    monkeypatch.setenv("BATCH", before[1])
    assert p.main("recover")[2:] == baseline[2:]
    assert rows("select count(*) from transaction_changes where outcome='STALE'") == [
        (9,)
    ]
    assert rows(
        "select count(*) from silver_reference where channel='DuitNow Online'"
    ) == [(0,)]
    assert rows("select count(*) from dim_account where account_id=501") == [(0,)]


def test_merchant_amount_delete_restore_and_orphan(baseline):
    write("merchant_sales", f"'{TX}' id,1 merchant_id,12503 sen,1 as version")
    changed = apply()
    assert rows(
        "select category,difference_sen from report_exceptions where run_id=?",
        changed[1],
    ) == [("merchant mismatch", 3)]
    assert apply()[2:] == changed[2:]
    write("merchant_sales", f"'{TX}' id,2 as version,'DELETE' as operation")
    deleted = apply()
    assert rows(
        "select difference_sen from report_exceptions where run_id=?", deleted[1]
    ) == [(-12500,)]
    write("merchant_sales", f"'{TX}' id,1 merchant_id,12500 sen,3 as version")
    assert apply()[2:] == baseline[2:]
    write("merchant_sales", "'other' id,1 merchant_id,50 sen,1 as version")
    orphan = apply()
    assert rows("select category from report_exceptions where run_id=?", orphan[1]) == [
        ("orphan transaction",)
    ]
    write("merchant_sales", "'other' id,2 as version,'DELETE' as operation")
    assert apply()[2:] == baseline[2:]
    assert rows(
        "select checked,removed from reconciliation_runs order by revision"
    ) == [(210, 0), (1, 0), (0, 0), (1, 0), (1, 0), (1, 0), (1, 1)]
    assert rows("select distinct run_id from merchant_daily") == [(baseline[1],)]


def test_dimension_only_versions_preserve_business_facts(baseline):
    write("accounts", "1 account_id,' SIM-NEW ' as alias,'Ipoh' city,1 as version")
    write("merchants", "1 merchant_id,'New name' merchant_name,1 as version")
    write("reference", "'Extra' channel,'MYR' currency,2 scale_digits,1 as version")
    first = apply()
    write("accounts", "'Ipoh' city,'SIM-NEW' as alias,1 account_id,1 as version")
    assert apply()[2:] == first[2:] == baseline[2:]
    assert rows(
        "select record_key from transaction_changes where source='reference' and outcome='REPLAY'"
    ) == [('["Extra","MYR"]',)]
    assert rows("select run_id,alias from silver_accounts where account_id=1") == [
        (first[1], "SIM-NEW")
    ]
    assert rows("select count(*) from silver_merchants where run_id=?", first[1]) == [
        (1,)
    ]
    assert rows("select checked from reconciliation_runs order by revision") == [
        (210,),
        (0,),
        (0,),
    ]
    assert rows("select distinct run_id from fact") == [(baseline[1],)]
    assert rows("select run_id from payment_revisions") == [(baseline[1],)]
    write("merchants", "1 merchant_id,'Conflict' merchant_name,1 as version")
    with pytest.raises(ValueError, match="conflicting merchants"):
        apply()
    assert rows("select count(*) from transaction_changes") == [(6,)]


def test_history_closes_on_absence_and_handles_backfill():
    load(LAST)
    history = """select business_date::varchar,valid_until::varchar from dim_account
               where account_id=499 order by business_date"""
    assert rows(history) == [(DAY, None)]
    load(NEXT)
    write("accounts", "499 account_id,'DELETE' as operation,2 as version", NEXT)
    apply(NEXT)
    assert rows(history) == [(DAY, NEXT), (LAST, None)]
    write("accounts", "499 account_id,'old' as alias,'Ipoh' city,1 as version", NEXT)
    apply(NEXT)
    assert rows(history) == [(DAY, NEXT), (LAST, None)]
    write("accounts", "499 account_id,'new' as alias,'Ipoh' city,3 as version", NEXT)
    apply(NEXT)
    assert rows(history) == [(DAY, NEXT), (NEXT, LAST), (LAST, None)]
    p.main("pipeline", NEXT)
    assert rows(history) == [(DAY, None)]
    apply(NEXT)
    assert rows(history) == [(DAY, None)]


def test_history_compares_attributes_separately():
    load(NEXT)
    for day, city, alias in [(DAY, "AB", "C"), (NEXT, "A", "BC")]:
        write(
            "accounts",
            f"1 account_id,'{alias}' as alias,'{city}' city,1 as version",
            day,
        )
        apply(day)
    assert (
        rows(
            """select city,alias,valid_until::varchar from dim_account
                    where account_id=1 order by business_date"""
        )
        == [("AB", "C", NEXT), ("A", "BC", None)]
    )


@pytest.mark.parametrize(
    "src,key",
    [
        ("accounts", "1 account_id"),
        ("merchants", "1 merchant_id"),
        ("reference", "'FPX' channel,'MYR' currency"),
    ],
)
def test_delete_in_use_rejects_whole_bundle(src, key, baseline):
    load(NEXT)
    write(src, key + ",1 as version,'DELETE' as operation")
    write("merchant_sales", f"'{TX}' id,1 merchant_id,25 sen,1 as version")
    with pytest.raises(ValueError, match="still used by"):
        apply()
    assert rows(
        "select distinct run_id from silver_merchant_sales where business_date=?", DAY
    ) == [(baseline[1],)]
    assert rows("select count(*) from reports") == [(2,)]
    assert rows("select state from audit where action='transaction-delta'") == [
        ("FAILED",)
    ]


def test_merchant_used_only_by_sale_and_date_scoping():
    load(NEXT)
    write("merchants", "82 merchant_id,'New' merchant_name,1 as version", NEXT)
    apply(NEXT)
    write("merchant_sales", f"'{TX}' id,82 merchant_id,12500 sen,1 as version")
    with pytest.raises(ValueError, match="broken reference in merchant_sales"):
        apply()
    write("merchants", "82 merchant_id,'New' merchant_name,1 as version")
    apply()
    write("merchants", "82 merchant_id,2 as version,'DELETE' as operation")
    with pytest.raises(ValueError, match="still used by merchant_sales"):
        apply()
    write("merchant_sales", f"'{TX}' id,1 merchant_id,12500 sen,2 as version")
    apply()
    assert rows(
        "select business_date::varchar from silver_merchants where merchant_id=82"
    ) == [(NEXT,)]


@pytest.mark.parametrize(
    "src,bad",
    [
        ("accounts", "1.5 account_id,'SIM' as alias,'Ipoh' city"),
        ("accounts", "1 account_id,' ' as alias,'Ipoh' city"),
        ("accounts", "1 account_id,'SIM' as alias,null city"),
        ("merchants", "-1 merchant_id,'A' merchant_name"),
        ("merchants", "1 merchant_id,'  ' merchant_name"),
        ("merchant_sales", "'x' id,1 merchant_id,10.1 sen"),
        ("merchant_sales", "'x' id,1 merchant_id,0 sen"),
        ("reference", "'New' channel,'MYR' currency,3 scale_digits"),
        ("reference", "'New' channel,'USD' currency,2 scale_digits"),
        ("reference", "'New' channel,'MYR' currency,2.2 scale_digits"),
        ("reference", "'New' channel,2 scale_digits"),
        ("reference", "'' channel,'MYR' currency,2 scale_digits"),
    ],
)
def test_invalid_inputs_fail_atomically(src, bad, baseline):
    write(src, bad + ",1 as version")
    with pytest.raises(ValueError, match="invalid|schema drift"):
        apply()
    assert rows(f"select distinct run_id from silver_{src}") == [(baseline[1],)]
    assert rows("select count(*) from reports") == [(1,)]


def test_compound_reference_versions_and_tombstones():
    write(
        "reference",
        "'A:B' channel,'MYR' currency,2 scale_digits,1 as version union all select 'A','MYR',2,1",
    )
    apply()
    write(
        "reference", "'A:B' channel,'MYR' currency,2 as version,'DELETE' as operation"
    )
    apply()
    write("reference", "'A:B' channel,'MYR' currency,2 scale_digits,1 as version")
    apply()
    assert rows(
        "select channel from silver_reference where channel in ('A','A:B')"
    ) == [("A",)]
    assert rows("select count(*) from transaction_changes where outcome='STALE'") == [
        (1,)
    ]
    write("reference", "'A:B' channel,'MYR' currency,2 scale_digits,2 as version")
    with pytest.raises(ValueError, match="conflicting reference"):
        apply()
    write("reference", "'A:B' channel,'MYR' currency,2 scale_digits,3 as version")
    apply()
    assert rows(
        "select count(*) from silver_reference where channel in ('A','A:B')"
    ) == [(2,)]


def test_daily_snapshot_rejects_dangling_merchant(baseline):
    path = p.inbox(DAY) / "merchant_sales.parquet"
    with duckdb.connect() as db:
        db.read_parquet(str(path)).create("sales")
        db.sql("select * replace(999 as merchant_id) from sales").write_parquet(
            str(path)
        )
    with pytest.raises(ValueError, match="broken reference in merchant_sales"):
        p.main("pipeline", DAY)
    assert rows("select distinct run_id from silver_merchant_sales") == [(baseline[1],)]
