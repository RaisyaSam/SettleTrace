"""Atomic multi-feed corrections, retries, validation and reconciliation."""

import duckdb
import pytest

import pipeline as p
from scripts.transaction_example import write_changes

DAY = "2026-03-02"
NEXT = "2026-03-03"
TX = DAY + "-0000001"


@pytest.fixture(autouse=True)
def isolate(tmp_path, monkeypatch):
    monkeypatch.setattr(p, "ROOT", tmp_path)
    monkeypatch.setenv("STORE", "file")
    monkeypatch.delenv("BATCH", raising=False)


def baseline():
    p.prepare(DAY, 500)
    return p.main("pipeline", DAY)


def query(statement, *args):
    with duckdb.connect(str(p.ROOT / "bank.db"), read_only=True) as db:
        return db.execute(statement, args).fetchall()


def write(src, sql, day=DAY):
    folder = p.transaction_inbox(day)
    folder.mkdir(parents=True, exist_ok=True)
    with duckdb.connect() as db:
        db.sql(sql).write_parquet(str(folder / (src + ".parquet")))


def apply():
    return p.main("transaction-delta", DAY)


def test_bundle_and_archived_replay_without_inbox(monkeypatch):
    first = baseline()
    write_changes(DAY, 1)
    p.inbox(DAY).rename(p.ROOT / "offline")
    changed = apply()
    assert changed[5:11] == (1, 1, 0, 0, 3, 1)
    assert query("select count(*) from files where batch=?", changed[1]) == [(4,)]
    for src, n in [
        ("gateway", 499),
        ("payments", 499),
        ("settlements", 499),
        ("ledger", 998),
    ]:
        assert query(f"select count(*) from silver_{src} where run_id=?", first[1]) == [
            (n,)
        ]
    assert apply()[2:] == changed[2:]
    (p.ROOT / "offline").rename(p.inbox(DAY))
    write_changes(DAY, 2, correct=True)
    assert apply()[2:] == first[2:]
    p.transaction_inbox(DAY).rename(p.ROOT / "other")
    monkeypatch.setenv("BATCH", changed[1])
    assert p.main("recover")[2:] == first[2:]
    assert query("select checked from reconciliation_runs order by revision") == [
        (500,),
        (1,),
        (0,),
        (1,),
        (0,),
    ]
    assert query(
        "select outcome,count(*) from transaction_changes group by 1 order by 1"
    ) == [("APPLIED", 10), ("REPLAY", 5), ("STALE", 5)]


@pytest.mark.parametrize(
    "src,key,filter_sql,issue",
    [
        ("gateway", "id", "true", "missing transaction"),
        ("ledger", "id,leg", "leg=-1", "unbalanced ledger"),
        ("settlements", "reference_id", "true", "missing settlement"),
        ("payments", "id", "true", "orphan transaction"),
    ],
)
def test_delete_replay_restore(src, key, filter_sql, issue):
    first = baseline()
    original = str(p.inbox(DAY) / (src + ".parquet"))
    rows = f"from read_parquet('{original}') where id='{TX}' and {filter_sql}"
    write(src, f"select {key},2 as version,'DELETE' as operation {rows}")
    deleted = apply()
    assert query(
        "select category from report_exceptions where run_id=?", deleted[1]
    ) == [(issue,)]
    write(src, f"select *,1 as version {rows}")
    assert apply()[2:] == deleted[2:]
    write(src, f"select *,3 as version {rows}")
    assert apply()[2:] == first[2:]
    assert query("select checked from reconciliation_runs order by revision") == [
        (500,),
        (1,),
        (0,),
        (1,),
    ]


def test_reassign_settlement_and_add_second_payout():
    baseline()
    write(
        "settlements",
        f"""select '{DAY}-0000002' id,'S{TX}' reference_id,12500 sen,
                             timestamp '{NEXT} 00:00:05' settled_at,1 as version""",
    )
    report = apply()
    assert report[5:10] == (0, 25000, 1, 1, 2)
    assert query(
        "select checked from reconciliation_runs where run_id=?", report[1]
    ) == [(2,)]


def test_new_payment_adopts_late_refund_and_updates_merchants():
    first = baseline()
    folder = p.refund_inbox(NEXT)
    folder.mkdir(parents=True)
    with duckdb.connect() as db:
        db.sql(
            "select 'new' id,'later' reference_id,5 sen,'REFUND' kind"
        ).write_parquet(str(folder / "refunds.parquet"))
    assert p.main("refunds", NEXT)[9] == 1
    write(
        "payments",
        f"""select 'new' id,1 account_id,3 merchant_id,'Card' channel,100 sen,
    'MYR' currency,'SUCCESS' status,timestamp '{DAY} 22:00:00' event_at,true needs_refund,
    5 refund_due_sen,1 as version""",
    )
    report = apply()
    assert report[2:4] == (501, first[3] + 100)
    assert report[-1].hour == 22
    assert query("select returned from fact where id='new'") == [(5,)]
    assert query(
        "select problems from reports join refund_refreshes using(run_id)"
    ) == [(0,)]
    assert query("select sum(orders),sum(gross) from merchant_daily") == [report[2:4]]
    write("payments", "select 'new' id,2 as version,'DELETE' as operation")
    assert apply()[2:] == first[2:]
    assert query("select count(*) from fact where id='new' and expected is null") == [
        (1,)
    ]
    assert query("select sum(orders),sum(gross) from merchant_daily") == [first[2:4]]


def test_dimension_only_and_identical_version_bump():
    first = baseline()
    original = p.inbox(DAY) / "payments.parquet"
    for version in (1, 2):
        write(
            "payments",
            f"""select * replace(2 as merchant_id,'Card' as channel),{version} as version
            from read_parquet('{original}') where id='{TX}'""",
        )
        report = apply()
        if version == 1:
            updated = report[1]
        assert report[2:] == first[2:]
        assert query("select run_id from payment_revisions") == [(updated,)]
    assert query(
        "select merchant_id,orders from merchant_daily where run_id=? order by 1",
        updated,
    ) == [(1, 6), (2, 8)]
    assert query("select checked from reconciliation_runs order by revision") == [
        (500,),
        (0,),
        (0,),
    ]
    assert query("select distinct run_id from fact") == [(first[1],)]


def test_bad_last_file_rolls_back_then_retry_and_detect_tamper(monkeypatch):
    first = baseline()
    write_changes(DAY, 1)
    write("settlements", "select 's' reference_id,1 as version")
    with pytest.raises(ValueError, match="invalid settlements"):
        apply()
    for table in [
        "silver_gateway",
        "silver_payments",
        "silver_ledger",
        "merchant_daily",
        "payment_revisions",
        "fact",
        "reports",
    ]:
        assert query(f"select distinct run_id from {table}") == [(first[1],)]
    write_changes(DAY, 1)
    batch = apply()[1]
    path = query("select path from files where batch=? and source='gateway'", batch)[0][
        0
    ]
    p.Path(path).write_bytes(b"invalid")
    monkeypatch.setenv("BATCH", batch)
    with pytest.raises(ValueError, match="checksum mismatch"):
        p.main("recover")
    assert query("select count(*) from transaction_changes") == [(5,)]
    assert query("select count(*) from audit where state='FAILED'") == [(2,)]


def test_version_conflict_dedup_and_snapshot_precedence():
    first = baseline()
    record = f"select '{TX}' id,123 sen,'SUCCESS' status,1 as version"
    write("gateway", record + " union all " + record)
    assert apply()[9] == 1
    assert query("select count(*) from transaction_changes") == [(1,)]
    assert p.main("pipeline", DAY)[2:] == first[2:]
    assert apply()[2:] == first[2:]
    write("gateway", record.replace("123", "124"))
    with pytest.raises(ValueError, match="conflicting gateway version"):
        apply()
    write("gateway", record + " union all " + record.replace("123", "125"))
    with pytest.raises(ValueError, match="ambiguous gateway"):
        apply()


@pytest.mark.parametrize(
    "src,sql",
    [
        ("gateway", "select 'x' id,10.4 sen,'SUCCESS' status,1 as version"),
        ("gateway", "select 'x' id,10 sen,'SUCCESS' status,0 as version"),
        (
            "gateway",
            "select 'x' id,10 sen,'SUCCESS' status,1 as version,'DELETE' as operation",
        ),
        (
            "gateway",
            "select 'x' id,10 sen,'SUCCESS' status,1 as version,'UPSERT' as operaton",
        ),
        ("gateway", "select 'x' id,10 sen,'SUCCESS' status,1 as version where false"),
        ("ledger", "select 'x' id,0 leg,10 signed_sen,1 as version"),
        ("ledger", "select 'x' id,-1 leg,-10.2 signed_sen,1 as version"),
        (
            "payments",
            f"select 'x' id,999 account_id,2 merchant_id,'QR' channel,10 sen,'MYR' currency,'SUCCESS' status,date '{DAY}' event_at,false needs_refund,1 as version",
        ),
        (
            "payments",
            f"select 'x' id,1 account_id,2 merchant_id,'QR' channel,10 sen,'MYR' currency,'SUCCESS' status,date '{NEXT}' event_at,false needs_refund,1 as version",
        ),
        (
            "payments",
            f"select 'x' id,1 account_id,2 merchant_id,'QR' channel,10 sen,'MYR' currency,'SUCCESS' status,date '{DAY}' event_at,true needs_refund,11 refund_due_sen,1 as version",
        ),
        (
            "payments",
            f"select '{DAY}-'||lpad(i::varchar,7,'0') id,1 as version,'DELETE' as operation from range(1,52) t(i)",
        ),
    ],
)
def test_invalid_delta_fails_closed(src, sql):
    first = baseline()
    write(src, sql)
    with pytest.raises(ValueError):
        apply()
    assert query("select distinct run_id from silver_payments") == [(first[1],)]
    assert query("select count(*) from reports") == [(1,)]


def test_first_gateway_and_unknown_file():
    write("gateway", "select 'x' id,10 sen,'SUCCESS' status,1 as version")
    assert apply()[9] == 1
    assert query("select category from exceptions") == [("orphan transaction",)]
    assert not p.inbox(DAY).exists()
    write("gateways", "select 1")
    with pytest.raises(ValueError, match="expected transaction delta files"):
        apply()


def test_dashboard_shows_delta_history_and_lineage():
    from streamlit.testing.v1 import AppTest

    baseline()
    write_changes(DAY, 1)
    apply()
    app = AppTest.from_file("dashboard/app.py", default_timeout=30).run()
    app.radio[0].set_value("Financial Reconciliation").run()
    assert not app.exception
    assert [len(t.value) for t in app.dataframe if "record_key" in t.value] == [5]
    app.radio[0].set_value("Data Lineage").run()
    assert not app.exception
    assert any(len(t.value) == 4 and "checksum" in t.value for t in app.dataframe)


def test_migration_and_delete_only_revision():
    first = baseline()
    p.prepare(NEXT, 500)
    other = p.main("pipeline", NEXT)
    with duckdb.connect(str(p.ROOT / "bank.db")) as db:
        db.execute("drop table payment_revisions")
    write("payments", f"select '{DAY}-0000500' id,1 as version,'DELETE' as operation")
    removed = apply()
    assert removed[2] == 499 and removed[-1] < first[-1]
    assert query("select run_id from payment_revisions order by business_date") == [
        (removed[1],),
        (other[1],),
    ]
    assert query(
        "select distinct run_id from silver_payments where business_date=?", DAY
    ) == [(first[1],)]
    assert query("select count(*) from fact where run_id=?", other[1]) == [(500,)]


def test_duplicate_payment_across_dates_rolls_back():
    baseline()
    p.prepare(NEXT, 500)
    p.main("pipeline", NEXT)
    write(
        "payments",
        f"""select '{NEXT}-0000001' id,1 account_id,1 merchant_id,
    'Card' channel,100 sen,'MYR' currency,'SUCCESS' status,date '{DAY}' event_at,
    false needs_refund,1 as version""",
    )
    with pytest.raises(ValueError, match="ambiguous payment id"):
        apply()
    assert query("select count(*) from silver_payments") == [(1000,)]


def test_mixed_inserts_and_deletes_in_one_file():
    baseline()
    write(
        "settlements",
        f"""
        select 'S{TX}' reference_id,null::varchar id,null::bigint sen,
               null::timestamp settled_at,1 as version,'DELETE' as operation
        union all
        select 'new', '{TX}',12500,timestamp '{NEXT} 00:00:02',1,'UPSERT'
    """,
    )
    result = apply()
    assert result[5:11] == (0,) * 6
    assert query("select reference_id from silver_settlements where id=?", TX) == [
        ("new",)
    ]
    assert query(
        "select checked from reconciliation_runs where run_id=?", result[1]
    ) == [(1,)]
