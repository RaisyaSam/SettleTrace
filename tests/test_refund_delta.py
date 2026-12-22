"""Incremental refund deliveries, including out-of-order recovery."""

import duckdb
import pytest

import pipeline as p

PAY = "2026-03-31"
DAY = "2026-04-01"
TX = PAY + "-0000202"


@pytest.fixture(autouse=True)
def isolated(tmp_path, monkeypatch):
    monkeypatch.setattr(p, "ROOT", tmp_path)
    monkeypatch.setenv("STORE", "file")
    monkeypatch.delenv("BATCH", raising=False)


def query(sql, *args):
    with duckdb.connect(str(p.ROOT / "bank.db"), read_only=True) as db:
        return db.execute(sql, args).fetchall()


def write(sql, day=DAY, filename="changes.parquet"):
    path = p.refund_inbox(day) / filename
    path.parent.mkdir(exist_ok=True, parents=True)
    with duckdb.connect() as db:
        db.sql(sql).write_parquet(str(path))


def change(ref, sen, version=1, feed="STANDALONE", tx=TX):
    if sen is None:
        return f"('{tx}','{ref}',NULL,NULL,{version},'DELETE','{feed}')"
    return f"('{tx}','{ref}',{sen},'REFUND',{version},'UPSERT','{feed}')"


def apply(*rows, day=DAY):
    write(
        "select * from (values "
        + ",".join(rows)
        + ") t(id,reference_id,sen,kind,version,operation,feed)",
        day,
    )
    return p.main("refund-delta", day)


def payment():
    p.prepare(PAY, 210)
    path = p.inbox(PAY) / "refunds.parquet"
    with duckdb.connect() as db:
        db.read_parquet(str(path)).create("src")
        db.execute("delete from src where id=?", [TX])
        db.table("src").write_parquet(str(path))
    p.main("pipeline", PAY)


def totals():
    return query(
        "select refunds,returned,problems from fact join reports using(run_id) where id=?",
        TX,
    )


def test_small_files_preserve_omitted_rows_and_original_lineage():
    payment()
    write(f"select '{TX}' id,'one' reference_id,10000 sen,'REFUND' kind")
    first = p.main("refund-delta", DAY)
    assert totals() == [(1, 10000, 1)]
    second = apply(change("two", 13246), change("two", 13246))
    assert totals() == [(2, 23246, 0)]
    assert query("select reference_id,run_id from silver_refund_only order by 1") == [
        ("one", first[1]),
        ("two", second[1]),
    ]
    assert not p.inbox(DAY).exists()
    assert not (p.refund_inbox(DAY) / "refunds.parquet").exists()
    assert query("select count(*) from fact") == [(210,)]
    assert query("select count(*) from refund_refreshes") == [(2,)]


def test_correct_delete_stale_restore_and_archived_recovery(monkeypatch):
    payment()
    first = apply(change("a", 10000), change("b", 13000))
    apply(change("b", 13246, 2))
    assert totals() == [(2, 23246, 0)]
    apply(change("a", None, 3))
    assert totals() == [(1, 13246, 1)]
    apply(change("a", 9800, 2), change("b", 13246, 2))
    assert totals() == [(1, 13246, 1)]
    # The inbox now contains an unrelated change. Recovery must use the old file.
    write("select 'other' id,'unexpected' reference_id,1 sen,'REFUND' kind")
    monkeypatch.setenv("BATCH", first[1])
    replay = p.main("recover")
    assert query(
        "select count(distinct checksum) from files where batch in (?,?)",
        first[1],
        replay[1],
    ) == [(1,)]
    assert query("select reference_id from silver_refund_only") == [("b",)]
    assert query("select count(*) from refund_refreshes") == [(3,)]
    apply(change("a", 10000, 4))
    assert totals() == [(2, 23246, 0)]


def test_cold_start_withdrawal_and_payment_backfill():
    apply(change("first", None, 3))
    apply(change("first", 1, 1))
    assert query("select count(*) from silver_refund_only") == [(0,)]
    orphan = apply(change("first", 23246, 4))
    assert orphan[9] == 1
    payment()
    assert totals() == [(1, 23246, 0)]
    assert query("select count(*) from fact where business_date=?", DAY) == [(0,)]


def test_snapshot_boundary_and_empty_patch():
    payment()
    write(
        f"select '{TX}' id,'original' reference_id,10000 sen,'REFUND' kind",
        filename="refunds.parquet",
    )
    p.main("refunds", DAY)
    apply(change("extra", 13246))
    assert totals() == [(2, 23246, 0)]
    write("select 'empty' id,'empty' reference_id,1 sen,'REFUND' kind where false")
    p.main("refund-delta", DAY)
    assert totals() == [(2, 23246, 0)]
    p.main("refunds", DAY)
    apply(change("extra", 13246))
    assert totals() == [(1, 10000, 1)]
    apply(change("extra", 13246, 2))
    assert totals() == [(2, 23246, 0)]


def test_daily_correction_reuses_committed_payment_sources():
    p.prepare(PAY, 210)
    initial = p.main("pipeline", PAY)
    (p.inbox(PAY) / "refunds.parquet").unlink()
    ref = "R2-" + TX
    apply(change(ref, 11622, feed="DAILY"), day=PAY)
    assert totals() == [(2, 23245, 1)]
    apply(change(ref, 11623, 2, "DAILY"), day=PAY)
    assert totals() == [(2, 23246, 0)]
    assert query("select distinct run_id from silver_payments") == [(initial[1],)]
    assert query(
        "select run_id from silver_refunds where reference_id=?", "R" + TX
    ) == [(initial[1],)]
    assert query("select count(*) from silver_refund_only") == [(0,)]


@pytest.mark.parametrize(
    "row",
    [
        change("a", 101),
        change("a", 100, 2, tx="another"),
        change("b", 0),
        change("b", 1.5),
        change("b", 1, 0),
        change("b", 1, 1.5),
        change("b", 1, feed="UNKNOWN"),
        change("b", 1).replace("UPSERT", "DROP"),
        change("b", 1).replace("UPSERT", "DELETE"),
        change("b", 1).replace("REFUND", "MISC"),
    ],
)
def test_bad_delta_fails_atomically(row):
    apply(change("a", 100))
    with pytest.raises(ValueError):
        apply(change("good", 50), row)
    assert query("select reference_id,sen from silver_refund_only") == [("a", 100)]
    assert query("select count(*) from audit where state='FAILED'") == [(1,)]
    assert query("select count(*) from reports") == [(1,)]
    assert query("select count(*) from refund_changes") == [(1,)]


def test_conflicting_references_and_rollback(monkeypatch):
    from reconciliation import publication

    payment()
    apply(change("a", 10000))
    with pytest.raises(ValueError, match="ambiguous"):
        apply(change("b", 1), change("b", 2))
    with pytest.raises(ValueError, match="conflicting refund reference"):
        apply(change("a", 1), day="2026-04-02")
    original = publication.report

    def interrupt(db, day, batch, sla):
        result = original(db, day, batch, sla)
        if str(day) == PAY:
            raise RuntimeError("interrupted refresh")
        return result

    with monkeypatch.context() as m:
        m.setattr(publication, "report", interrupt)
        with pytest.raises(RuntimeError, match="interrupted"):
            apply(change("b", 13246))
    assert totals() == [(1, 10000, 1)]
    assert query("select count(*) from refund_changes") == [(1,)]
    apply(change("b", 13246))
    assert totals() == [(2, 23246, 0)]


def test_delta_dashboard():
    from streamlit.testing.v1 import AppTest

    payment()
    apply(change("a", 23246))
    app = AppTest.from_file("dashboard/app.py", default_timeout=30).run()
    assert not app.exception
    app.radio[0].set_value("Recovery History").run()
    assert [b.label for b in app.button] == ["Replay latest archived refund changes"]
    app.button[0].click().run()
    assert not app.exception
    changes = next(t.value for t in app.dataframe if "outcome" in t.value)
    assert changes.outcome.tolist() == ["REPLAY", "APPLIED"]
    assert totals() == [(1, 23246, 0)]


def test_damaged_archive_cannot_fall_back_to_current_inbox(monkeypatch):
    from pathlib import Path

    original = apply(change("a", 100))
    path = Path(query("select path from files where batch=?", original[1])[0][0])
    path.write_bytes(b"damaged test archive")
    write("select 'other' id,'unexpected' reference_id,1 sen,'REFUND' kind")
    monkeypatch.setenv("BATCH", original[1])
    with pytest.raises(ValueError, match="checksum mismatch"):
        p.main("recover")
    assert query("select reference_id from silver_refund_only") == [("a",)]
    assert query("select count(*) from refund_changes") == [(1,)]


def test_misspelled_controls_and_daily_refund_first():
    write("select 'test' id,'a' reference_id,1 sen,'REFUND' kind,'DELETE' operaton")
    with pytest.raises(ValueError, match="schema drift"):
        p.main("refund-delta", DAY)
    assert apply(change("a", 1, feed="DAILY"))[9] == 1
    assert query("select state from audit order by started") == [
        ("FAILED",),
        ("REVIEW",),
    ]
    assert query("select reference_id from silver_refunds") == [("a",)]
    assert not p.inbox(DAY).exists()


def test_recovery_by_automatic_report_uses_original_patch(monkeypatch):
    original = apply(change("a", 23246))
    payment()
    refreshed = query(
        "select run_id from refund_refreshes where source_batch=?", original[1]
    )[0][0]
    write("select 'other' id,'unexpected' reference_id,1 sen,'REFUND' kind")
    monkeypatch.setenv("BATCH", refreshed)
    p.main("recover")
    assert query("select reference_id from silver_refund_only") == [("a",)]
    assert query("select outcome from refund_changes order by outcome") == [
        ("APPLIED",),
        ("REPLAY",),
    ]
