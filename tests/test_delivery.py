"""Independent clocks, missing producers, verified closes and alert recovery."""

import json
from datetime import datetime, timezone
from unittest.mock import Mock

import duckdb
import pytest

import pipeline as p
from data_quality import delivery as d
from scripts.delivery_demo import close
from scripts.incremental_example import write_step

DAY = "2026-06-01"
NEXT = "2026-06-02"


@pytest.fixture(autouse=True)
def isolate(tmp_path, monkeypatch):
    monkeypatch.setattr(p, "ROOT", tmp_path)
    monkeypatch.setenv("STORE", "file")
    monkeypatch.delenv("REQUIRE_DELTA_MANIFEST", raising=False)
    monkeypatch.delenv("DELIVERY_SCHEDULE", raising=False)


def query(sql):
    with duckdb.connect(str(p.ROOT / "bank.db"), read_only=True) as db:
        return db.sql(sql).fetchall()


def check(at, day=DAY):
    return d.monitor(p.ROOT, day, now=datetime.fromisoformat(at).replace(tzinfo=d.KL))[
        "findings"
    ]


def state(source):
    return dict(query(f"select source,status from producer_status where day='{DAY}'"))[
        source
    ]


def test_cold_start_deadline_grace_and_utc():
    assert check(DAY + "T09:14:59") == []
    at = datetime(2026, 6, 1, 1, 15, tzinfo=timezone.utc)
    result = d.monitor(p.ROOT, DAY, now=at)
    assert result["findings"] == [DAY + "/payments SILENT"]
    assert d.monitor(p.ROOT, DAY, now=at) == result
    assert query("select count(*) from delivery_events where transition='OPEN'") == [
        (1,)
    ]
    assert query("select count(*) from producer_status") == [(9,)]
    assert query(
        "select count(*) from information_schema.tables where table_name in ('audit','reports','fact')"
    ) == [(0,)]
    assert not p.inbox(DAY).exists() and not p.transaction_inbox(DAY).exists()


def test_late_delivery_replay_unrelated_sequence_and_recovery():
    check(DAY + "T09:15")
    write_step(DAY, "payment", controlled=True)
    original = p.main("transaction-delta", DAY)
    assert check(DAY + "T09:16") == []
    write_step(DAY, "complete", controlled=True)
    p.main("transaction-delta", DAY)
    p.main("transaction-delta", DAY, replay_batch=original[1])
    assert check(DAY + "T17:15") == [DAY + "/payments BEHIND"]
    assert query(
        "select deliveries,received_rows,last_sequence from producer_status where source='payments'"
    ) == [(1, 1, 1)]
    assert query(
        "select deliveries,received_rows,last_sequence from producer_status where source='ledger'"
    ) == [(1, 2, 2)]
    close(p.ROOT, DAY, "ledger", 1, 2, 1)
    check(DAY + "T17:16")
    assert state("ledger") == "EOD_MISMATCH"
    close(p.ROOT, DAY, "ledger", 1, 2, 2)
    write_step(DAY, "withdraw", controlled=True)
    p.main("transaction-delta", DAY)
    assert check(DAY + "T17:17") == []
    assert state("ledger") == "CLOSED"
    assert query(
        "select transition from delivery_events where source='payments' order by event_id"
    ) == [("OPEN",), ("RESOLVED",), ("OPEN",), ("RESOLVED",)]


def test_midnight_zero_change_and_late_correction():
    check(NEXT + "T00:13:59")
    assert state("refunds") == "WAITING"
    assert len(check(NEXT + "T00:14")) == 9
    close(p.ROOT, DAY, "refunds")
    check(NEXT + "T00:15")
    assert state("refunds") == "CLOSED"
    (p.ROOT / "signals" / DAY / "refunds.json").unlink()
    check(NEXT + "T00:16")
    assert state("refunds") == "CLOSED"
    write_step(DAY, "refund", controlled=True)
    p.main("refund-delta", DAY)
    check(NEXT + "T00:17")
    assert state("refunds") == "EOD_MISMATCH"
    close(p.ROOT, DAY, "refunds", 1, 1, 1)
    check(NEXT + "T00:18")
    assert state("refunds") == "CLOSED"


def test_no_final_signal_missing_tail_and_wrong_row_total():
    write_step(DAY, "refund", controlled=True)
    p.main("refund-delta", DAY)
    check(NEXT + "T00:14")
    assert state("refunds") == "MISSING_EOD"
    for deliveries, rows, seq in [(2, 2, 2), (1, 2, 1), (1, 1, 2)]:
        close(p.ROOT, DAY, "refunds", deliveries, rows, seq)
        check(NEXT + "T00:15")
        assert state("refunds") == "EOD_MISMATCH"
    close(p.ROOT, DAY, "refunds", 1, 1, 1)
    check(NEXT + "T00:16")
    assert state("refunds") == "CLOSED"


def test_failed_delivery_never_counts_and_legacy_is_unverified():
    write_step(DAY, "payment", controlled=True)
    path = p.transaction_inbox(DAY) / "manifest.json"
    doc = json.loads(path.read_text())
    doc["expected_payments"] = 2
    path.write_text(json.dumps(doc))
    with pytest.raises(ValueError, match="active payments"):
        p.main("transaction-delta", DAY)
    check(DAY + "T09:15")
    assert state("payments") == "UNCOMMITTED"
    path.unlink()
    p.main("transaction-delta", DAY)
    close(p.ROOT, DAY, "payments")
    check(DAY + "T09:16")
    assert state("payments") == "UNVERIFIED"


@pytest.mark.parametrize(
    "bad",
    [
        {"day": NEXT},
        {"source": "merchants"},
        {"deliveries": False},
        {"rows": -1},
        {"last_sequence": 1},
        {"unknown": 0},
    ],
)
def test_invalid_markers_do_not_clear_silence(bad):
    close(p.ROOT, DAY, "payments")
    path = p.ROOT / "signals" / DAY / "payments.json"
    path.write_text(json.dumps({**json.loads(path.read_text()), **bad}))
    assert check(DAY + "T09:20") == [DAY + "/payments INVALID_EOD"]


def test_duplicate_fields_and_malformed_json_require_repair():
    close(p.ROOT, DAY, "payments")
    path = p.ROOT / "signals" / DAY / "payments.json"
    for raw in ['{"rows":0,"rows":0}', "{"]:
        path.write_text(raw)
        assert check(DAY + "T09:20") == [DAY + "/payments INVALID_EOD"]
    close(p.ROOT, DAY, "payments")
    assert check(DAY + "T09:21") == []


def test_notify_retries_persist_transitions_without_repeated_alerts():
    check(DAY + "T09:15")
    send = Mock(side_effect=TimeoutError)
    with pytest.raises(TimeoutError):
        d.notify(p.ROOT, send)
    send.side_effect = None
    check(DAY + "T09:16")
    d.notify(p.ROOT, send)
    d.notify(p.ROOT, send)
    assert send.call_count == 2
    assert send.call_args_list[0] == send.call_args_list[1]
    assert "payments OPEN SILENT" in send.call_args.args[0]
    close(p.ROOT, DAY, "payments")
    check(DAY + "T09:17")
    d.notify(p.ROOT, send)
    assert send.call_count == 3
    assert "payments RESOLVED CLOSED" in send.call_args.args[0]


def test_scheduler_gap_and_old_open_days(monkeypatch):
    file = p.ROOT / "custom.json"
    file.write_text(
        json.dumps(
            {
                "payments": {
                    "checkpoints": {"08:00": 1},
                    "close_by": "23:30",
                    "grace_minutes": 0,
                }
            }
        )
    )
    monkeypatch.setenv("DELIVERY_SCHEDULE", str(file))
    check(DAY + "T08:00", None)
    check("2026-06-04T08:00", None)
    assert query("select count(*) from producer_status where incident") == [(5,)]
    close(p.ROOT, DAY, "payments")
    check("2026-06-05T08:00", None)
    assert state("payments") == "CLOSED"
    assert query("select count(*) from producer_status where day='2026-06-02'") == [
        (1,)
    ]


@pytest.mark.parametrize(
    "change",
    [
        {"close_by": "24:00"},
        {"checkpoints": {"10:00": 2, "12:00": 1}},
        {"grace_minutes": True},
        {"checkpoints": {"23:59": 1}},
        {"bad": 1},
    ],
)
def test_invalid_schedule_fails_before_writing(change):
    path = p.ROOT / "bad.json"
    rule = {"checkpoints": {}, "close_by": "23:59", "grace_minutes": 5}
    path.write_text(json.dumps({"payments": {**rule, **change}}))
    with pytest.raises(ValueError):
        d.monitor(p.ROOT, schedule=path)
    assert not (p.ROOT / "bank.db").exists()


def test_dashboard_has_health_even_when_no_ingestion_has_ever_run():
    from streamlit.testing.v1 import AppTest

    check(DAY + "T09:15")
    app = AppTest.from_file("dashboard/app.py", default_timeout=30).run()
    for page in app.radio[0].options:
        app.radio[0].set_value(page).run()
        assert not app.exception
        assert "1 open producer" in app.warning[0].value
    app.radio[0].set_value("Pipeline Health").run()
    assert app.dataframe[0].value.status.tolist()[0] == "SILENT"
    write_step(NEXT, "refund", controlled=True)
    p.main("refund-delta", NEXT)
    app.selectbox[0].set_value(DAY).run()
    assert not app.exception
