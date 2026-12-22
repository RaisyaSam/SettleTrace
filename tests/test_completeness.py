"""Producer controls stay independent of snapshots and the consumer inbox."""

import hashlib
import json

import duckdb
import pytest

import pipeline as p
from data_quality.completeness import parse
from scripts.incremental_example import write_step

DAY = "2026-06-01"
TX = "transaction-delta"
REF = "refund-delta"


@pytest.fixture(autouse=True)
def isolate(tmp_path, monkeypatch):
    monkeypatch.setattr(p, "ROOT", tmp_path)
    monkeypatch.setenv("STORE", "file")
    monkeypatch.delenv("REQUIRE_DELTA_MANIFEST", raising=False)
    monkeypatch.delenv("BATCH", raising=False)


def rows(query, *args):
    with duckdb.connect(str(p.ROOT / "bank.db"), read_only=True) as db:
        return db.execute(query, args).fetchall()


def sample(step):
    write_step(DAY, step, controlled=True)
    folder = p.refund_inbox(DAY) if step == "refund" else p.transaction_inbox(DAY)
    return folder / "manifest.json"


@pytest.mark.parametrize("step,action", [("payment", TX), ("refund", REF)])
def test_absent_bundle_detected_from_manifest_alone(step, action):
    path = sample(step)
    for file in path.parent.glob("*.parquet"):
        file.rename(file.with_suffix(".missing"))
    assert p.daily_action(DAY) == action
    with pytest.raises(ValueError, match="missing"):
        p.main("pipeline", DAY)
    assert rows("select state from audit") == [("FAILED",)]
    assert rows("select count(received_rows) from source_checks") == [(0,)]
    assert not p.inbox(DAY).exists()


def test_declared_sources_and_counts_required_before_publish():
    path = sample("payment")
    doc = json.loads(path.read_text())
    original = path.read_text()
    doc["sources"]["payments"]["rows"] = 2
    path.write_text(json.dumps(doc))
    with pytest.raises(ValueError, match="payments expected 2 rows, received 1"):
        p.main(TX, DAY)
    assert rows(
        "select expected_rows,received_rows from source_checks where source='payments'"
    ) == [(2, 1)]
    del doc["sources"]["payments"]
    path.write_text(json.dumps(doc))
    with pytest.raises(ValueError, match="unexpected .*payments"):
        p.main(TX, DAY)
    path.write_text(original)
    assert p.main(TX, DAY)[2] == 0
    assert rows("select count(*) from reports") == [(1,)]
    assert rows("select count(*) from pending_records") == [(2,)]


def test_unknown_refund_file_blocks_delivery_but_snapshot_can_coexist():
    folder = sample("refund").parent
    extra = folder / "second.parquet"
    extra.write_bytes((folder / "changes.parquet").read_bytes())
    with pytest.raises(ValueError, match="unexpected .*second"):
        p.main(REF, DAY)
    extra.rename(folder / "refunds.parquet")
    p.main(REF, DAY)
    assert rows("select count(*) from silver_refunds") == [(1,)]
    assert rows("select count(*) from silver_refund_only") == [(0,)]


def test_same_size_substitution_and_duplicate_refund():
    path = sample("refund")
    parquet = path.parent / "changes.parquet"
    original = parquet.read_bytes()
    with duckdb.connect() as db:
        valid = "select 'p' id, 'r' reference_id, 100 sen, 'REFUND' kind"
        db.sql(valid).write_parquet(str(parquet))
        with pytest.raises(ValueError, match="refunds checksum mismatch"):
            p.main(REF, DAY)
        db.sql(valid + " union all " + valid).write_parquet(str(parquet))
    doc = json.loads(path.read_text())
    doc["sources"]["refunds"] = {
        "rows": 2,
        "sha256": hashlib.sha256(parquet.read_bytes()).hexdigest(),
    }
    path.write_text(json.dumps(doc))
    with pytest.raises(ValueError, match="duplicate change"):
        p.main(REF, DAY)
    assert rows(
        "select count(*) from information_schema.tables where table_name='refund_changes'"
    ) == [(0,)]
    sample("refund")
    assert parquet.read_bytes() == original
    result = p.main(REF, DAY)
    path.parent.rename(p.ROOT / "offline")
    assert p.main(REF, DAY, replay_batch=result[1])[2:] == result[2:]
    assert rows("select count(*) from silver_refunds") == [(1,)]


def test_sequence_gap_conflict_and_uncontrolled_downgrade(monkeypatch):
    path = sample("payment")
    original = path.read_text()
    path.unlink()
    monkeypatch.setenv("REQUIRE_DELTA_MANIFEST", "1")
    with pytest.raises(ValueError, match="missing required"):
        p.main(TX, DAY)
    monkeypatch.delenv("REQUIRE_DELTA_MANIFEST")
    doc = json.loads(original)
    path.write_text(json.dumps(dict(doc, sequence=2)))
    with pytest.raises(ValueError, match="sequence gap"):
        p.main(TX, DAY)
    path.write_text(original)
    p.main(TX, DAY)
    path.write_text(json.dumps(dict(doc, expected_payments=2)))
    with pytest.raises(ValueError, match="conflicting manifest"):
        p.main(TX, DAY)
    path.unlink()
    with pytest.raises(ValueError, match="missing required"):
        p.main(TX, DAY)
    path.write_text(json.dumps(doc, sort_keys=True))
    p.main(TX, DAY)
    assert rows(
        "select is_replay from delta_manifests join audit using(batch) where state='REVIEW' order by started"
    ) == [(False,), (True,)]
    other = "2026-06-02"
    write_step(other, "payment", controlled=True)
    p.main(TX, other)
    assert rows("select count(*) from pending_records") == [(4,)]


def test_population_mismatch_rolls_back_release_and_sequence():
    sample("payment")
    p.main(TX, DAY)
    path = sample("complete")
    original = path.read_text()
    path.write_text(json.dumps(dict(json.loads(original), expected_payments=2)))
    with pytest.raises(ValueError, match="expected 2 active payments"):
        p.main(TX, DAY)
    assert rows("select count(*) from reports") == [(1,)]
    assert rows("select count(*) from pending_records") == [(2,)]
    assert rows("select count(*) from silver_accounts") == [(0,)]
    assert rows("select count(*) from deferred_releases") == [(0,)]
    path.write_text(original)
    assert p.main(TX, DAY)[2] == 1
    assert rows("select count(*) from deferred_releases") == [(2,)]


def test_all_sources_dashboard_and_old_replay_after_delete(monkeypatch):
    from streamlit.testing.v1 import AppTest

    sample("payment")
    original = p.main(TX, DAY)
    app = AppTest.from_file("dashboard/app.py", default_timeout=30).run()

    def check(value):
        app.radio[0].set_value("Data Quality").run()
        assert not app.exception
        assert {m.label: m.value for m in app.metric}["Payment completeness"] == value
        assert any("checksum_ok" in frame.value for frame in app.dataframe)

    check("0.00%")
    sample("complete")
    p.main(TX, DAY)
    sample("refund")
    p.main(REF, DAY)
    check("100.00%")
    assert rows(
        "select count(distinct source),sum(received_rows) from source_checks where received_rows=expected_rows and expected_sha256=received_sha256"
    ) == [(9, 10)]
    sample("withdraw")
    p.main(TX, DAY)
    p.transaction_inbox(DAY).rename(p.ROOT / "offline")
    monkeypatch.setenv("BATCH", original[1])
    assert p.main("recover")[2] == 0
    check("0 of 0")
    assert rows(
        "select checked from reconciliation_runs order by revision desc limit 1"
    ) == [(0,)]
    with duckdb.connect(str(p.ROOT / "bank.db")) as db:
        db.execute(
            "update delta_manifests set document='{}' where batch=?", [original[1]]
        )
    with pytest.raises(ValueError, match="archived manifest checksum"):
        p.main("recover")


@pytest.mark.parametrize(
    "bad",
    [
        {"day": "2026-06-02"},
        {"sequence": 0},
        {"sequence": True},
        {"sequence": 2**63},
        {"expected_payments": -1},
        {"expected_payments": 1.0},
        {"sources": {}},
        {"sources": {"refunds": {"rows": 1, "sha256": "f" * 64}}},
        {"sources": {"accounts": {"rows": True, "sha256": "f" * 64}}},
        {"sources": {"accounts": {"rows": 1, "sha256": "short"}}},
        {"extra": 1},
    ],
)
def test_contract_rejects_malformed_controls(bad):
    doc = dict(
        day=DAY,
        sequence=1,
        expected_payments=0,
        sources={"accounts": {"rows": 1, "sha256": "f" * 64}},
    )
    with pytest.raises(ValueError, match="invalid manifest"):
        parse(json.dumps({**doc, **bad}), DAY, TX)


def test_no_silent_duplicate_json_keys():
    with pytest.raises(ValueError, match="duplicate manifest"):
        parse('{"sources":{"payments":1,"payments":2}}', DAY, TX)
