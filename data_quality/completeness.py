"""Independent producer controls for versioned Parquet deliveries."""

import hashlib
import json
import os
import re

from ingestion.transaction_delta import KEYS


def unique_keys(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("duplicate manifest field")
    return result


def integer(value, minimum=1):
    return type(value) is int and minimum <= value < 2**63


def parse(raw, day, action):
    doc = json.loads(raw, object_pairs_hook=unique_keys)
    transactions = action == "transaction-delta"
    fields = {"day", "sequence", "sources"}
    if transactions:
        fields.add("expected_payments")
    if (
        not isinstance(doc, dict)
        or set(doc) != fields
        or doc["day"] != day
        or not integer(doc["sequence"])
        or (transactions and not integer(doc["expected_payments"], 0))
    ):
        raise ValueError("invalid manifest fields, business date or counts")
    sources = doc["sources"]
    allowed = KEYS if transactions else {"refunds"}
    if not isinstance(sources, dict) or not sources or set(sources).difference(allowed):
        raise ValueError("invalid manifest sources")
    for src, item in sources.items():
        if (
            not isinstance(item, dict)
            or set(item) != {"rows", "sha256"}
            or not integer(item["rows"])
            or not isinstance(item["sha256"], str)
            or not re.fullmatch("[0-9a-f]{64}", item["sha256"])
        ):
            raise ValueError(f"invalid manifest control for {src}")
    return doc


def digest(text):
    return hashlib.sha256(text.encode()).hexdigest()


def prepare(db, day, batch, action, folder, replay_batch):
    """Retain evidence outside the Silver transaction. Only committed attempts count."""
    db.execute(
        """
        create table if not exists delta_manifests(
            batch varchar primary key, seq bigint, expected_payments bigint,
            document varchar, checksum varchar, is_replay boolean);
        create table if not exists source_checks(
            batch varchar, source varchar, expected_rows bigint, received_rows bigint,
            expected_sha256 varchar, received_sha256 varchar)
    """
    )
    raw = None
    if replay_batch:
        saved = db.execute(
            "select document,checksum from delta_manifests where batch=?",
            [replay_batch],
        ).fetchone()
        if saved:
            raw, checksum = saved
            if digest(raw) != checksum:
                raise ValueError("archived manifest checksum mismatch")
    elif (folder / "manifest.json").exists():
        raw = (folder / "manifest.json").read_text(encoding="utf8")

    doc = parse(raw, day, action) if raw is not None else None
    seq = doc["sequence"] if doc else None
    latest, previous = db.execute(
        """select coalesce(max(seq),0),max(checksum) filter(where seq=?)
           from delta_manifests join audit using(batch)
           where day=? and action=? and state in ('OK','REVIEW') and not is_replay""",
        [seq, day, action],
    ).fetchone()
    if doc is None:
        if latest or os.getenv("REQUIRE_DELTA_MANIFEST", "0") == "1":
            raise ValueError("missing required manifest.json for " + action)
        return None

    canonical = json.dumps(doc, sort_keys=True, separators=(",", ":"))
    checksum = digest(canonical)
    db.execute(
        "insert into delta_manifests values (?,?,?,?,?,?)",
        [
            batch,
            seq,
            doc.get("expected_payments"),
            canonical,
            checksum,
            previous is not None,
        ],
    )
    if previous is not None:
        if previous != checksum:
            raise ValueError(f"conflicting manifest sequence {seq}")
    elif seq != latest + 1:
        raise ValueError(f"manifest sequence gap: expected {latest+1}, received {seq}")
    sources = doc["sources"]
    db.executemany(
        "insert into source_checks values (?,?,?,null,?,null)",
        [(batch, src, item["rows"], item["sha256"]) for src, item in sources.items()],
    )
    if not replay_batch:
        if action == "transaction-delta":
            found = {p.stem for p in folder.glob("*.parquet")}
        else:
            # A standalone snapshot can coexist with the incremental inbox.
            found = {
                "refunds" if p.name == "changes.parquet" else p.stem
                for p in folder.glob("*.parquet")
                if p.name != "refunds.parquet"
            }
        check_set(sources, found)
    return doc


def check_set(sources, found):
    missing = sorted(set(sources) - set(found))
    extra = sorted(set(found) - set(sources))
    if missing or extra:
        raise ValueError(
            f"manifest source mismatch: missing {missing}, unexpected {extra}"
        )


def check_files(db, batch, doc, paths):
    """Compare the archived bytes used for ingestion, including on recovery."""
    check_set(doc["sources"], paths)
    errors = []
    for src, path in paths.items():
        rows = (
            db.read_parquet(str(path), hive_partitioning=False).count("*").fetchone()[0]
        )
        checksum = db.execute(
            "select checksum from files where batch=? and source=?", [batch, src]
        ).fetchone()[0]
        db.execute(
            "update source_checks set received_rows=?,received_sha256=? where batch=? and source=?",
            [rows, checksum, batch, src],
        )
        expected = doc["sources"][src]
        if rows != expected["rows"]:
            errors.append(f"{src} expected {expected['rows']} rows, received {rows}")
        if checksum != expected["sha256"]:
            errors.append(f"{src} checksum mismatch")
    if errors:
        raise ValueError("incomplete delivery: " + ", ".join(errors))


def check_publication(db, batch, result):
    """A delivered change must have one decision, even if pending, stale or replayed."""
    expected, replay = db.execute(
        "select expected_payments,is_replay from delta_manifests where batch=?", [batch]
    ).fetchone()
    if expected is None:
        decisions = "select 'refunds' as source from refund_changes where run_id=?"
    else:
        decisions = "select source from transaction_changes where run_id=?"
    duplicate = db.execute(
        f"""
        select source from source_checks left join (
            select source,count(*) as n from ({decisions}) group by source
        ) using(source) where batch=? and expected_rows<>coalesce(n,0) limit 1
    """,
        [batch, batch],
    ).fetchone()
    if duplicate:
        raise ValueError(f"duplicate change in controlled {duplicate[0]} delivery")
    # A replay can refer to an older payment population. Never reset today's control.
    if expected is not None and not replay:
        pending = db.execute(
            "select payments from pending_counts where run_id=?", [batch]
        ).fetchone()[0]
        published = result[2]
        if expected != published + pending:
            raise ValueError(
                f"expected {expected} active payments, received {published} published and {pending} pending"
            )
