"""Check scheduled producers even if ingestion has never started."""

import fcntl
import json
import os
import re
from contextlib import contextmanager
from datetime import date, datetime, time, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import duckdb

from data_quality.completeness import integer, unique_keys
from data_quality.contracts import contracts

KL = ZoneInfo("Asia/Kuala_Lumpur")
DEFAULT = Path(__file__).with_name("delivery_schedule.json")
HEALTHY = {"WAITING", "ON_TRACK", "CLOSED"}


def clock(value):
    if not isinstance(value, str) or not re.fullmatch(
        r"([01]\d|2[0-3]):[0-5]\d", value
    ):
        raise ValueError("schedule times must use HH:MM")
    return time.fromisoformat(value)


def schedules(path):
    rules = Path(path).read_text(encoding="utf8")
    rules = json.loads(rules, object_pairs_hook=unique_keys)
    if not isinstance(rules, dict) or not rules or set(rules) - contracts.keys():
        raise ValueError("invalid scheduled sources")
    for src, rule in rules.items():
        if not isinstance(rule, dict) or set(rule) != {
            "checkpoints",
            "close_by",
            "grace_minutes",
        }:
            raise ValueError(f"invalid schedule for {src}")
        checkpoints = rule["checkpoints"]
        grace = rule["grace_minutes"]
        close = clock(rule["close_by"])
        if not isinstance(checkpoints, dict) or not integer(grace, 0) or grace >= 1440:
            raise ValueError(f"invalid checkpoints or grace for {src}")
        prior = 0
        for at, target in sorted(checkpoints.items()):
            if clock(at) >= close or not integer(target) or target <= prior:
                raise ValueError(f"invalid checkpoint for {src}")
            prior = target
    return rules


def marker(root, day, source, previous):
    """An accepted close survives inbox cleanup. A replacement is checked again."""
    path = root / "signals" / day.isoformat() / (source + ".json")
    try:
        doc = json.loads(path.read_text(encoding="utf8"), object_pairs_hook=unique_keys)
    except FileNotFoundError:
        return previous
    except ValueError:
        return "INVALID"
    if (
        not isinstance(doc, dict)
        or set(doc) != {"day", "source", "deliveries", "rows", "last_sequence"}
        or doc["day"] != day.isoformat()
        or doc["source"] != source
        or not all(integer(doc[k], 0) for k in ("deliveries", "rows", "last_sequence"))
        or doc["deliveries"] > min(doc["rows"], doc["last_sequence"])
        or (doc["deliveries"] == 0 and (doc["rows"] or doc["last_sequence"]))
    ):
        return "INVALID"
    return json.dumps(doc, sort_keys=True)


def evaluate(day, rule, now, totals, signal):
    grace = timedelta(minutes=rule["grace_minutes"])

    def deadline(at):
        return datetime.combine(day, clock(at), KL) + grace

    target = max(
        (n for at, n in rule["checkpoints"].items() if now >= deadline(at)), default=0
    )
    close = deadline(rule["close_by"])
    deliveries, rows, last_sequence, unverified = totals
    if signal == "INVALID":
        status = "INVALID_EOD"
    elif unverified:
        status = "UNVERIFIED"
    elif signal:
        doc = json.loads(signal)
        expected = (doc["deliveries"], doc["rows"], doc["last_sequence"])
        status = (
            "CLOSED"
            if expected == (deliveries, rows, last_sequence)
            else "EOD_MISMATCH"
        )
    elif not deliveries and (target or now >= close):
        status = "SILENT"
    elif now >= close:
        status = "MISSING_EOD"
    elif deliveries < target:
        status = "BEHIND"
    else:
        status = "ON_TRACK" if deliveries else "WAITING"
    return status, target, close


@contextmanager
def writer(root):
    root.mkdir(exist_ok=True, parents=True)
    with (root / "writer.lock").open("w") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        with duckdb.connect(str(root / "bank.db")) as db:
            db.execute("begin")
            yield db
            db.execute("commit")


def initialize(db):
    db.execute(
        """
        create sequence if not exists delivery_event_id;
        create table if not exists delivery_events(
            event_id bigint default nextval('delivery_event_id'), day date, source varchar,
            changed_at timestamptz, status varchar, incident boolean, transition varchar,
            deliveries bigint, received_rows hugeint, last_sequence bigint,
            required_deliveries bigint, close_due timestamptz, signal varchar,
            notified_at timestamptz);
        create view if not exists producer_status as
            select * from delivery_events
            qualify row_number() over (partition by day,source order by event_id desc)=1;
        create table if not exists delivery_scans(checked_at timestamptz, automatic boolean,
            dates_checked integer, open_findings integer);
    """
    )


def scan_dates(db, today, day):
    if day:
        return [date.fromisoformat(day)]
    # Revisit missed calendar days after scheduler downtime and unresolved older incidents.
    last = db.sql(
        "select max(checked_at) from delivery_scans where automatic"
    ).fetchone()[0]
    start = today - timedelta(days=1)
    if last:
        start = min(start, last.astimezone(KL).date() - timedelta(days=1))
    days = {start + timedelta(days=i) for i in range((today - start).days + 1)}
    days.update(
        d
        for (d,) in db.sql(
            "select distinct day from producer_status where incident"
        ).fetchall()
    )
    return sorted(days)


def evidence(db, dates):
    # A monitor-only warehouse deliberately has no banking audit or Silver tables.
    tables = {row[0] for row in db.sql("show tables").fetchall()}
    if "audit" not in tables:
        return {}
    if "delta_manifests" not in tables:
        legacy = db.execute(
            """
            select distinct day,source from audit join files using(batch)
            where day in (select unnest(?)) and action in ('transaction-delta','refund-delta')
              and state in ('OK','REVIEW')
        """,
            [dates],
        ).fetchall()
        return {key: (0, 0, 0, True) for key in legacy}
    rows = db.execute(
        """
        select day,f.source,count(m.seq),coalesce(sum(c.received_rows),0),
               coalesce(max(m.seq),0),bool_or(m.seq is null)
        from audit a join files f using(batch)
        left join delta_manifests m using(batch)
        left join source_checks c using(batch,source)
        where day in (select unnest(?)) and action in ('transaction-delta','refund-delta')
          and state in ('OK','REVIEW') and not coalesce(m.is_replay,false)
        group by day,f.source
    """,
        [dates],
    ).fetchall()
    return {(d, s): tuple(values) for d, s, *values in rows}


def monitor(root, day=None, *, now=None, schedule=None):
    rules = schedules(schedule or os.getenv("DELIVERY_SCHEDULE") or DEFAULT)
    now = now or datetime.now(KL)
    if now.utcoffset() is None:
        raise ValueError("monitor requires a timezone-aware clock")
    now = now.astimezone(KL)
    findings = []
    with writer(root) as db:
        initialize(db)
        dates = scan_dates(db, now.date(), day)
        received = evidence(db, dates)
        previous = {
            (d, s): tuple(values)
            for d, s, *values in db.execute(
                """
            select day,source,status,deliveries,received_rows,last_sequence,
                   required_deliveries,close_due,signal
            from producer_status where day in (select unnest(?))
        """,
                [dates],
            ).fetchall()
        }
        for d in dates:
            for src, rule in rules.items():
                old = previous.get((d, src))
                signal = marker(root, d, src, old[-1] if old else None)
                totals = received.get((d, src), (0, 0, 0, False))
                status, target, close = evaluate(d, rule, now, totals, signal)
                # A visible first file can be waiting for ingestion or rejected.
                # Do not mistake that for producer silence or a valid empty close.
                if not totals[0] and status in ("SILENT", "CLOSED"):
                    folder, filename = (
                        ("refunds", "changes.parquet")
                        if src == "refunds"
                        else ("transactions", src + ".parquet")
                    )
                    if (root / folder / d.isoformat() / filename).is_file():
                        status = "UNCOMMITTED"
                incident = status not in HEALTHY
                key = f"{d}/{src}"
                if incident:
                    findings.append(f"{key} {status}")
                values = (*totals[:3], target, close, signal)
                if old == (status, *values):
                    continue
                was_open = old is not None and old[0] not in HEALTHY
                transition = "OBSERVED"
                if incident and not was_open:
                    transition = "OPEN"
                elif incident and old[0] != status:
                    transition = "UPDATE"
                elif was_open and not incident:
                    transition = "RESOLVED"
                db.execute(
                    """
                    insert into delivery_events values
                    (default,?,?,?,?,?,?,?,?,?,?,?,?,null)
                """,
                    [d, src, now, status, incident, transition, *values],
                )
        db.execute(
            "insert into delivery_scans values (?,?,?,?)",
            [now, day is None, len(dates), len(findings)],
        )
    return {"dates_checked": len(dates), "findings": findings}


def notify(root, send):
    """The single scheduled notifier retries unacknowledged transitions by stable ID."""
    with writer(root) as db:
        pending = db.sql(
            """
            select event_id,day,source,transition,status from delivery_events
            where transition<>'OBSERVED' and notified_at is null order by event_id
        """
        ).fetchall()
    if pending:
        message = "\n".join(
            f"SettleTrace #{i} {day} {src} {event} {state}"
            for i, day, src, event, state in pending
        )
        send(message)
        with writer(root) as db:
            db.execute(
                "update delivery_events set notified_at=now() where event_id in (select unnest(?))",
                [[r[0] for r in pending]],
            )
