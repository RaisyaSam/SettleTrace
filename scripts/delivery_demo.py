"""Synthetic producer signals. The monitor never generates its own evidence."""

import json
import tempfile
from datetime import datetime
from pathlib import Path

import pipeline as p
from data_quality.delivery import DEFAULT, KL, monitor
from scripts.incremental_example import write_step


def close(root, day, source, deliveries=0, rows=0, last_sequence=0):
    folder = root / "signals" / day
    folder.mkdir(exist_ok=True, parents=True)
    doc = dict(
        day=day,
        source=source,
        deliveries=deliveries,
        rows=rows,
        last_sequence=last_sequence,
    )
    tmp = folder / (source + ".tmp")
    tmp.write_text(json.dumps(doc))
    tmp.replace(folder / (source + ".json"))


def demo():
    day = "2026-06-01"
    p.ROOT.parent.mkdir(parents=True, exist_ok=True)
    p.ROOT = Path(tempfile.mkdtemp(prefix="delivery-", dir=p.ROOT.parent))

    def check(at):
        now = datetime.fromisoformat(at).replace(tzinfo=KL)
        result = monitor(p.ROOT, day, now=now, schedule=DEFAULT)
        print(at, result)
        return result["findings"]

    assert check("2026-06-01T09:15") == [day + "/payments SILENT"]
    write_step(day, "payment", controlled=True)
    p.main("transaction-delta", day)
    close(p.ROOT, day, "merchant_sales", 1, 1, 1)
    for source in set(p.contracts) - {"payments", "merchant_sales"}:
        close(p.ROOT, day, source)
    assert check("2026-06-02T00:14") == [day + "/payments MISSING_EOD"]
    close(p.ROOT, day, "payments", 2, 2, 2)
    assert check("2026-06-02T00:15") == [day + "/payments EOD_MISMATCH"]
    close(p.ROOT, day, "payments", 1, 1, 1)
    assert not check("2026-06-02T00:16")
    print(f"ST_ENV={p.ROOT.name} STORE=file make dashboard")


if __name__ == "__main__":
    demo()
