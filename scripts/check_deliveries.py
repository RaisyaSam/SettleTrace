"""Report open delivery findings for cron and operator checks."""

import json
import os

import pipeline
from data_quality.delivery import monitor

if __name__ == "__main__":
    result = monitor(pipeline.ROOT, os.getenv("DAY") or None)
    print(json.dumps(result))
    raise SystemExit(1 if result["findings"] else 0)
