import os, time

os.environ.update(ST_ENV="benchmark", STORE="file")
from pipeline import main

for i in range(1, 4):
    day = f"2026-04-0{i}"
    main("generate", day)
    t = time.perf_counter()
    main("pipeline", day)
    print(day, time.perf_counter() - t)
import subprocess
from pipeline import ROOT
import duckdb


def build(full):
    args = [".venv/bin/dbt", "run", "--project-dir", "dbt", "--profiles-dir", "dbt"]
    t = time.perf_counter()
    subprocess.run(args + (["--full-refresh"] if full else []), check=True)
    print("full" if full else "incremental", time.perf_counter() - t)
    with duckdb.connect(str(ROOT / "bank.db")) as c:
        return c.sql("select * from channel_daily order by 1,3").fetchall()


build(True)
main("pipeline", day)
assert build(False) == build(True)
