# Build and verification checklist

Use the README quick start. Verification below describes this workstation. Only checked rows have local runtime evidence for their primary path. The original three-DAG results below predate standalone refunds. See the [current five-DAG checks](runbooks/integration.md) and [refund-only verification](runbooks/refunds.md).

- [x] 1 · Repository layout, configuration and [publication boundary](architecture/decisions.md). Inspect the Makefile and run make setup.
- [x] 2 · Deterministic inputs. Run make demo and check the exact total and two RM125 rows with tests/test_bank.py. Three 100,000-payment dates also ran.
- [x] 3 · MinIO compiled from the pinned source release and ran under Colima on macOS arm64. All 19 objects matched their SHA-256 filenames. The demo and two recoveries also passed using the host SDK against MinIO.
- [x] 4 · DuckDB and dbt. Both initial and incremental make models builds passed five nodes including four tests. Source freshness passed. Compare the dbt projection with make benchmark.
- [x] 5 · Reconciliation. Run make test. The mystery, correction and repeat produced the expected counts and monetary values. Additional fault tests exercise the individual rules.
- [x] 6 · Airflow 2.10.5 imported all three DAGs. All 18 tasks completed against live MinIO with make integration. The callback test mocks HTTP delivery and checks retry configuration. No external notification was sent.
- [x] 7 · All ten parameterized incident exercises and recovery checks passed. See incidents/README.md. SQL and Pytest implement the data checks directly to keep one rule engine.
- [x] 8 · All eight Streamlit pages passed AppTest navigation. Two pages were captured using Chrome. For new screenshots install Playwright in the virtual environment, have Chrome available and run .venv/bin/python scripts/capture.py against a running demo.
- [x] 9 · Local Pytest covers reconciliation, replay and dashboard navigation. The [hosted workflow](https://github.com/RaisyaSam/SettleTrace/actions/workflows/validate.yml) runs these tests, dbt and Docker integration. Optional Snowflake and AWS paths remain untested.
- [x] 10 · README, banner, screenshots, incident playbook, benchmark and recording plan included. Review the MIT license choice before publishing.

A separate Airflow standalone scheduler run on Colima completed the 2026-03-05 backfill with 100,000 payments, zero exceptions and zero net discrepancy. The scheduler test used an isolated ST_ENV. Both the initial integration run and a repeat using cached images passed.
