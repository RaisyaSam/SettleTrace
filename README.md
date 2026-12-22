![SettleTrace by Raisya Sam · Payment reconciliation and data reliability](assets/banner.png)

# SettleTrace

**10,000 payments. 10,000 settlements. RM0.00 net difference. Would you sign off?**

I built SettleTrace to investigate what matching totals can hide. This synthetic Malaysian banking platform traces each payment across gateway, settlement and ledger records, then tests whether a corrected batch can be replayed safely.

[Start from changes alone](#start-from-changes-alone) · [Run the investigation](#run-the-investigation) · [Read the matching SQL](reconciliation/check.sql) · [Explore incidents](docs/incidents/README.md) · [Inspect the tests](tests/test_bank.py) · [Verification log](docs/progress.md)

## The RM0.00 Mystery

A payment processor owes RM4,506,760.43 for the day. The report matches that figure exactly. Grouping settlement references by bank transaction reveals what the totals concealed.

| Payment on 1 March 2026 | Expected | Received | Difference |
|---|---:|---:|---:|
| 2026-03-01-0000001 | RM125.00 | RM0.00 | −RM125.00 |
| 2026-03-01-0000002 | RM125.00 | RM250.00 | +RM125.00 |
| **Combined** | **RM250.00** | **RM250.00** | **RM0.00** |

The sum of absolute differences is **RM250.00**. This measures gross exposure across the two records. It does not imply a realized loss. Removing duplicate rows by payment ID would hide the second payout. SettleTrace retains both distinct settlement references.

![SettleTrace dashboard showing two settlement exceptions despite a zero net difference](screenshots/overview.png)

### What if the ledger balances too?

A debit of RM100 and a credit of −RM100 balance perfectly. For an RM125 payment, the ledger still understates the principal by RM25. SettleTrace checks the direction of each leg and compares the posted amount with the payment. Refunds have their own control because a customer can be owed only part of the purchase price.

### Two refunds or one duplicate?

In the demo, search for **`2026-03-01-0000202`** in **Exception Investigation**. The customer paid RM697.38. The bank approved RM232.46, returned as two equal instalments with different references. Both count.

| Return records | Total returned | Difference from approval | Result |
|---|---:|---:|---|
| RM116.23 + RM116.23 | RM232.46 | RM0.00 | Matched |
| Only the first instalment | RM116.23 | −RM116.23 | Refund amount mismatch |
| Both plus a new RM116.23 reference | RM348.69 | +RM116.23 | Double refund |

An identical delivery of an existing reference counts once. The payment and settlement remain RM697.38 throughout. [Inspect the contract, SQL example and recovery steps](docs/architecture/model.md#partial-refunds).

### When the second instalment crosses month-end

On 31 March the bank has returned RM116.23 of an approved RM232.46. The second RM116.23 arrives in the 1 April file. SettleTrace automatically updates the March report from **REVIEW** to **OK** and preserves the original shortfall for audit. April records the delivery without creating an orphan or counting the payment twice.

After setup, try the isolated filesystem demo.

```sh
make refund-demo
ST_ENV=refund-demo STORE=file make dashboard
```

Select **2026-03-31 → Data Lineage** and search for `2026-03-31-0000202`. Compare both delivery dates, references and file checksums. **Recovery History** shows the first report and the automatic refresh. [How corrections and backfills work](docs/architecture/model.md#cross-date-refunds) · [Allocation SQL](reconciliation/refunds.sql) · [Regression tests](tests/test_cross_date.py)

### What if only the refund file arrives?

A refund can arrive on a day with no new payments. SettleTrace accepts a single Parquet file, checks it against the daily feed and updates affected payment reports. The month-end example below delivers the second RM116.23 without creating an April payment, settlement or ledger entry.

```sh
make refund-only-demo
ST_ENV=refund-only-demo STORE=file make dashboard
```

Open **1 April → Executive Overview** for the delivery, then **31 March → Data Lineage** for the matched payment. To ingest your own synthetic delivery after setup, put `refunds.parquet` in `var/local/refunds/2026-04-01/` and run `make refunds DAY=2026-04-01`. This command replaces the standalone snapshot for that date. For a smaller update, use the incremental command below.

[File contract and recovery guide](docs/runbooks/refunds.md) · [Regression tests](tests/test_refund_only.py)

### Change one refund

Put only the new or changed references in `var/local/refunds/2026-04-01/changes.parquet` and run

```sh
make refund-delta DAY=2026-04-01
```

A new standalone refund uses the existing `id`, `reference_id`, `sen` and `kind` columns. Use increasing versions for corrections and an explicit `DELETE` to withdraw a reference. Omitted rows keep their original amounts and source batches. A delayed replay cannot reinstate a withdrawn refund.

[Try a one-sen correction](docs/runbooks/refunds.md#incremental-refunds) · [Version and recovery tests](tests/test_refund_delta.py)

### Start from changes alone

All nine sources can start from an empty warehouse. Try an RM125 payment whose account, merchant and channel arrive later. After `make setup`, run the isolated filesystem demo.

```sh
make incremental-demo
```

| Arrival | Waiting rows | IDs checked | Result |
|---|---:|---:|---|
| Payment and merchant sale | 2 | 0 | Awaiting references |
| References, settlement, gateway and ledger | 0 | 1 | RM5 refund missing |
| Refund | 0 | 1 | Matched |
| Same refund replayed | 0 | 0 | Still matched |

The demo prints a command to open its dashboard. [Run each step](docs/runbooks/transactions.md#start-with-an-empty-warehouse) · [Test replay and recovery](tests/test_cold_start.py)

### Was the whole delivery received?

The demo producer sends a small `manifest.json` with each incremental bundle. SettleTrace checks consecutive deliveries, the exact source list, row counts and SHA-256 digests. A missing ledger file blocks the entire batch. Restore it and retry the same sequence without resending the day.

A delivery can be complete while **payment completeness is 0%**. The first payment arrived, but its account, merchant and channel are missing. The dashboard shows **100%** when those references release it. The independent active payment count includes waiting payments and excludes deletes.

To enforce checks from the first delivery, set `REQUIRE_DELTA_MANIFEST=1`. Legacy inboxes can start without manifests. After a controlled commit, every delta on that date and inbox requires one.

[Reproduce a missing ledger and recover](docs/runbooks/completeness.md) · [Producer contract](docs/runbooks/completeness.md#producer-contract) · [Regression tests](tests/test_completeness.py)

### What if the producer sends nothing?

Every 15 minutes an independent Airflow monitor checks nine source schedules in Malaysia time. At 09:15 it can flag a silent payment producer even on an empty warehouse. At close it compares the producer's final delivery count, row count and last sequence with committed manifests. A zero-change signal can close a quiet day. Replays never inflate those counts.

```sh
make delivery-demo
```

Follow **Pipeline Health** from a missed deadline to a corrected close. The demo prints its dashboard command. For automatic checks, enable `settletrace_delivery_monitor` in Airflow and adapt the sample deadlines to the producers.

[Schedule, signal format and recovery](docs/runbooks/delivery-monitor.md) · [Monitor code](data_quality/delivery.py) · [Regression tests](tests/test_delivery.py)

### Correct payments and reference data together

Put only changed records under `var/local/transactions/2026-03-02/`. Send any combination of these eight Parquet files.

| Payment records | Related records |
|---|---|
| `payments.parquet`, `settlements.parquet`, `gateway.parquet`, `ledger.parquet` | `merchant_sales.parquet`, `merchants.parquet`, `accounts.parquet`, `reference.parquet` |

A channel and its first payment can arrive together. Deleting an account still used by a payment rolls back the entire batch. Correcting an alias updates account history without rechecking financial transactions.

```sh
make transaction-delta DAY=2026-03-02
make models
```

In the [worked example](docs/runbooks/transactions.md), nine changes across eight files produce four findings on one transaction. A correction clears all four. Replaying the earlier batch leaves the corrected rows intact.

[File contracts and recovery](docs/runbooks/transactions.md#submit-a-batch) · [Transaction tests](tests/test_transaction_delta.py) · [Reference data tests](tests/test_reference_delta.py) · [Airflow DAGs](airflow/dags/settletrace.py)

### How much work does a correction trigger?

On a fresh run of **The RM0.00 Mystery**, the first recovery fixes two transactions. The second recovery verifies the same inputs and records another audit entry. Open **Financial Reconciliation → Reconciliation work** to see the IDs checked per report.

| Run | IDs checked | Facts written | Open findings | Gross discrepancy |
|---|---:|---:|---:|---:|
| `make demo` | 10,000 | 10,000 | 2 | RM250.00 |
| `make recover` | 2 | 2 | 0 | RM0.00 |
| Repeat recovery | 0 | 0 | 0 | RM0.00 |

A late refund can change an earlier payment. SettleTrace checks that payment against **all** its active receipts and adjusts the earlier day's totals. The original report remains available for investigation.

[Reproduce the counts](docs/runbooks/reconciliation.md) · [Design decisions](docs/architecture/decisions.md#which-transactions-need-another-check) · [Full rebuild comparison](tests/test_incremental.py)

## Run the investigation

Use Python 3.12, Make and macOS or Linux. The default object store requires Docker Compose. From the SettleTrace directory run

```sh
make setup
make storage
make demo
make models
make dashboard
```

To verify MinIO and Airflow together, run `make integration` after setup. This builds both images, runs all six DAGs and checks object contents against the warehouse. The first MinIO build compiles a pinned source release and can take several minutes. See the [Docker verification guide](docs/runbooks/integration.md).

For the verified laptop path without Docker, use the filesystem backend in the same shell.

```sh
make setup
export STORE=file
make demo
make models
make dashboard
```

Open [localhost:8501](http://localhost:8501) and choose **Exception Investigation**. Switch between the flagged IDs and compare settlement references against the bank and ledger rows.

![Record investigation](screenshots/investigation.png)

Use **Recovery History → Recover selected date** or run the following in a shell with the same storage configuration.

```sh
make recover
make recover
make models
make test
```

The generator writes the corrected file to `var/local/input/2026-03-01/corrected.parquet`. Both repairs produce 10,000 unique payouts and zero exceptions. Batch IDs and audit timestamps deliberately change. Run make demo to restore the puzzle.

## Daily workload

```sh
make generate DAY=2026-03-02
make pipeline DAY=2026-03-02
make models
.venv/bin/dbt source freshness --project-dir dbt --profiles-dir dbt
make simulate-incident DAY=2026-03-03 INCIDENT=amount
make recover DAY=2026-03-03
```

Python and Faker produce 100,000 successful payments per standard date across DuitNow, FPX, card and QR channels. All identifiers, merchants, account aliases and events are synthetic. The ten [incident exercises](docs/incidents/README.md) cover schema drift, missing files, duplicate delivery, delayed records, failed publication and historical repairs.

## Architecture

```mermaid
flowchart LR
  A[Python and Faker] --> B[Parquet deliveries]
  S[Standalone refunds] --> C
  T[Transaction and reference changes] --> C
  B --> C[Bronze · MinIO or filesystem]
  C --> D[DuckDB typed silver]
  C --> W[Waiting for reference data]
  W -->|Keys arrive| D
  D --> Q[Quarantine]
  D --> K[Changed transaction IDs]
  K --> E[SQL matching and gold facts]
  D --> F[dbt incremental channels]
  E --> G[Streamlit investigation]
  H[Audit and manifests] --> G
  I[Airflow or Make] -. orchestrates .-> A
  I -. orchestrates .-> C
  I -. orchestrates .-> E
```

File digests prevent duplicate object storage. A single writer publishes validated Silver data, matches affected IDs across payment systems and updates Gold reports in one transaction. Independent audit records retain failures. Rebuild the dbt channel mart separately with make models. The dashboard reads committed DuckDB outputs directly.

```mermaid
erDiagram
  DIM_ACCOUNT ||--o{ PAYMENT : owns
  MERCHANT ||--o{ PAYMENT : accepts
  PAYMENT ||--o| GATEWAY : captured
  PAYMENT ||--o{ SETTLEMENT : paid
  PAYMENT ||--o{ LEDGER : posts
  PAYMENT ||--o{ REFUND : returns
  AUDIT ||--o{ FILES : ingests
  AUDIT ||--o| REPORTS : publishes
  REPORTS ||--o{ EXCEPTIONS : records
  REPORTS ||--o{ REPORT_REFUNDS : counts
  AUDIT ||--o{ REPORT_REFUNDS : delivers
```

[Data dictionary](docs/architecture/model.md) · [Design decisions](docs/architecture/decisions.md) · [Airflow, S3 and Snowflake](docs/runbooks/deploy.md)

## What did incremental loading buy us?

Historical baseline before the transaction change feed, from one local macOS arm64 run with Python 3.12, DuckDB 1.4.4 and three 100,000-payment dates. The benchmark rebuilds the channel mart, republishes one date, times two dbt CLI invocations including startup and compares every output row.

| dbt operation | Wall time |
|---|---:|
| Incremental, one changed date | 2.634 s |
| Full refresh, three dates | 2.478 s |

Full refresh won this small trial. The current model uses a separate revision per payment date so mixed source batches and deletions refresh correctly. Run `make benchmark` to measure the current implementation. These timings exclude generation, ingestion and network storage. They do not predict cloud performance.

## Limits and next experiments

Payment completeness stays unknown without a producer control or snapshot count. A sequence gap reveals a lost delivery when a later manifest arrives. The [delivery monitor](docs/runbooks/delivery-monitor.md) checks scheduled sources and closing signals independently. Monitor scheduler uptime separately. Pending records need same-day reference keys. The model expects one settlement per successful payment. A payment can have multiple refund references across dates against one cumulative approval. Standalone refunds have a separate per-date snapshot. Incremental files can patch either feed. Full snapshot imports remain authoritative for their feed and date. Full snapshots still require validation, comparison and Silver partition replacement. Matching, fact writes and financial totals are incremental. Changes to the matching SQL trigger a full check on each date's next publication. Reversals cancel the full payment in one entry. Keep writers serialized and avoid concurrent input generation for the same date. Local content addressing is an application convention, without storage-level retention locks. Next experiments include partial captures, settlement holidays, a producer-signed manifest and repeated benchmarks with larger partitions.

[90-second recording plan](docs/demo.md) · [Contributing](CONTRIBUTING.md)

[Original settlement delivery](examples/mystery/settlements.parquet) · [Corrected delivery](examples/mystery/corrected.parquet)

---

**[Raisya Sam](https://github.com/RaisyaSam)** · Data Engineer · Malaysia

[Explore Coingecko](https://github.com/RaisyaSam/Coingecko) · [More projects](https://github.com/RaisyaSam?tab=repositories)
