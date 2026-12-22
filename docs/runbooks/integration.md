# Docker verification

Run these commands from the project root with Python 3.12, Docker Engine and Compose v2 or later. On a Mac with Homebrew Colima, start the engine with `colima start --cpu 3 --memory 4 --disk 25` and check `docker version` for both client and server. Use `colima start` on subsequent boots.

```sh
make setup
make test
make integration
```

The first build compiles the [MinIO server release](https://github.com/minio/minio/tree/9e49d5e7a648f00e26f2246f4dc28e6b07f8c84a) from a Go module pinned to its commit. Allow several minutes and network access to Docker Hub and the Go module proxy. This avoids requiring a prebuilt MinIO server or client image. The release is a separate AGPL-3.0 component. The repository license covers SettleTrace source. Use this stack for local demonstrations only.

## What the test runs

1. Start MinIO bound to loopback ports 9000 and 9001 and verify the development bucket is accessible.
2. Build Airflow 2.10.5, migrate a temporary metadata database and import all DAGs. Use a separate temporary warehouse and a new test bucket.
3. Generate the faulty 10,000-payment date and defer the second refund instalment for payment 202 to the next date. Execute daily processing for that 100,000-payment date. Check that the original report drops from three issues to two while the RM250 settlement discrepancy stays intact. Defer a second payment's instalment from the 100,000-payment date to a third date.
4. Run `settletrace_refunds` with the single file on the third date. Verify one archived refund file, zero new payments, no daily inbox and an automatic OK refresh of the second date. Replay the standalone batch through the recovery DAG and require the same checksum with no extra automatic refresh.
5. Send an incremental one-sen refund and verify the excess on the original payment. Withdraw that reference with version 2. Recover the version 1 batch after the inbox changes, verify a STALE decision and check that no extra refresh occurred. Backfill the second date, then recover the faulty first date by batch ID.
6. At this checkpoint require six tasks each for daily, backfill and three recovery runs plus three tasks for each of three refund runs (39 tasks across eight runs), exactly 110,000 payment facts after replay, zero discrepancy after recovery and correct SHA-256 hashes for every object. For both dates verify that payment 202 retains two refund references returning exactly the approved 23,246 sen. Two nine-file daily snapshots, the standalone delivery, two incremental files and a corrected settlement should yield 22 objects.
7. Verify [reconciliation work](reconciliation.md) across 13 reports. Two initial loads check 10,000 and 100,000 IDs. Four linked refreshes check one ID each, the settlement repair checks two, and six reports check zero. Exactly 109,996 facts retain the run ID of their initial load.
8. Send an [eight-file transaction and reference change](transactions.md) to the 100,000-payment date via `settletrace_transactions`. Verify four issues on one ID and join the payment to its new account, merchant, sale and channel. Correct the batch and replay the archived first version. Confirm that the temporary keys stay deleted. The last three reports check one, one and zero IDs. Require 18 APPLIED decisions and nine STALE decisions. The two file sets add 16 objects, bringing the count to 38 objects.
9. Start a separate empty warehouse. Send only a payment and a merchant sale. The scheduled DAG picks up six more files and releases both waiting rows. Submit the refund, then recover the first archived batch. Verify zero daily inputs, zero snapshot controls and work counts of 0, 1, 1 and 0.
10. Withhold the refund close on the incremental date. Run the monitor twice and check for one notification. Restore the missing signal and verify a single recovery notification and nine verified closes. Across both warehouses the test covers **18 DAG runs, 75 tasks, 47 checksum-verified objects and 110,001 payments**.

The test uses Airflow's in-process DAG runner. It does not require a running scheduler or transmit notifications. For the scheduler UI see [deployment](deploy.md). Stop project services with `docker compose --profile scheduler down`. Volumes persist. Avoid deleting them when retaining audit evidence.

## Troubleshooting

- If Docker Hub reports an unverified account, verify that account before using authenticated pulls. Public dependencies require no private registries.
- If a previous shell exported STORE=file, use `unset STORE` before the MinIO quick start. Keep the .env endpoint local and use dedicated synthetic credentials.
- Check `docker compose logs minio` and confirm ports 9000, 9001 and 8080 are free. Run only one writer against the development DuckDB warehouse.
