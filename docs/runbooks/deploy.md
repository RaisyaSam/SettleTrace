# Deployment notes

Use Python 3.12 and a Unix host. Run commands from the repository root. Keep the sample MinIO credentials local, change both before starting storage, and never commit .env. The default environment is local. Export ST_ENV separately in the shell for dbt and Python when using a second warehouse. Use separate buckets for isolated environments.

## Airflow
After make storage, run `docker compose --profile scheduler up -d airflow`. Read standalone credentials in the local container logs. Compose builds missing images automatically. After changing image dependencies, run `docker compose --profile scheduler build`. Open localhost:8080. Enable settletrace_daily or trigger settletrace_backfill with {"day":"2026-02-28"}. Trigger settletrace_recover with {"batch":"<id from audit>"} to select a date for repair from current inputs. Supply FAILURE_WEBHOOK in .env for a JSON POST to a trusted endpoint. Default notifications go to the task log. Standalone uses a sequential executor and local metadata. Keep dbt runs separate from writes and close any persistent database clients.

Trigger `settletrace_refunds` with `{"day":"2026-04-01"}` for a [standalone refund file](refunds.md). For an [incremental file](refunds.md#incremental-refunds) use `{"day":"2026-04-01","mode":"delta"}` with the same DAG. Omitting mode selects a full standalone snapshot. This manual DAG never generates daily sources. The recovery DAG also accepts a standalone batch ID and routes it to the refund-only path.

For [incremental transaction files](transactions.md), trigger `settletrace_transactions` with `{"day":"2026-03-02"}` after publishing a daily baseline. Use `settletrace_recover` with the transaction batch ID to replay the original file set. Run `make models` after a payment change. When upgrading a local warehouse, publish once with the current pipeline to seed `payment_revisions` before running dbt.

## Optional AWS and Snowflake analytics

This path keeps the reconciliation engine local. AWS and Snowflake usage can incur charges. Set STORE=s3, BUCKET to your private AWS bucket and S3_ENDPOINT to an empty string. Remove demo keys and use the SDK credential chain with access scoped to read and write bronze and exports. Set AWS_DEFAULT_REGION. Run make demo and then `.venv/bin/python -m scripts.export`. This overwrites four latest-state extracts, including `payment_revisions.parquet`. Existing cloud installations must also create the new payment revision view in `infrastructure/snowflake.sql`. Pause readers while replacing them.

Use an existing database SETTLETRACE, schema MART and warehouse TRANSFORM. Have the administrator configure a storage integration ST_READ restricted to the exports prefix with ListBucket and GetObject permissions. Substitute the bucket in infrastructure/snowflake.sql and run it in MART with stage and view creation privileges. Install dbt-snowflake in a separate environment, set SF_ACCOUNT, SF_USER and SF_PASSWORD via a secret manager, and run `dbt build --profiles-dir dbt --project-dir dbt --target cloud`. Verify channel totals against local channel_daily. No managed scheduler or cloud infrastructure is provisioned by this project.
