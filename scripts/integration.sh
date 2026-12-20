#!/usr/bin/env bash
set -euo pipefail
export AIRFLOW_HOME="$(mktemp -d)"
export ST_ENV="integration-$(date +%s)-$$"
export BUCKET="$ST_ENV"
export STORE=minio
export ST_DATA_DIR="$AIRFLOW_HOME/data"
export AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="sqlite:///$AIRFLOW_HOME/airflow.db"
airflow db migrate
python /opt/project/scripts/integration.py
