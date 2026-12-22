PY=.venv/bin/python
setup:
	python3 -m venv .venv
	$(PY) -m pip install -r requirements.txt
	test -f .env || cp .env.example .env
storage:
	docker compose up -d minio
	$(PY) -m scripts.storage
generate pipeline simulate-incident recover refunds refund-delta transaction-delta demo:
	$(PY) pipeline.py $@
dashboard:
	PYTHONPATH=. $(PY) -m streamlit run dashboard/app.py --server.address localhost --server.headless true
test:
	$(PY) -m pytest -q
models:
	.venv/bin/dbt build --project-dir dbt --profiles-dir dbt
benchmark:
	$(PY) -m scripts.benchmark
.PHONY: setup storage generate pipeline simulate-incident recover refunds refund-delta transaction-delta demo dashboard test models benchmark

.PHONY: integration
integration: storage
	docker compose --profile scheduler run --rm airflow bash /opt/project/scripts/integration.sh

.PHONY: refund-demo refund-only-demo
refund-demo refund-only-demo:
	STORE=file ST_ENV=$@ $(PY) -m scripts.refund_demo

.PHONY: incremental-demo
incremental-demo:
	STORE=file $(PY) -m scripts.incremental_example demo

.PHONY: check-deliveries delivery-demo
check-deliveries:
	$(PY) -m scripts.check_deliveries
delivery-demo:
	STORE=file $(PY) -m scripts.delivery_demo
