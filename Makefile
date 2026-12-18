.PHONY: setup data build build-day backfill test lint docs clean

PY ?= python
RUN_DATE ?= 2026-01-14

setup:            ## create .venv and install dependencies
	$(PY) -m venv .venv && .venv/bin/pip install -r requirements.txt

data:             ## generate 14 days of synthetic partitions into data/raw
	$(PY) -m pipeline.generate_data --start 2026-01-01 --days 14

build:            ## dbt build (seeds, snapshots, models, tests) as of RUN_DATE
	cd dbt && dbt build --vars '{run_date: "$(RUN_DATE)"}'

backfill:         ## replay every day in order (land -> dbt build -> DQ), like the Airflow backfill DAG
	$(PY) -m pipeline.backfill --start 2026-01-01 --end $(RUN_DATE)

test:             ## pytest (generator, end-to-end idempotency; DAG tests skip without Airflow)
	$(PY) -m pytest

lint:
	ruff check .

docs:             ## dbt docs site on http://localhost:8081
	cd dbt && dbt docs generate --vars '{run_date: "$(RUN_DATE)"}' && dbt docs serve --port 8081

clean:
	rm -rf data dbt/target dbt/logs dbt/dbt_packages dbt/*.duckdb .pytest_cache .pytest_work .ruff_cache
