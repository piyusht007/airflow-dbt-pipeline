"""Daily support-analytics pipeline: ingest -> dbt build -> data quality.

One DAG run == one logical date (``ds``). Every task is idempotent for its ``ds``:

* ``land_raw_partition`` overwrites ``data/raw/<entity>/dt=<ds>/`` (never appends);
* ``dbt_build`` runs with ``--vars {run_date: ds}`` so it only sees partitions <= ds and
  merges the ``[ds - lookback_days, ds]`` window on natural keys;
* ``data_quality`` is read-only.

So clearing / re-running any run (or ``airflow dags backfill``) cannot double count.
``max_active_runs=1`` keeps runs in date order, which the SCD2 snapshots rely on.
"""

from __future__ import annotations

import sys
from datetime import date, timedelta
from pathlib import Path

import pendulum
from airflow.decorators import dag, task
from airflow.models.param import Param

# Make the repo root importable when the repo is mounted as the dags folder's parent.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pipeline import tasks as pipeline_tasks  # noqa: E402

DEFAULT_ARGS = {
    "owner": "data-platform",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(minutes=30),
}


@dag(
    dag_id="support_daily",
    description="Land raw support data, build dbt models (incremental + SCD2 snapshots), run DQ checks.",
    schedule="@daily",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=True,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    params={
        "full_refresh": Param(False, type="boolean", description="Rebuild incremental models from scratch."),
    },
    tags=["support", "dbt", "duckdb"],
    doc_md=__doc__,
)
def support_daily():
    @task
    def land_raw_partition(ds: str | None = None) -> dict[str, int]:
        return pipeline_tasks.land_partition(date.fromisoformat(ds))

    @task
    def validate_landing(landed: dict[str, int], ds: str | None = None) -> dict[str, int]:
        counts = pipeline_tasks.check_landed(date.fromisoformat(ds))
        if counts != landed:
            raise ValueError(f"landed counts changed between tasks: {landed} -> {counts}")
        return counts

    @task
    def dbt_build(ds: str | None = None, params: dict | None = None) -> None:
        pipeline_tasks.dbt_build(date.fromisoformat(ds), full_refresh=bool((params or {}).get("full_refresh")))

    @task
    def data_quality(ds: str | None = None) -> dict[str, int]:
        return pipeline_tasks.quality_checks(date.fromisoformat(ds))

    landed = land_raw_partition()
    validated = validate_landing(landed)
    built = dbt_build()
    validated >> built >> data_quality()


support_daily()
