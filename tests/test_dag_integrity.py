"""DAG integrity tests. Skipped automatically when Apache Airflow is not installed
(the local/CI default — Airflow is only needed inside docker-compose)."""

from __future__ import annotations

from pathlib import Path

import pytest

pytest.importorskip("airflow")

from airflow.models import DagBag  # noqa: E402

DAGS_DIR = Path(__file__).resolve().parents[1] / "dags"


@pytest.fixture(scope="module")
def dagbag() -> DagBag:
    return DagBag(dag_folder=str(DAGS_DIR), include_examples=False)


def test_no_import_errors(dagbag):
    assert dagbag.import_errors == {}


def test_daily_dag_structure(dagbag):
    dag = dagbag.get_dag("support_daily")
    assert dag is not None
    assert dag.catchup is True
    assert dag.max_active_runs == 1, "runs must stay in date order for SCD2 snapshots"
    assert set(dag.task_ids) == {"land_raw_partition", "validate_landing", "dbt_build", "data_quality"}
    assert dag.get_task("dbt_build").upstream_task_ids == {"validate_landing"}
    assert dag.get_task("data_quality").upstream_task_ids == {"dbt_build"}


def test_backfill_dag_structure(dagbag):
    dag = dagbag.get_dag("support_backfill")
    assert dag is not None
    assert dag.schedule_interval is None
    assert {"start_date", "end_date", "full_refresh_first", "resume_from"} <= set(dag.params.keys())
    assert dag.get_task("replay").upstream_task_ids == {"plan"}
