"""Manually-triggered backfill for an explicit date range.

Trigger with a config, e.g.::

    airflow dags trigger support_backfill \
        --conf '{"start_date": "2026-01-01", "end_date": "2026-01-14", "full_refresh_first": false}'

Days are processed **sequentially, oldest first**, inside one task: SCD2 snapshots must see
each day's dimension export in order, and DuckDB allows a single writer. Because every day is
idempotent (overwrite partition + merge on natural keys), a failed backfill is simply
re-triggered — already-processed days are recomputed to identical results. Use
``resume_from`` to skip days that already succeeded.

See docs/BACKFILL.md for the full runbook.
"""

from __future__ import annotations

import sys
from datetime import date, timedelta
from pathlib import Path

import pendulum
from airflow.decorators import dag, task
from airflow.models.param import Param

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pipeline import tasks as pipeline_tasks  # noqa: E402


@dag(
    dag_id="support_backfill",
    description="Replay the support pipeline for a date range (idempotent, ordered).",
    schedule=None,
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "data-platform", "retries": 0, "execution_timeout": timedelta(hours=6)},
    params={
        "start_date": Param("2026-01-01", type="string", format="date", description="First logical date (inclusive)."),
        "end_date": Param("2026-01-14", type="string", format="date", description="Last logical date (inclusive)."),
        "resume_from": Param(None, type=["null", "string"], description="Optional: skip days before this date."),
        "full_refresh_first": Param(
            False,
            type="boolean",
            description="Run the first day with --full-refresh (rebuild incremental tables).",
        ),
    },
    tags=["support", "dbt", "backfill"],
    doc_md=__doc__,
)
def support_backfill():
    @task
    def plan(params: dict | None = None) -> list[str]:
        start = date.fromisoformat(params["start_date"])
        end = date.fromisoformat(params["end_date"])
        days = pipeline_tasks.daterange(start, end)
        if params.get("resume_from"):
            resume = date.fromisoformat(params["resume_from"])
            days = [d for d in days if d >= resume]
        if not days:
            raise ValueError("nothing to backfill")
        return [d.isoformat() for d in days]

    @task
    def replay(days: list[str], params: dict | None = None) -> dict[str, dict[str, int]]:
        results = {}
        for i, d in enumerate(days):
            full_refresh = bool(params.get("full_refresh_first")) and i == 0
            print(f"[backfill] {d} ({i + 1}/{len(days)}) full_refresh={full_refresh}", flush=True)
            results[d] = pipeline_tasks.run_day(date.fromisoformat(d), full_refresh=full_refresh)
        return results

    replay(plan())


support_backfill()
