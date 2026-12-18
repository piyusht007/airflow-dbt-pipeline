"""End-to-end idempotency tests: real generator + real `dbt build` on DuckDB.

They prove the two properties docs/BACKFILL.md promises:

1. **Replaying days is a no-op** — re-running already-processed dates leaves every mart unchanged
   (no double counting).
2. **Incremental == full refresh** — building day by day with the lookback window yields the
   same facts/KPIs as a one-shot full rebuild.
"""

from __future__ import annotations

from datetime import date

import duckdb
import pytest

from pipeline.backfill import backfill
from pipeline.tasks import Settings, dbt_build, find_dbt, land_partition

pytestmark = pytest.mark.integration

if find_dbt() is None:
    pytest.skip("dbt executable not found", allow_module_level=True)

START = date(2026, 1, 1)
END = date(2026, 1, 3)

QUERIES = {
    "fct_tickets": "select * exclude (customer_sk, customer_segment_at_creation, customer_tier_at_creation) "
    "from marts.fct_tickets order by ticket_id",
    "fct_interactions": "select * exclude (agent_sk, agent_team_at_interaction, agent_skill_at_interaction) "
    "from marts.fct_interactions order by interaction_id",
    "agg_daily_support_kpis": "select * exclude (_computed_for_run_date) "
    "from marts.agg_daily_support_kpis order by kpi_date, channel",
    "dim_customers": "select * from marts.dim_customers order by customer_sk",
}


def _snapshot(db_path) -> dict[str, list[tuple]]:
    con = duckdb.connect(str(db_path), read_only=True)
    try:
        return {name: con.execute(sql).fetchall() for name, sql in QUERIES.items()}
    finally:
        con.close()


@pytest.fixture
def settings(workdir, monkeypatch) -> Settings:
    monkeypatch.setenv("DBT_PARTIAL_PARSE", "false")
    return Settings(raw_dir=workdir / "raw", duckdb_path=workdir / "incremental.duckdb")


def test_replaying_days_does_not_double_count(settings):
    backfill(START, END, settings=settings)
    first = _snapshot(settings.duckdb_path)
    assert all(first.values()), "every mart should have rows"

    # Re-run the last two days (as a retry / clear in Airflow would).
    backfill(date(2026, 1, 2), END, settings=settings)
    second = _snapshot(settings.duckdb_path)

    for name in QUERIES:
        assert second[name] == first[name], f"{name} changed after replay"

    # Out-of-order replay of the *oldest* day must not regress newer state either.
    backfill(START, START, settings=settings)
    third = _snapshot(settings.duckdb_path)

    for name in QUERIES:
        assert third[name] == first[name], f"{name} changed after out-of-order replay"


def test_incremental_matches_full_refresh(settings, workdir):
    backfill(START, END, settings=settings)
    incremental = _snapshot(settings.duckdb_path)

    full = Settings(raw_dir=settings.raw_dir, duckdb_path=workdir / "full.duckdb")
    land_partition(END, full)  # partitions already exist; this proves re-landing is harmless
    dbt_build(END, full_refresh=True, settings=full)
    one_shot = _snapshot(full.duckdb_path)

    for name in ("fct_tickets", "fct_interactions", "agg_daily_support_kpis"):
        assert one_shot[name] == incremental[name], f"{name}: incremental build drifted from full refresh"
