"""Orchestration-agnostic pipeline steps.

Airflow DAGs (``dags/``) and the local CLI (``python -m pipeline.backfill``) call the same
functions, so everything that matters for correctness — idempotent landing, dbt invocation
with an explicit ``run_date`` and post-build data-quality checks — is testable without Airflow.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
from dataclasses import dataclass, field
from datetime import date, timedelta
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def _env_path(name: str, default: Path) -> Path:
    return Path(os.environ.get(name) or default)


@dataclass(frozen=True)
class Settings:
    """Runtime locations. Defaults work from a fresh clone; override via environment variables."""

    raw_dir: Path = field(default_factory=lambda: _env_path("RAW_DATA_DIR", PROJECT_ROOT / "data" / "raw"))
    dbt_project_dir: Path = field(default_factory=lambda: _env_path("DBT_PROJECT_DIR", PROJECT_ROOT / "dbt"))
    duckdb_path: Path = field(default_factory=lambda: _env_path("DUCKDB_PATH", PROJECT_ROOT / "dbt" / "support.duckdb"))
    sim_start: date = field(default_factory=lambda: date.fromisoformat(os.environ.get("SIM_START_DATE", "2026-01-01")))
    seed: int = field(default_factory=lambda: int(os.environ.get("SIM_SEED", "42")))
    lookback_days: int = field(default_factory=lambda: int(os.environ.get("LOOKBACK_DAYS", "3")))

    def dbt_env(self) -> dict[str, str]:
        env = dict(os.environ)
        env["RAW_DATA_DIR"] = self.raw_dir.resolve().as_posix()
        env["DUCKDB_PATH"] = self.duckdb_path.resolve().as_posix()
        return env


def daterange(start: date, end: date) -> list[date]:
    if end < start:
        raise ValueError(f"end ({end}) is before start ({start})")
    return [start + timedelta(days=i) for i in range((end - start).days + 1)]


# --------------------------------------------------------------------------------------------
# Ingest
# --------------------------------------------------------------------------------------------
def land_partition(run_date: date, settings: Settings | None = None) -> dict[str, int]:
    """Land (overwrite) the raw partitions for ``run_date``.

    In this demo "landing" means generating the deterministic synthetic export for that day.
    In a real deployment this is where you'd copy the day's files from the source system.
    Either way the contract is the same: *overwrite the dt= partition, never append*.
    """
    from pipeline.generate_data import Config, generate

    s = settings or Settings()
    if run_date < s.sim_start:
        raise ValueError(f"{run_date} is before the simulation start {s.sim_start}")
    cfg = Config(start=s.sim_start, days=(run_date - s.sim_start).days + 1, seed=s.seed)
    return generate(cfg, s.raw_dir, only_dates=[run_date])


def check_landed(run_date: date, settings: Settings | None = None) -> dict[str, int]:
    """Fail fast if any entity is missing or empty for ``run_date``."""
    import duckdb

    s = settings or Settings()
    counts: dict[str, int] = {}
    for entity in ("customers", "agents", "tickets", "interactions"):
        path = s.raw_dir / entity / f"dt={run_date.isoformat()}" / "part-0.parquet"
        if not path.exists():
            raise FileNotFoundError(f"missing partition: {path}")
        counts[entity] = duckdb.sql(f"select count(*) from read_parquet('{path.as_posix()}')").fetchall()[0][0]
    empty = [e for e, n in counts.items() if n == 0 and e != "interactions"]
    if empty:
        raise ValueError(f"empty partitions for {run_date}: {empty}")
    return counts


# --------------------------------------------------------------------------------------------
# Transform
# --------------------------------------------------------------------------------------------
def find_dbt() -> str | None:
    """DBT_BIN env var, then PATH, then the dbt next to the running interpreter (e.g. an unactivated venv)."""
    if os.environ.get("DBT_BIN"):
        return os.environ["DBT_BIN"]
    found = shutil.which("dbt")
    if found:
        return found
    scripts = Path(sys.executable).parent
    for candidate in (scripts / "dbt", scripts / "dbt.exe"):
        if candidate.exists():
            return str(candidate)
    return None


def dbt_command(
    command: str,
    run_date: date | None = None,
    *extra: str,
    full_refresh: bool = False,
    settings: Settings | None = None,
) -> list[str]:
    s = settings or Settings()
    dbt_bin = find_dbt()
    if dbt_bin is None:
        raise FileNotFoundError("dbt executable not found; install requirements.txt or set DBT_BIN")
    args = [dbt_bin, command, "--project-dir", str(s.dbt_project_dir), "--profiles-dir", str(s.dbt_project_dir)]
    vars_ = {"lookback_days": s.lookback_days}
    if run_date is not None:
        vars_["run_date"] = run_date.isoformat()
    args += ["--vars", json.dumps(vars_)]
    if full_refresh:
        args.append("--full-refresh")
    args += list(extra)
    return args


def run_dbt(
    command: str,
    run_date: date | None = None,
    *extra: str,
    full_refresh: bool = False,
    settings: Settings | None = None,
) -> None:
    s = settings or Settings()
    args = dbt_command(command, run_date, *extra, full_refresh=full_refresh, settings=s)
    print("+ " + " ".join(args), flush=True)
    subprocess.run(args, check=True, cwd=s.dbt_project_dir, env=s.dbt_env())


def dbt_build(run_date: date, full_refresh: bool = False, settings: Settings | None = None) -> None:
    """seed -> snapshot -> models -> tests, in DAG order, for one logical date."""
    run_dbt("build", run_date, full_refresh=full_refresh, settings=settings)


# --------------------------------------------------------------------------------------------
# Data quality (post-build, independent of dbt tests)
# --------------------------------------------------------------------------------------------
def quality_checks(run_date: date, settings: Settings | None = None) -> dict[str, int]:
    """Cheap, orchestration-level assertions on the published marts."""
    import duckdb

    s = settings or Settings()
    con = duckdb.connect(str(s.duckdb_path), read_only=True)
    try:
        q = lambda sql: con.execute(sql, [run_date]).fetchall()[0][0]  # noqa: E731
        metrics = {
            "tickets_created_on_run_date": q("select count(*) from marts.fct_tickets where created_date = ?"),
            "kpi_rows_on_run_date": q("select count(*) from marts.agg_daily_support_kpis where kpi_date = ?"),
            "duplicate_interactions": q(
                "select count(*) - count(distinct interaction_id) from marts.fct_interactions where _loaded_dt <= ?"
            ),
            "current_customers_rows_minus_customers": q(
                "select count(*) filter (where is_current) - count(distinct customer_id) "
                "from marts.dim_customers where ? is not null"
            ),
        }
    finally:
        con.close()

    problems = []
    if metrics["tickets_created_on_run_date"] == 0:
        problems.append("no tickets for run_date (did ingest run?)")
    if metrics["kpi_rows_on_run_date"] == 0:
        problems.append("no KPI rows for run_date")
    if metrics["duplicate_interactions"] != 0:
        problems.append("duplicate interactions in fct_interactions")
    if metrics["current_customers_rows_minus_customers"] != 0:
        problems.append("dim_customers must have exactly one current row per customer")
    if problems:
        raise AssertionError(f"data quality failed for {run_date}: {problems} metrics={metrics}")
    return metrics


def run_day(run_date: date, full_refresh: bool = False, settings: Settings | None = None) -> dict[str, int]:
    """End-to-end for one logical date: land -> validate -> dbt build -> DQ."""
    s = settings or Settings()
    land_partition(run_date, s)
    check_landed(run_date, s)
    dbt_build(run_date, full_refresh=full_refresh, settings=s)
    return quality_checks(run_date, s)
