# airflow-dbt-pipeline

[![CI](https://github.com/piyusht007/airflow-dbt-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/piyusht007/airflow-dbt-pipeline/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/python-3.10%2B-blue)
![dbt](https://img.shields.io/badge/dbt-1.10%20%7C%201.11-FF694B?logo=dbt&logoColor=white)
![DuckDB](https://img.shields.io/badge/DuckDB-local%20warehouse-FFF000?logo=duckdb&logoColor=black)
![Airflow](https://img.shields.io/badge/Airflow-2.x-017CEE?logo=apacheairflow&logoColor=white)
![License: MIT](https://img.shields.io/badge/license-MIT-green)

A daily batch pipeline for customer-support data: **Apache Airflow** runs it, **dbt** models it and
**DuckDB** stores it. It shows incremental models that can be re-run safely, **SCD Type 2
history with dbt snapshots**, 69 dbt data tests plus 11 Python tests, and a documented backfill.

All data is synthetic and generated from a fixed seed. The dbt build and the tests run on a laptop
with nothing but `pip`: no cloud account, no Docker, no Java. Docker Compose is only needed if you
want the Airflow web UI.

## Contents

- [What problem does it solve?](#what-problem-does-it-solve)
- [How it works](#how-it-works)
- [SCD Type 2: keeping history](#scd-type-2-keeping-history)
- [How to run it](#how-to-run-it)
- [Re-runs and backfills](#re-runs-and-backfills)
- [Tests and CI](#tests-and-ci)
- [Reference](#reference)

## What problem does it solve?

Support data is messy in ways that quietly break simple pipelines. Each kind of mess is built into
the synthetic data on purpose, and the pipeline handles it:

| What goes wrong in real life | How it shows up here | What the pipeline does |
|---|---|---|
| **Data arrives late** | About 5% of interactions land in the next day's folder | Each run re-reads the last few days (`lookback_days`) and **merges** on the record's key |
| **Duplicates** | About 1% of interaction rows appear twice | Staging keeps one row per key; a test fails the build if a duplicate gets through |
| **Records change** | A ticket is sent again every time its status changes | Staging keeps the latest version; `fct_tickets` updates in place and never goes back to an older state |
| **Attributes change over time** | Customers change tier or region; agents change team | **dbt snapshots** keep every version (SCD Type 2), so facts use the values that were true at the time |
| **Jobs get re-run** | Retries, backfills, files delivered twice | Each day's folder is overwritten, not appended, and every model is bounded by `run_date`. Running a day twice gives the same tables |

The output is a set of analytics-ready tables: ticket and interaction facts, customer and agent
dimensions with full history, and a daily KPI table per channel (volume, resolution time, SLA
breach rate, average handle time, CSAT).

## How it works

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/diagrams/big-picture-dark.svg">
  <img src="docs/diagrams/big-picture.svg" alt="A seeded Python generator writes one Parquet folder per day. An Airflow DAG runs four tasks per day: land the raw partition, validate it, run dbt build against DuckDB for that date, then run data quality checks. Inside DuckDB, dbt builds staging views, intermediate models, SCD Type 2 snapshots and marts. GitHub Actions runs the same build offline on every push." width="100%">
</picture>

1. **A generator stands in for the source system.** `pipeline/generate_data.py` writes one folder
   of Parquet files per day and per entity (`data/raw/tickets/dt=2026-01-07/…`). It uses a fixed
   seed, so writing a day again produces exactly the same rows.
2. **Airflow runs one DAG run per day.** The `support_daily` DAG has four tasks: land the day's
   files, check them (row counts, columns, keys), run `dbt build` for that date, then run
   read-only data-quality checks. Runs go one at a time, in date order (`max_active_runs=1`),
   because the history tables depend on that order.
3. **dbt builds the tables inside DuckDB.** The Airflow date (`ds`) is passed to dbt as
   `run_date`, and every model only reads files up to that date. That makes each run
   reproducible: building 7 January today or next month gives the same result.
4. **The same code runs with or without Airflow.** The DAGs are thin wrappers around the
   `pipeline/` package. `python -m pipeline.backfill` runs the same steps from the command line,
   which is how the tests exercise the whole pipeline without installing Airflow.

### From raw files to marts

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/diagrams/lineage-dark.svg">
  <img src="docs/diagrams/lineage.svg" alt="dbt lineage. Four staging views read the raw Parquet. Tickets and interactions flow through two intermediate models into the incremental fact tables fct_tickets and fct_interactions. Customers and agents go through the snapshots snap_customers and snap_agents into the Type 2 dimensions dim_customers and dim_agents, which the facts join point-in-time. agg_daily_support_kpis is built from both facts and the channel_targets seed." width="100%">
</picture>

- **Staging** (views) cleans and renames the raw columns, removes duplicates and keeps the
  latest version of each ticket.
- **Intermediate** (views) adds SLA targets from a seed file and rolls interactions up per ticket.
- **Snapshots** record every change to customers and agents.
- **Marts** (tables) are what people query: two incremental fact tables, two Type 2 dimensions
  and the daily KPI table.

## SCD Type 2: keeping history

A customer's tier can change. If the customer table were simply overwritten, last month's reports
would quietly start showing today's tier. dbt snapshots solve this: every change becomes a new row
with `valid_from` and `valid_to`, and facts join the row that was valid when the event happened.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/diagrams/scd2-snapshots-dark.svg">
  <img src="docs/diagrams/scd2-snapshots.svg" alt="Customer C00038's tier in the daily export is gold from 1 to 4 January, silver from 5 to 12 January and gold again from 13 January. The dbt snapshot keeps three versions with valid_from and valid_to. Ticket T0000065 created on 2 January joins version 1 (gold), T0000291 created on 6 January joins version 2 (silver) and T0000720 created on 13 January joins version 3 (gold)." width="100%">
</picture>

The example above is real output of a 14-day backfill. How it is set up:

- `dbt/snapshots/snapshots.yml` defines `snap_customers` and `snap_agents` with the **timestamp**
  strategy on the source `updated_at`. `valid_from` is therefore the time the change happened in
  the business, not the time the job ran, so replaying days in order rebuilds correct history.
- `dim_customers` / `dim_agents` add a surrogate key, a version number and an `is_current` flag,
  and open the first version back to 1900-01-01 so older facts still find a row.
- `fct_tickets` joins on
  `customer_id = customer_id and created_at >= valid_from and created_at < valid_to`, and
  `fct_interactions` does the same for the agent's team.
- A custom generic test, `scd2_valid_windows`, fails the build if any key has gaps or overlaps
  between versions, or not exactly one current row.

## How to run it

You need Python 3.10 or newer.

```bash
git clone https://github.com/piyusht007/airflow-dbt-pipeline.git
cd airflow-dbt-pipeline

python -m venv .venv
source .venv/bin/activate            # Windows: .venv\Scripts\activate
pip install -r requirements.txt

# 1) write 14 days of synthetic data to data/raw/<entity>/dt=YYYY-MM-DD/
python -m pipeline.generate_data --start 2026-01-01 --days 14

# 2) build everything as of the last day: seeds, snapshots, models and 69 tests
cd dbt
dbt build --vars '{run_date: "2026-01-14"}'
cd ..

# 3) run the Python tests (generator + end-to-end re-run checks)
pytest
```

To build real history, replay the days one by one, exactly as Airflow would. Each day's customer
and agent files are snapshotted in order:

```bash
python -m pipeline.backfill --start 2026-01-01 --end 2026-01-14
```

Then look at the results:

```bash
python -c "import duckdb; print(duckdb.connect('dbt/support.duckdb').execute('select * from marts.agg_daily_support_kpis order by kpi_date desc limit 6').df())"
```

### With the Airflow UI (optional, Docker)

```bash
docker compose up airflow-init        # set up the metadata DB and an admin/admin user
docker compose up -d                  # http://localhost:8080
```

Turn on `support_daily` (it catches up from 2026-01-01), or trigger `support_backfill` with
`{"start_date": "2026-01-01", "end_date": "2026-01-14"}`. The image installs dbt in its own
virtualenv (`DBT_BIN`) so dbt's dependencies never clash with Airflow's.

### Common commands

| Task | Command |
|---|---|
| Generate data (all days) | `python -m pipeline.generate_data --start 2026-01-01 --days 14` |
| Write a single day | `python -m pipeline.generate_data --days 14 --only-date 2026-01-07` |
| Build as of a date | `cd dbt && dbt build --vars '{run_date: "2026-01-14"}'` |
| Rebuild incremental models from scratch | `cd dbt && dbt build --full-refresh --vars '{run_date: "2026-01-14"}'` |
| Re-read a wider late-data window once | `cd dbt && dbt build --vars '{run_date: "2026-01-14", lookback_days: 30}'` |
| Only the KPI table and what it needs | `cd dbt && dbt build -s +agg_daily_support_kpis --vars '{run_date: "2026-01-14"}'` |
| Backfill (local) | `python -m pipeline.backfill --start 2026-01-01 --end 2026-01-14` |
| Backfill (Airflow) | `airflow dags trigger support_backfill --conf '{"start_date":"2026-01-01","end_date":"2026-01-14"}'` |
| Tests / lint | `pytest` · `ruff check .` · `ruff format --check .` |
| dbt docs site | `cd dbt && dbt docs generate && dbt docs serve` |
| Point-in-time analysis | `cd dbt && dbt compile -s team_handle_time_point_in_time` |
| Redraw the README diagrams | `python docs/diagrams/build_svgs.py` |

A `Makefile` wraps the common ones (`make data build test backfill docs`).

## Re-runs and backfills

The goal: running any day again, once, twice or out of order, ends with the same tables and never
double counts.

```sql
-- macros/run_date.sql (simplified)
{% if is_incremental() %}
  _loaded_dt between run_date - interval (lookback_days) day and run_date   -- re-read a window
{% else %}
  _loaded_dt <= run_date                                                    -- first build
{% endif %}
```

- **Merge, not append.** Every incremental model updates rows by key, so reading the same window
  again changes nothing.
- **The window follows `run_date`,** not the latest date already in the table. Backfilling an
  older day re-processes that day instead of skipping it.
- **No going backwards.** `fct_tickets` only overwrites a row when the incoming version was loaded
  on the same day or later (`merge_update_condition`), so replaying an old day can't undo a newer
  ticket status.
- **KPIs are recomputed, not added to.** Each `(kpi_date, channel)` in the window is rebuilt from
  the facts and merged, so a replay replaces numbers rather than increasing them.

📘 [docs/BACKFILL.md](docs/BACKFILL.md) is the runbook: how to backfill N days, when to widen the
lookback instead, when to full-refresh, how to rebuild SCD2 history, and queries to check the result.

## Tests and CI

| Level | What it checks | Where |
|---|---|---|
| Source | Raw keys are never null | `models/staging/_sources.yml` |
| Built-in dbt tests | `unique`, `not_null`, `accepted_values`, `relationships` (including facts → SCD2 keys) | `models/**/_*.yml` |
| Custom generic tests | `accepted_range`, `unique_combination_of_columns`, **`scd2_valid_windows`** | `dbt/tests/generic/` |
| Singular tests | Interactions loaded exactly once; KPIs add up to `fct_tickets`; ticket dates in a valid order | `dbt/tests/` |
| Orchestration checks | Rows exist for `run_date`, no duplicate keys, one current dimension row per key | `pipeline/tasks.py` (`data_quality` task) |
| Unit | Generator is deterministic, overwrites its folder, injects late/duplicate rows and attribute changes | `tests/test_generate_data.py` |
| End-to-end | **Replaying days changes nothing** (also out of order); **incremental equals full refresh** | `tests/test_pipeline_idempotency.py` |
| DAG integrity | Both DAGs import cleanly; task order, `catchup`, `max_active_runs`, params | `tests/test_dag_integrity.py` |

`dbt build` runs each model's tests right after the model, so a failing test stops bad data from
reaching the tables built on top of it.

**CI** ([`.github/workflows/ci.yml`](.github/workflows/ci.yml)) runs on every push, fully offline:
`ruff` lint and format check → generate data, `dbt build` twice (first build, then the incremental
path) and `dbt docs generate` → `pytest` → install Airflow 2.10 with its official constraints and
run the DAG import tests.

## Reference

### Models

| Layer | Model | Built as | One row per | Purpose |
|---|---|---|---|---|
| Seeds | `sla_policies`, `channel_targets` | table | priority / channel | SLA, handle-time and CSAT targets kept in version control |
| Staging | `stg_support__tickets` | view | ticket | Latest version of each ticket as of `run_date` |
| | `stg_support__interactions` | view | interaction | De-duplicated; keeps arrival date and event date |
| | `stg_support__customers`, `stg_support__agents` | view | customer / agent | Latest full export as of `run_date` |
| Snapshots | `snap_customers`, `snap_agents` | snapshot (SCD2, timestamp) | key × version | Attribute history with `dbt_valid_from/to` |
| Intermediate | `int_interactions__rollup_by_ticket` | view | ticket | Interaction count, handle time, CSAT, first touch |
| | `int_tickets__enriched` | view | ticket | SLA targets, response and resolution times, breach flags |
| Marts | `dim_customers`, `dim_agents` | table | key × version | Type 2 dimensions with surrogate key and `is_current` |
| | `fct_tickets` | incremental merge on `ticket_id` | ticket | Latest state, SLA metrics, customer attributes at creation |
| | `fct_interactions` | incremental merge on `interaction_id` | interaction | Agent team and skill at interaction time; late-arrival flag |
| | `agg_daily_support_kpis` | incremental merge on `(kpi_date, channel)` | day × channel | Volume, resolution, SLA breach rate, handle time, CSAT |

Macros: `run_date()`, `incremental_window()`, `latest_partition_as_of()`, `surrogate_key()`,
`minutes_between()` / `hours_between()`, and a `generate_schema_name` override so schemas read
like a warehouse (`staging`, `marts`, `snapshots`, …).

### Design choices

| Choice | Why | Trade-off |
|---|---|---|
| **DuckDB + dbt-duckdb** | No infrastructure, reads Parquet in place, CI needs only `pip` | One writer at a time, so days run in sequence. Swap the profile for a cloud warehouse; the SQL is standard apart from a few DuckDB functions (`date_diff`, `qualify`) |
| **Merge with a lookback window** | Tolerates late data and out-of-order replays | Re-reads `lookback_days` every run; the window must be longer than the worst lateness |
| **No `microbatch`** | An explicit `run_date` keeps backfill behaviour visible and portable | dbt microbatch would add per-batch retries on supported adapters |
| **Snapshot timestamp strategy** | History reflects when the business change happened | Relies on a trustworthy `updated_at` |
| **First SCD2 version opened to 1900-01-01** | Old facts still find a dimension row | Those facts get the earliest known attributes |
| **Sequential backfill in one Airflow task** | Keeps snapshots in order; DuckDB has one writer anyway | Coarser retries, offset by idempotency and `resume_from` |
| **No external dbt packages** | Fully offline build; custom generic tests show how they work | `dbt_utils` / `dbt_expectations` would add more tests out of the box |
| **Synthetic, seeded data** | Reproducible demos and tests with known failure modes | Not real-world distributions |

### Project layout

```
airflow-dbt-pipeline/
├── dags/
│   ├── support_daily.py           # daily DAG: land → validate → dbt build → data quality
│   └── support_backfill.py        # manual, ordered replay of a date range
├── pipeline/
│   ├── generate_data.py           # seeded synthetic source (one Parquet folder per day)
│   ├── tasks.py                   # land / validate / dbt / data quality, shared by Airflow and CLI
│   └── backfill.py                # python -m pipeline.backfill --start … --end …
├── dbt/
│   ├── dbt_project.yml  profiles.yml
│   ├── models/{staging,intermediate,marts}/
│   ├── snapshots/snapshots.yml    # SCD2 for customers and agents
│   ├── seeds/                     # sla_policies, channel_targets
│   ├── macros/                    # run_date, incremental_window, surrogate_key, …
│   ├── tests/                     # singular tests + generic/ custom tests
│   └── analyses/                  # point-in-time vs current-team handle time
├── tests/                         # pytest: generator, end-to-end re-runs, DAG integrity
├── docs/
│   ├── BACKFILL.md                # backfill runbook
│   └── diagrams/                  # README diagrams (SVG) and their generator
├── docker/airflow.Dockerfile  docker-compose.yml
├── .github/workflows/ci.yml
└── requirements.txt  requirements-airflow.txt  pyproject.toml  Makefile  LICENSE
```

### Ideas for later

- Handle hard deletes in snapshots (`hard_deletes: new_record`)
- dbt unit tests (`unit_tests:`) for the SLA breach logic and the KPI maths
- Source freshness checks on landing
- Airflow datasets (data-aware scheduling) and one Airflow task per dbt model
- Enforced model contracts on the marts
- A cloud warehouse profile and a slim CI job using `state:modified+`
- OpenLineage events from Airflow and dbt

## License

[MIT](LICENSE) © 2026 Piyush Tiwari
