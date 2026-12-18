# Backfill runbook

How to (re)process **N days** of support data without double counting, and how to pick between
*replay*, *wider lookback* and *full refresh*.

> **TL;DR** — Replay the days in order with the backfill DAG (or `python -m pipeline.backfill`).
> Every step is idempotent for its `run_date`, so re-running a day — once, twice, or out of order —
> converges to the same tables.

```bash
# Airflow (docker compose)
airflow dags trigger support_backfill \
  --conf '{"start_date": "2026-01-01", "end_date": "2026-01-14", "full_refresh_first": false}'

# or the daily DAG's own catch-up semantics (runs stay in order: max_active_runs=1)
airflow dags backfill support_daily -s 2026-01-01 -e 2026-01-14 --reset-dagruns

# Local, no Airflow — identical code path
python -m pipeline.backfill --start 2026-01-01 --end 2026-01-14
```

---

## 1. Why re-running a day cannot double count

Each layer is idempotent with respect to the logical date `run_date` (Airflow's `ds`):

| Layer | Mechanism | What a re-run does |
|---|---|---|
| **Landing** (`land_raw_partition`) | Writes to `data/raw/<entity>/dt=<ds>/` after deleting that folder | Replaces the partition; never appends. The generator is seeded, so content is identical. |
| **Staging** (views) | `where dt <= run_date` + `qualify row_number() … = 1` on the natural key | Sees exactly what had landed as of `run_date`; in-partition duplicates and CDC versions collapse to one row. |
| **Snapshots** (`snap_customers`, `snap_agents`) | `timestamp` strategy on the source `updated_at` | A replay with no newer `updated_at` inserts nothing. Older replays are ignored. |
| **`fct_interactions`** | `merge` on `interaction_id`, window `_loaded_dt ∈ [run_date − lookback, run_date]` | Upserts the same keys with the same values. |
| **`fct_tickets`** | `merge` on `ticket_id`, window on `_last_loaded_dt`, guarded by `merge_update_condition: source._last_loaded_dt >= target._last_loaded_dt` | Same values for the same day; an **older** replay can't overwrite newer state. |
| **`agg_daily_support_kpis`** | `merge` on `(kpi_date, channel)`; every date in the window is **recomputed from the facts** | Replaces each day's numbers — it never adds a delta on top. |
| **DQ** (`data_quality`) | Read-only | — |

These properties are enforced by tests, not just by convention:

* `tests/test_pipeline_idempotency.py::test_replaying_days_does_not_double_count` — builds 3 days,
  replays days 2–3, then replays day 1 *out of order*; every mart must be row-for-row unchanged.
* `tests/test_pipeline_idempotency.py::test_incremental_matches_full_refresh` — the day-by-day
  incremental result must equal a one-shot `--full-refresh` build.
* dbt singular tests `assert_interactions_loaded_exactly_once` and
  `assert_kpis_reconcile_with_fct_tickets` run on every `dbt build`.

## 2. The incremental lookback window

```
                lookback_days = 3
          ┌───────────────────────────┐
  dt:  …  D-4   D-3   D-2   D-1    D   │  D+1 …   (invisible: dt > run_date)
               └──── re-read and merged ┘
```

* The window is **anchored on `run_date`**, not on `max(...)` of the target table. That's what makes
  a backfill of an *older* day reprocess that day's window (instead of an empty window).
* `lookback_days` must be **≥ the maximum lateness** of source data. The generator produces data at
  most 1 day late, the default is 3.
* If late data can be older than the window (e.g. an upstream re-delivery of last month), use a
  **one-off wider window** instead of a full refresh:

  ```bash
  cd dbt
  dbt build --vars '{run_date: "2026-01-14", lookback_days: 30}' --select fct_interactions+ fct_tickets+
  ```

## 3. Choosing a mode

| Situation | Mode | Command | Cost | Notes |
|---|---|---|---|---|
| Missed / failed daily runs; upstream re-delivered a few days | **Replay** (default) | backfill DAG over the affected dates | O(days × window) | Safe to repeat. Keeps SCD2 history intact. |
| Late data older than `lookback_days`, few affected days | **Wider lookback, single run** | `--vars '{lookback_days: N}'` for the latest `run_date` | O(N days) once | Doesn't touch snapshots; fastest fix. |
| Model logic changed (new column, bug fix in a metric) | **Full refresh of incrementals** | `full_refresh_first: true` (or `dbt build --full-refresh -s fct_tickets+`) | O(all history) | Rebuilds facts/aggregates from all landed partitions. **Snapshots are not affected** by `--full-refresh`. |
| SCD2 history itself is wrong (bad source `updated_at`, wrong snapshot config) | **Rebuild history** | drop `snapshots.*` tables, then replay from the first date in order | O(all history) | Only way to rebuild Type 2 history: each day's dimension export must be snapshotted in order. |

### Full-refresh trade-offs

* ✅ Simplest mental model; removes any drift from past logic changes.
* ❌ Cost grows with history; locks the DuckDB file for the duration (single writer).
* ❌ Doesn't rebuild snapshots — and a dimension snapshot taken *after the fact* only knows today's
  attributes. Point-in-time joins for older facts would then fall back to the first known version
  (opened back to 1900-01-01 in `dim_*`).
* ❌ On a real warehouse, a full refresh changes the table out from under consumers; prefer a
  blue/green swap (build to a new schema, then swap) for large tables.

## 4. Step-by-step runbook (replay N days)

1. **Scope** — decide `start_date` / `end_date`. Include `lookback_days` extra days *before* the
   first affected date if you're unsure when the bad data started.
2. **Pause** the `support_daily` DAG so a scheduled run doesn't interleave with the backfill
   (DuckDB has a single writer, and snapshots want ordered days).
3. **Check source availability** — every `dt=` partition in range must be landable. The
   `validate_landing` task fails fast on missing/empty partitions.
4. **Trigger** `support_backfill` with the range. Days run sequentially, oldest first. Each day
   runs: land → validate → `dbt build --vars {run_date: <day>}` → DQ checks.
5. **If it fails** on day *k*: fix the cause, re-trigger with `resume_from: <day k>` (or just re-run
   the full range — completed days are recomputed to identical results).
6. **Verify**:

   ```sql
   -- exactly-once: should return 0 rows
   select interaction_id, count(*) from marts.fct_interactions group by 1 having count(*) > 1;

   -- KPIs reconcile with facts: should return 0 rows
   select kpi_date, channel from marts.agg_daily_support_kpis k
   left join (select created_date, channel, count(*) n from marts.fct_tickets group by 1, 2) f
     on f.created_date = k.kpi_date and f.channel = k.channel
   where coalesce(f.n, 0) <> k.tickets_created;

   -- SCD2 sanity: one current row per customer
   select customer_id from marts.dim_customers group by 1 having count(*) filter (where is_current) <> 1;
   ```

   (`dbt build` already runs all of these as tests; the queries are for ad-hoc confirmation.)
7. **Unpause** `support_daily`. With `catchup=True` it continues from the next un-run interval.

## 5. Gotchas

* **Don't run days in parallel.** Facts would survive it (merge + update guard), but snapshots would
  record dimension changes out of order and DuckDB would serialise writers anyway.
* **Don't append.** Any new incremental model must declare a `unique_key` and a `merge` (or
  `delete+insert`) strategy. `append` + replay = double counting, and
  `assert_kpis_reconcile_with_fct_tickets` will catch it.
* **`run_date` unset** means "everything landed up to today" — fine for ad-hoc dev, never for
  orchestration. The DAGs always pass it.
* **Hard deletes** in the source are not modelled (snapshots use the default `hard_deletes: ignore`).
  See the roadmap in the README.
