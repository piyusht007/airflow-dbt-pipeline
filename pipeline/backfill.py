"""Local backfill runner (same code path the Airflow backfill DAG uses).

Examples
--------
    # replay a range day by day (idempotent; safe to re-run)
    python -m pipeline.backfill --start 2026-01-01 --end 2026-01-14

    # rebuild everything from scratch, then replay to rebuild SCD2 history in order
    python -m pipeline.backfill --start 2026-01-01 --end 2026-01-14 --full-refresh-first

See docs/BACKFILL.md for the reasoning behind each mode.
"""

from __future__ import annotations

import argparse
from datetime import date

from pipeline.tasks import Settings, daterange, run_day


def backfill(
    start: date, end: date, full_refresh_first: bool = False, settings: Settings | None = None
) -> dict[date, dict[str, int]]:
    """Process each logical date **sequentially and in order**.

    Order matters for the SCD2 snapshots (each run captures the dimension as of that day);
    the incremental facts would tolerate any order thanks to merge + update guards.
    """
    s = settings or Settings()
    results: dict[date, dict[str, int]] = {}
    for i, d in enumerate(daterange(start, end)):
        print(f"=== backfill {d} ({i + 1}) ===", flush=True)
        results[d] = run_day(d, full_refresh=full_refresh_first and i == 0, settings=s)
    return results


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(description="Backfill the support pipeline for a date range.")
    p.add_argument("--start", type=date.fromisoformat, required=True)
    p.add_argument("--end", type=date.fromisoformat, required=True)
    p.add_argument(
        "--full-refresh-first",
        action="store_true",
        help="run the first day with --full-refresh (rebuilds incremental tables; snapshots are never truncated)",
    )
    args = p.parse_args(argv)
    for d, metrics in backfill(args.start, args.end, args.full_refresh_first).items():
        print(d, metrics)


if __name__ == "__main__":
    main()
