"""Seeded synthetic data generator for a generic customer-support domain.

Produces Hive-style daily partitions (``<out>/<entity>/dt=YYYY-MM-DD/part-0.parquet``)
for four entities:

* ``customers``    - full daily export of the customer dimension (attributes drift over time)
* ``agents``       - full daily export of the support-agent dimension
* ``tickets``      - change records: a row is emitted on the day a ticket is created and
                     again on every day its status changes (CDC-style)
* ``interactions`` - customer/agent touches (chat, voice, email) with handle time and CSAT

Realistic messiness is injected on purpose so the dbt models have something to handle:

* ~5% of interactions arrive one day late (land in partition ``event_date + 1``)
* ~1% of interaction rows are exact duplicates within a partition
* tickets are updated on later days than they are created

The whole date range is simulated from a single seed, so the output is fully
deterministic: re-generating any partition yields identical rows, which is what makes
the ingest step idempotent.
"""

from __future__ import annotations

import argparse
import random
import shutil
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from pathlib import Path

import pandas as pd

CHANNELS = ["chat", "voice", "email"]
PRIORITIES = ["low", "medium", "high", "urgent"]
PRIORITY_WEIGHTS = [0.35, 0.40, 0.18, 0.07]
CATEGORIES = ["billing", "technical", "account", "shipping", "general"]
SEGMENTS = ["consumer", "smb", "enterprise"]
REGIONS = ["NA", "EMEA", "APAC", "LATAM"]
TIERS = ["bronze", "silver", "gold"]
TEAMS = ["tier1", "tier2", "billing", "technical"]
SITES = ["remote", "hub-east", "hub-west"]
SKILLS = [1, 2, 3, 4, 5]
SENTIMENTS = ["negative", "neutral", "positive"]
ENTITIES = ["customers", "agents", "tickets", "interactions"]
HANDLE_TIME_MEAN = {"chat": 540, "voice": 420, "email": 300}


@dataclass
class Config:
    start: date
    days: int
    seed: int = 42
    n_customers: int = 200
    n_agents: int = 25
    tickets_per_day: int = 60
    late_rate: float = 0.05
    dup_rate: float = 0.01

    @property
    def dates(self) -> list[date]:
        return [self.start + timedelta(days=i) for i in range(self.days)]


@dataclass
class Simulation:
    customers: dict[date, list[dict]] = field(default_factory=dict)
    agents: dict[date, list[dict]] = field(default_factory=dict)
    tickets: dict[date, list[dict]] = field(default_factory=lambda: defaultdict(list))
    interactions: dict[date, list[dict]] = field(default_factory=lambda: defaultdict(list))


def _ts(d: date, rng: random.Random, start_hour: int = 7, end_hour: int = 21) -> datetime:
    seconds = rng.randint(start_hour * 3600, end_hour * 3600 - 1)
    return datetime(d.year, d.month, d.day) + timedelta(seconds=seconds)


def _public(t: dict) -> dict:
    return {k: v for k, v in t.items() if not k.startswith("_")}


def simulate(cfg: Config) -> Simulation:
    rng = random.Random(cfg.seed)
    sim = Simulation()
    day0 = datetime(cfg.start.year, cfg.start.month, cfg.start.day)

    customers = [
        {
            "customer_id": f"C{i:05d}",
            "customer_name": f"Customer {i:05d}",
            "email": f"customer{i:05d}@example.com",
            "segment": rng.choice(SEGMENTS),
            "region": rng.choice(REGIONS),
            "tier": rng.choice(TIERS),
            "updated_at": day0 - timedelta(days=30),
        }
        for i in range(1, cfg.n_customers + 1)
    ]
    agents = [
        {
            "agent_id": f"A{i:03d}",
            "agent_name": f"Agent {i:03d}",
            "team": rng.choice(TEAMS),
            "skill_level": rng.choice(SKILLS),
            "site": rng.choice(SITES),
            "is_active": True,
            "updated_at": day0 - timedelta(days=30),
        }
        for i in range(1, cfg.n_agents + 1)
    ]

    ticket_seq = 0
    interaction_seq = 0
    open_tickets: list[dict] = []
    last_day = cfg.dates[-1]

    for d in cfg.dates:
        # --- slowly changing dimension drift ---------------------------------------------
        if d != cfg.start:
            for c in rng.sample(customers, k=max(1, cfg.n_customers // 50)):
                attr = rng.choice(["segment", "region", "tier"])
                pool = {"segment": SEGMENTS, "region": REGIONS, "tier": TIERS}[attr]
                c[attr] = rng.choice([v for v in pool if v != c[attr]])
                c["updated_at"] = _ts(d, rng, 0, 6)
            if rng.random() < 0.5:
                a = rng.choice(agents)
                if rng.random() < 0.5:
                    a["team"] = rng.choice([t for t in TEAMS if t != a["team"]])
                else:
                    a["skill_level"] = min(5, a["skill_level"] + 1)
                a["updated_at"] = _ts(d, rng, 0, 6)
        sim.customers[d] = [dict(c) for c in customers]
        sim.agents[d] = [dict(a) for a in agents]
        active_agents = [a for a in agents if a["is_active"]]

        # --- new tickets ---------------------------------------------------------------------
        n_new = max(1, int(rng.gauss(cfg.tickets_per_day, cfg.tickets_per_day * 0.15)))
        for _ in range(n_new):
            ticket_seq += 1
            created = _ts(d, rng)
            resolve_offset = rng.choices([0, 1, 2, 3, 5], [0.45, 0.3, 0.12, 0.08, 0.05])[0]
            t = {
                "ticket_id": f"T{ticket_seq:07d}",
                "customer_id": rng.choice(customers)["customer_id"],
                "channel": rng.choice(CHANNELS),
                "priority": rng.choices(PRIORITIES, PRIORITY_WEIGHTS)[0],
                "category": rng.choice(CATEGORIES),
                "status": "open",
                "assigned_agent_id": rng.choice(active_agents)["agent_id"],
                "created_at": created,
                "updated_at": created,
                "resolved_at": None,
                "_resolve_day": d + timedelta(days=resolve_offset),
            }
            open_tickets.append(t)
            sim.tickets[d].append(_public(t))

        # --- interactions + status transitions for open tickets ------------------------------
        still_open = []
        for t in open_tickets:
            for _ in range(rng.choice([1, 1, 2])):
                interaction_seq += 1
                floor = t["created_at"] if t["created_at"].date() == d else datetime(d.year, d.month, d.day, 7)
                started = floor + timedelta(minutes=rng.randint(2, 180))
                handle = int(max(30, rng.gauss(HANDLE_TIME_MEAN[t["channel"]], 120)))
                row = {
                    "interaction_id": f"I{interaction_seq:08d}",
                    "ticket_id": t["ticket_id"],
                    "agent_id": t["assigned_agent_id"],
                    "channel": t["channel"],
                    "started_at": started,
                    "ended_at": started + timedelta(seconds=handle),
                    "handle_time_sec": handle,
                    "csat_score": rng.choice([None, None, 1, 2, 3, 4, 4, 5, 5, 5]),
                    "sentiment": rng.choices(SENTIMENTS, [0.2, 0.5, 0.3])[0],
                }
                # Always draw both numbers so the RNG stream (and therefore every partition)
                # is independent of where the simulated range ends.
                is_late = rng.random() < cfg.late_rate
                is_dup = rng.random() < cfg.dup_rate
                landing_day = d + timedelta(days=1) if is_late else d
                if landing_day <= last_day:
                    sim.interactions[landing_day].append(row)
                    if is_dup:
                        sim.interactions[landing_day].append(dict(row))

            if t["_resolve_day"] <= d:
                resolved = max(t["updated_at"] + timedelta(minutes=10), _ts(d, rng, 12, 24))
                t["status"] = "resolved"
                t["resolved_at"] = resolved
                t["updated_at"] = resolved
                sim.tickets[d].append(_public(t))
            else:
                if t["status"] == "open":
                    t["status"] = "pending"
                    t["updated_at"] = max(t["updated_at"] + timedelta(minutes=5), _ts(d, rng, 21, 24))
                    sim.tickets[d].append(_public(t))
                still_open.append(t)
        open_tickets = still_open

    return sim


SCHEMAS: dict[str, dict[str, str]] = {
    "customers": {"updated_at": "datetime64[us]"},
    "agents": {"updated_at": "datetime64[us]", "skill_level": "int32", "is_active": "bool"},
    "tickets": {
        "created_at": "datetime64[us]",
        "updated_at": "datetime64[us]",
        "resolved_at": "datetime64[us]",
    },
    "interactions": {
        "started_at": "datetime64[us]",
        "ended_at": "datetime64[us]",
        "handle_time_sec": "int32",
        "csat_score": "Int32",
    },
}
COLUMNS: dict[str, list[str]] = {
    "customers": ["customer_id", "customer_name", "email", "segment", "region", "tier", "updated_at"],
    "agents": ["agent_id", "agent_name", "team", "skill_level", "site", "is_active", "updated_at"],
    "tickets": [
        "ticket_id",
        "customer_id",
        "channel",
        "priority",
        "category",
        "status",
        "assigned_agent_id",
        "created_at",
        "updated_at",
        "resolved_at",
    ],
    "interactions": [
        "interaction_id",
        "ticket_id",
        "agent_id",
        "channel",
        "started_at",
        "ended_at",
        "handle_time_sec",
        "csat_score",
        "sentiment",
    ],
}


def write_partition(df: pd.DataFrame, out: Path, entity: str, d: date) -> Path:
    """Overwrite exactly one partition directory -> re-running is idempotent."""
    part_dir = out / entity / f"dt={d.isoformat()}"
    if part_dir.exists():
        shutil.rmtree(part_dir)
    part_dir.mkdir(parents=True)
    path = part_dir / "part-0.parquet"
    df.to_parquet(path, index=False)
    return path


def generate(cfg: Config, out: Path, only_dates: list[date] | None = None) -> dict[str, int]:
    """Simulate the full range and write the requested partitions. Returns row counts."""
    sim = simulate(cfg)
    targets = only_dates or cfg.dates
    unknown = [d for d in targets if d not in cfg.dates]
    if unknown:
        raise ValueError(f"dates outside simulated range: {unknown}")
    counts: dict[str, int] = defaultdict(int)
    for d in targets:
        for entity in ENTITIES:
            rows = getattr(sim, entity).get(d, [])
            df = pd.DataFrame(rows, columns=COLUMNS[entity]).astype(SCHEMAS[entity])
            write_partition(df, out, entity, d)
            counts[entity] += len(df)
    return dict(counts)


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(description="Generate synthetic support-ticket partitions.")
    p.add_argument("--start", type=date.fromisoformat, default=date(2026, 1, 1))
    p.add_argument("--days", type=int, default=14)
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--out", type=Path, default=Path("data/raw"))
    p.add_argument(
        "--only-date",
        type=date.fromisoformat,
        action="append",
        help="write only this partition (repeatable); the full range is still simulated",
    )
    args = p.parse_args(argv)
    cfg = Config(start=args.start, days=args.days, seed=args.seed)
    counts = generate(cfg, args.out, args.only_date)
    print(f"wrote partitions to {args.out}: " + ", ".join(f"{k}={v}" for k, v in counts.items()))


if __name__ == "__main__":
    main()
