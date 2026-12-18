from __future__ import annotations

from datetime import date

import pandas as pd

from pipeline.generate_data import ENTITIES, Config, generate

START = date(2026, 1, 1)


def _read(root, entity, d):
    return pd.read_parquet(root / entity / f"dt={d.isoformat()}" / "part-0.parquet")


def test_writes_hive_partitions_for_every_entity(workdir):
    counts = generate(Config(start=START, days=3), workdir)
    assert set(counts) == set(ENTITIES)
    for entity in ENTITIES:
        parts = sorted(p.name for p in (workdir / entity).iterdir())
        assert parts == ["dt=2026-01-01", "dt=2026-01-02", "dt=2026-01-03"]


def test_output_is_deterministic(workdir):
    generate(Config(start=START, days=3, seed=7), workdir / "a")
    generate(Config(start=START, days=3, seed=7), workdir / "b")
    for entity in ENTITIES:
        pd.testing.assert_frame_equal(
            _read(workdir / "a", entity, date(2026, 1, 2)),
            _read(workdir / "b", entity, date(2026, 1, 2)),
        )


def test_partition_does_not_depend_on_range_end(workdir):
    """Landing day D alone (as the daily DAG does) must equal landing D as part of a longer range."""
    d = date(2026, 1, 3)
    generate(Config(start=START, days=3), workdir / "short", only_dates=[d])
    generate(Config(start=START, days=10), workdir / "long")
    for entity in ENTITIES:
        pd.testing.assert_frame_equal(_read(workdir / "short", entity, d), _read(workdir / "long", entity, d))


def test_rewriting_a_partition_overwrites_instead_of_appending(workdir):
    cfg = Config(start=START, days=2)
    generate(cfg, workdir)
    before = _read(workdir, "interactions", date(2026, 1, 2))
    generate(cfg, workdir, only_dates=[date(2026, 1, 2)])
    files = list((workdir / "interactions" / "dt=2026-01-02").iterdir())
    assert len(files) == 1
    pd.testing.assert_frame_equal(before, _read(workdir, "interactions", date(2026, 1, 2)))


def test_injects_late_arrivals_and_duplicates(workdir):
    generate(Config(start=START, days=7), workdir)
    frames = []
    for p in sorted((workdir / "interactions").iterdir()):
        df = pd.read_parquet(p / "part-0.parquet")
        df["dt"] = date.fromisoformat(p.name.split("=")[1])
        frames.append(df)
    interactions = pd.concat(frames)
    late = interactions[interactions["started_at"].dt.date < interactions["dt"]]
    assert len(late) > 0, "expected some late-arriving interactions"
    assert interactions["interaction_id"].duplicated().any(), "expected some duplicate interactions"


def test_dimension_attributes_drift_over_time(workdir):
    generate(Config(start=START, days=5), workdir)
    first = _read(workdir, "customers", date(2026, 1, 1)).set_index("customer_id")
    last = _read(workdir, "customers", date(2026, 1, 5)).set_index("customer_id")
    changed = (first[["segment", "region", "tier"]] != last[["segment", "region", "tier"]]).any(axis=1)
    assert changed.sum() > 0
    assert (last.loc[changed, "updated_at"] > first.loc[changed, "updated_at"]).all()
