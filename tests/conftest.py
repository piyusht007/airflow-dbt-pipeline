from __future__ import annotations

import shutil
from pathlib import Path

import pytest

PROJECT_ROOT = Path(__file__).resolve().parents[1]
# Scratch space lives inside the repo (gitignored) rather than the system temp dir.
WORK_ROOT = PROJECT_ROOT / ".pytest_work"


@pytest.fixture
def workdir(request) -> Path:
    path = WORK_ROOT / request.node.name
    if path.exists():
        shutil.rmtree(path)
    path.mkdir(parents=True)
    yield path
    shutil.rmtree(path, ignore_errors=True)


def pytest_sessionfinish(session, exitstatus):
    shutil.rmtree(WORK_ROOT, ignore_errors=True)
