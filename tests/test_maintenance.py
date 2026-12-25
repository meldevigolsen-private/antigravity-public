"""Tests for DAGSTER_HOME pruning and log file rotation."""

from __future__ import annotations

import os
import time
from pathlib import Path

from netezza_dq.maintenance import prune_dagster_home, rotate_log_files


def test_rotate_log_files_keeps_newest(tmp_path: Path) -> None:
    log_dir = tmp_path / "logs"
    log_dir.mkdir()
    now = time.time()
    for i in range(5):
        f = log_dir / f"run_{i}.log"
        f.write_text(f"log {i}")
        os.utime(f, (now - (5 - i) * 60, now - (5 - i) * 60))

    removed = rotate_log_files(log_dir, keep_files=2)
    assert removed == 3
    remaining = sorted(p.name for p in log_dir.glob("*.log"))
    assert remaining == ["run_3.log", "run_4.log"]


def test_prune_dagster_home_missing_dir_is_noop(tmp_path: Path) -> None:
    stats = prune_dagster_home(tmp_path / "does_not_exist", keep_days=30)
    assert stats == {"deleted_runs": 0, "deleted_log_dirs": 0}


def test_prune_dagster_home_removes_stale_storage_dirs(tmp_path: Path) -> None:
    home = tmp_path / "dagster_home"
    storage = home / "storage"
    old_dir = storage / "old-run"
    new_dir = storage / "new-run"
    old_dir.mkdir(parents=True)
    new_dir.mkdir(parents=True)

    old_ts = time.time() - 40 * 86400
    os.utime(old_dir, (old_ts, old_ts))

    stats = prune_dagster_home(home, keep_days=30)
    assert stats["deleted_log_dirs"] == 1
    assert not old_dir.exists()
    assert new_dir.exists()
