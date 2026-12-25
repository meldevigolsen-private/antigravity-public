"""Maintenance helpers for DAGSTER_HOME SQLite pruning and log rotation."""

from __future__ import annotations

import shutil
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path

import dagster as dg


def prune_dagster_home(dagster_home: str | Path | None, *, keep_days: int = 30) -> dict[str, int]:
    """Delete Dagster runs, compute logs, and event logs older than ``keep_days``."""
    deleted_runs = 0
    deleted_log_dirs = 0

    if not dagster_home:
        return {"deleted_runs": 0, "deleted_log_dirs": 0}
    home_path = Path(dagster_home)
    if not home_path.is_dir():
        return {"deleted_runs": 0, "deleted_log_dirs": 0}

    cutoff_dt = datetime.now(UTC) - timedelta(days=keep_days)
    cutoff_ts = cutoff_dt.timestamp()

    with dg.DagsterInstance.from_config(str(home_path)) as instance:
        old_runs = instance.get_runs(
            filters=dg.RunsFilter(created_before=cutoff_dt),
        )
        for run in old_runs:
            instance.delete_run(run.run_id)
            deleted_runs += 1

    # Also prune stale compute log subdirectories under storage/
    storage_dir = home_path / "storage"
    if storage_dir.is_dir():
        for child in storage_dir.iterdir():
            if child.is_dir() and child.stat().st_mtime < cutoff_ts:
                shutil.rmtree(child, ignore_errors=True)
                deleted_log_dirs += 1

    return {"deleted_runs": deleted_runs, "deleted_log_dirs": deleted_log_dirs}


def rotate_log_files(log_dir: str | Path | None, *, keep_files: int = 14) -> int:
    """Keep the newest ``keep_files`` .log files in ``log_dir`` and delete older ones."""
    if not log_dir:
        return 0
    target = Path(log_dir)
    if not target.is_dir():
        return 0

    logs = sorted(
        (p for p in target.glob("*.log") if p.is_file()),
        key=lambda p: (p.stat().st_mtime, p.name),
        reverse=True,
    )
    removed = 0
    for stale in logs[max(keep_files, 0) :]:
        stale.unlink(missing_ok=True)
        removed += 1
    return removed


def make_timestamped_log_path(log_dir: str | Path, prefix: str = "netezza_dq") -> Path:
    target = Path(log_dir)
    target.mkdir(parents=True, exist_ok=True)
    stamp = time.strftime("%Y%m%d_%H%M%S", time.gmtime())
    return target / f"{prefix}_{stamp}.log"
