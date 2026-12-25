"""Schema drift detection against previous latest Parquet or local JSON baseline."""

from __future__ import annotations

import json
import os
import tempfile
from collections import defaultdict
from pathlib import Path
from typing import Any

import pyarrow as pa

from netezza_dq.models import DiscoveredView, DriftResult


def baseline_from_tables(
    dim_assets: pa.Table | None,
    fact_column_metrics: pa.Table | None,
) -> dict[str, dict[str, Any]] | None:
    """Build baseline map ``{asset_key: {database_name, schema_name, view_name, owner_name, schema_hash, columns: {COL: TYPE}}}``."""
    if dim_assets is None or dim_assets.num_rows == 0:
        return None

    col_lookup: dict[str, dict[str, str]] = defaultdict(dict)
    if fact_column_metrics is not None and fact_column_metrics.num_rows > 0:
        for row in fact_column_metrics.to_pylist():
            col_lookup[str(row["asset_key"])][str(row["column_name"]).upper()] = str(
                row["data_type"]
            ).upper()

    baseline: dict[str, dict[str, Any]] = {}
    for row in dim_assets.to_pylist():
        if not row.get("is_active", True):
            continue
        asset_key = str(row["asset_key"])
        baseline[asset_key] = {
            "database_name": str(row["database_name"]),
            "schema_name": str(row["schema_name"]),
            "view_name": str(row["view_name"]),
            "owner_name": str(row["owner_name"]),
            "schema_hash": str(row["schema_hash"]),
            "columns": col_lookup.get(asset_key, {}),
        }
    return baseline if baseline else None


def load_local_baseline(path: str | Path | None) -> dict[str, dict[str, Any]] | None:
    if path is None:
        return None
    target = Path(path)
    if not target.is_file():
        return None
    raw = json.loads(target.read_text(encoding="utf-8"))
    return raw.get("assets") if isinstance(raw, dict) else None


def save_local_baseline(path: str | Path | None, views: list[DiscoveredView]) -> None:
    if path is None:
        return
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        "version": 1,
        "assets": {
            v.asset_key: {
                "database_name": v.database_name,
                "schema_name": v.schema_name,
                "view_name": v.view_name,
                "owner_name": v.owner_name,
                "schema_hash": v.schema_hash,
                "columns": {c.column_name.upper(): c.data_type.upper() for c in v.columns},
            }
            for v in views
        },
    }
    fd, tmp_name = tempfile.mkstemp(dir=target.parent, prefix=".baseline_", suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(payload, fh, indent=2)
            fh.write("\n")
        os.replace(tmp_name, target)
    except Exception:
        if os.path.exists(tmp_name):
            os.unlink(tmp_name)
        raise


def detect_drift(
    current_views: list[DiscoveredView],
    baseline: dict[str, dict[str, Any]] | None,
) -> tuple[dict[str, DriftResult], list[dict[str, Any]]]:
    """Compare current views against baseline; returns per-view drift and removed view dicts."""
    drift_by_key: dict[str, DriftResult] = {}
    if baseline is None:
        for view in current_views:
            drift_by_key[view.asset_key] = DriftResult(
                asset_key=view.asset_key,
                status="baseline_missing",
            )
        return drift_by_key, []

    current_keys = {v.asset_key for v in current_views}
    for view in current_views:
        prev = baseline.get(view.asset_key)
        if prev is None:
            drift_by_key[view.asset_key] = DriftResult(asset_key=view.asset_key, status="new")
            continue
        if prev.get("schema_hash") == view.schema_hash:
            drift_by_key[view.asset_key] = DriftResult(
                asset_key=view.asset_key,
                status="unchanged",
            )
            continue

        prev_cols: dict[str, str] = {
            k.upper(): str(v).upper() for k, v in prev.get("columns", {}).items()
        }
        curr_cols: dict[str, str] = {
            c.column_name.upper(): c.data_type.upper() for c in view.columns
        }
        added = sorted(curr_cols.keys() - prev_cols.keys())
        removed = sorted(prev_cols.keys() - curr_cols.keys())
        changed_types = sorted(
            col for col in (curr_cols.keys() & prev_cols.keys()) if curr_cols[col] != prev_cols[col]
        )
        status = "changed" if (added or removed or changed_types) else "unchanged"
        drift_by_key[view.asset_key] = DriftResult(
            asset_key=view.asset_key,
            status=status,
            added_columns=added,
            removed_columns=removed,
            changed_type_columns=changed_types,
        )

    removed_assets: list[dict[str, Any]] = []
    for key, prev in sorted(baseline.items()):
        if key not in current_keys:
            removed_assets.append(
                {
                    "asset_key": key,
                    "database_name": prev["database_name"],
                    "schema_name": prev["schema_name"],
                    "view_name": prev["view_name"],
                    "owner_name": prev["owner_name"],
                    "column_count": len(prev.get("columns", {})),
                    "schema_hash": prev["schema_hash"],
                }
            )
    return drift_by_key, removed_assets
