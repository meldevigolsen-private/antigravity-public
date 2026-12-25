"""Tests for dynamic discovery, manifest persistence, and schema drift detection."""

from __future__ import annotations

from pathlib import Path

from netezza_dq.config import DiscoveryConfig, SettingsConfig
from netezza_dq.engine.discover import discover_views
from netezza_dq.engine.drift import (
    baseline_from_tables,
    detect_drift,
    load_local_baseline,
    save_local_baseline,
)
from netezza_dq.manifest import compute_schema_hash, filter_views, load_manifest, save_manifest
from netezza_dq.models import ColumnInfo, DiscoveredView
from netezza_dq.schemas import build_table
from netezza_dq.warehouse.duckdb_mock import DuckDbMockResource


def test_discover_views_and_manifest_roundtrip(
    tmp_path: Path,
    duckdb_warehouse: DuckDbMockResource,
    base_settings: SettingsConfig,
) -> None:
    views = discover_views(duckdb_warehouse, base_settings.discovery)
    keys = [v.qualified_key for v in views]
    assert keys == ["CORE.V_ACCOUNTS", "CORE.V_TRANSACTIONS", "REF.V_CURRENCIES"]

    manifest_file = tmp_path / "discovered_views.json"
    save_manifest(manifest_file, views, database_name="DEV_DB")
    loaded = load_manifest(manifest_file)
    assert len(loaded) == 3
    assert loaded[0].schema_hash == views[0].schema_hash

    assert [v.qualified_key for v in filter_views(loaded, schemas=["REF"])] == ["REF.V_CURRENCIES"]
    assert [v.qualified_key for v in filter_views(loaded, view_names=["CORE.V_ACCOUNTS"])] == [
        "CORE.V_ACCOUNTS"
    ]


def test_discover_denylist_filters_views(duckdb_warehouse: DuckDbMockResource) -> None:
    cfg = DiscoveryConfig(
        schema_allowlist=["CORE"],
        view_allowlist_patterns=["^V_"],
        view_denylist_patterns=[".*TRANSACTIONS$"],
    )
    views = discover_views(duckdb_warehouse, cfg)
    assert [v.qualified_key for v in views] == ["CORE.V_ACCOUNTS"]


def test_drift_detection_all_states(tmp_path: Path) -> None:
    col_a = ColumnInfo(1, "ID", "INTEGER", False)
    col_b = ColumnInfo(2, "AMT", "NUMERIC(10,2)", True)
    col_b_changed = ColumnInfo(2, "AMT", "DOUBLE", True)
    col_c = ColumnInfo(3, "NEW_COL", "VARCHAR(10)", True)

    v1 = DiscoveredView(
        "DB", "CORE", "V_ONE", "CORE", compute_schema_hash([col_a, col_b]), [col_a, col_b]
    )
    v2 = DiscoveredView("DB", "CORE", "V_REMOVED", "CORE", compute_schema_hash([col_a]), [col_a])

    # Baseline missing initially
    drift_init, rem_init = detect_drift([v1, v2], None)
    assert drift_init[v1.asset_key].status == "baseline_missing"
    assert rem_init == []

    # Save local JSON baseline and mutate views
    bl_path = tmp_path / "baseline.json"
    save_local_baseline(bl_path, [v1, v2])
    baseline = load_local_baseline(bl_path)

    v1_changed = DiscoveredView(
        "DB",
        "CORE",
        "V_ONE",
        "CORE",
        compute_schema_hash([col_a, col_b_changed, col_c]),
        [col_a, col_b_changed, col_c],
    )
    v3_new = DiscoveredView("DB", "CORE", "V_NEW", "CORE", compute_schema_hash([col_a]), [col_a])

    drift, removed = detect_drift([v1_changed, v3_new], baseline)
    assert drift[v1_changed.asset_key].status == "changed"
    assert drift[v1_changed.asset_key].added_columns == ["NEW_COL"]
    assert drift[v1_changed.asset_key].changed_type_columns == ["AMT"]
    assert drift[v3_new.asset_key].status == "new"
    assert [r["view_name"] for r in removed] == ["V_REMOVED"]


def test_baseline_from_parquet_tables() -> None:
    from datetime import date

    dim_assets = build_table(
        "dim_assets",
        [
            {
                "run_id": "r1",
                "run_date": date(2026, 12, 25),
                "asset_key": "netezza/core/v_one",
                "database_name": "DB",
                "schema_name": "CORE",
                "view_name": "V_ONE",
                "owner_name": "CORE",
                "column_count": 1,
                "schema_hash": "h1",
                "schema_drift_status": "unchanged",
                "added_columns": None,
                "removed_columns": None,
                "changed_type_columns": None,
                "is_active": True,
            }
        ],
    )
    fact_cols = build_table(
        "fact_column_metrics",
        [
            {
                "run_id": "r1",
                "run_date": date(2026, 12, 25),
                "asset_key": "netezza/core/v_one",
                "schema_name": "CORE",
                "view_name": "V_ONE",
                "column_order": 1,
                "column_name": "ID",
                "data_type": "INTEGER",
                "type_category": "numeric",
                "nullable_flag": False,
                "total_rows": 10,
                "null_count": 0,
                "null_pct": 0.0,
                "distinct_count": 10,
                "min_value": "1",
                "max_value": "10",
                "numeric_avg": 5.5,
                "numeric_stddev": 3.0,
                "empty_string_count": None,
                "whitespace_only_count": None,
                "zero_count": 0,
                "negative_count": 0,
                "top_n_eligible": False,
                "top_n_skip_reason": "pii_pattern",
            }
        ],
    )
    bl = baseline_from_tables(dim_assets, fact_cols)
    assert bl is not None
    assert bl["netezza/core/v_one"]["columns"] == {"ID": "INTEGER"}
