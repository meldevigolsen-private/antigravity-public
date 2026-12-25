"""Tests for Dagster AssetSpecs, Definitions loading, execute_in_process, and CLI exit codes."""

from __future__ import annotations

from pathlib import Path

import dagster as dg

from netezza_dq.cli import main as cli_main
from netezza_dq.config import RuntimeSecrets
from netezza_dq.dagster_app.definitions import build_definitions
from netezza_dq.engine.discover import discover_views
from netezza_dq.io_managers.local_parquet import LocalParquetIOManager
from netezza_dq.manifest import save_manifest
from netezza_dq.schemas import DQ_TABLES, PYARROW_SCHEMAS
from netezza_dq.warehouse.duckdb_mock import DuckDbMockResource


def test_definitions_load_offline_with_external_asset_specs(
    tmp_path: Path,
    duckdb_warehouse: DuckDbMockResource,
) -> None:
    views = discover_views(
        duckdb_warehouse,
        __import__("netezza_dq.config", fromlist=["DiscoveryConfig"]).DiscoveryConfig(),
    )
    manifest = tmp_path / "manifest.json"
    save_manifest(manifest, views, database_name="DEV_DB")

    secrets = RuntimeSecrets(
        dq_env="dev",
        manifest_path=str(manifest),
        local_output_dir=str(tmp_path / "pq"),
    )
    defs = build_definitions(secrets=secrets, manifest_path=manifest)
    repo = defs.get_repository_def()
    asset_keys = set(repo.asset_graph.get_all_asset_keys())

    # External AssetSpec for each discovered view + 6 dq star-schema assets
    for view in views:
        assert (
            dg.AssetKey(["netezza", view.schema_name.lower(), view.view_name.lower()]) in asset_keys
        )
    for table_name in DQ_TABLES:
        assert dg.AssetKey(["dq", table_name]) in asset_keys


def test_execute_in_process_writes_all_six_history_and_latest_tables(
    tmp_path: Path,
    duckdb_warehouse: DuckDbMockResource,
) -> None:
    from netezza_dq.config import DiscoveryConfig

    views = discover_views(duckdb_warehouse, DiscoveryConfig())
    manifest = tmp_path / "manifest.json"
    save_manifest(manifest, views, database_name="DEV_DB")
    out_dir = tmp_path / "parquet"

    secrets = RuntimeSecrets(
        dq_env="dev",
        manifest_path=str(manifest),
        local_output_dir=str(out_dir),
    )
    settings_file = tmp_path / "settings.yaml"
    settings_file.write_text(
        f"environment: dev\nstorage:\n  local_baseline_path: {tmp_path / 'baseline.json'}\n",
        encoding="utf-8",
    )

    defs = build_definitions(
        secrets=secrets,
        settings_path=settings_file,
        manifest_path=manifest,
        warehouse_override=duckdb_warehouse,
        io_manager_override=LocalParquetIOManager(output_dir=str(out_dir)),
    )
    job = defs.resolve_job_def("dq_profile_job")
    result = job.execute_in_process()
    assert result.success

    # All 6 history files and all 6 latest files must exist with canonical schemas & identical timestamp suffix.
    history_stamps: set[str] = set()
    for table_name in DQ_TABLES:
        latest_path = out_dir / "dq" / "latest" / f"{table_name}.parquet"
        assert latest_path.is_file(), f"Missing latest snapshot for {table_name}"
        hist_files = list((out_dir / "dq" / "history" / table_name).rglob("*.parquet"))
        assert len(hist_files) == 1
        history_stamps.add(hist_files[0].name)

    assert len(history_stamps) == 1, f"Expected matching history filenames, got {history_stamps}"

    import pyarrow.parquet as pq

    for table_name in DQ_TABLES:
        tbl = pq.read_table(out_dir / "dq" / "latest" / f"{table_name}.parquet")
        assert tbl.schema == PYARROW_SCHEMAS[table_name]


def test_cli_dev_discover_run_and_preflight(tmp_path: Path, monkeypatch) -> None:
    manifest = tmp_path / "state" / "discovered_views.json"
    out_dir = tmp_path / "parquet"
    dagster_home = tmp_path / "dagster_home"
    settings_file = tmp_path / "settings.yaml"
    settings_file.write_text(
        f"environment: dev\nstorage:\n  local_baseline_path: {tmp_path / 'baseline.json'}\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("DQ_LOCAL_OUTPUT_DIR", str(out_dir))
    monkeypatch.setenv("DAGSTER_HOME", str(dagster_home))

    rc_pre = cli_main(["preflight", "--env", "dev", "--skip-network"])
    assert rc_pre == 0

    rc_disc = cli_main(
        ["discover", "--env", "dev", "--manifest", str(manifest), "--settings", str(settings_file)]
    )
    assert rc_disc == 0
    assert manifest.is_file()

    rc_run = cli_main(
        ["run", "--env", "dev", "--manifest", str(manifest), "--settings", str(settings_file)]
    )
    assert rc_run == 0
    assert (out_dir / "dq" / "latest" / "dim_runs.parquet").is_file()
