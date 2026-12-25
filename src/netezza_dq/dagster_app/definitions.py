"""Env-aware Dagster Definitions factory (dev | test | prod)."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import dagster as dg

from netezza_dq.config import RuntimeSecrets, load_rules, load_settings
from netezza_dq.dagster_app.assets import build_dq_multi_asset, build_external_view_specs
from netezza_dq.io_managers.azure_blob_parquet import AzureBlobParquetIOManager
from netezza_dq.io_managers.local_parquet import LocalParquetIOManager
from netezza_dq.manifest import load_manifest
from netezza_dq.models import DiscoveredView
from netezza_dq.network import apply_normalized_proxy_env
from netezza_dq.warehouse.duckdb_mock import DuckDbMockResource
from netezza_dq.warehouse.netezza_odbc import NetezzaOdbcResource


def build_warehouse_resource(
    secrets: RuntimeSecrets,
    settings_db: str,
    *,
    connect_timeout_sec: int,
    query_timeout_sec: int,
    include_broken_view: bool = False,
) -> Any:
    if secrets.dq_env == "dev":
        return DuckDbMockResource(
            database_name=settings_db,
            include_broken_view=include_broken_view,
        )
    return NetezzaOdbcResource(
        database_name=secrets.netezza_database or settings_db,
        dsn=secrets.netezza_dsn,
        connection_string=secrets.netezza_connection_string,
        driver=secrets.netezza_driver,
        server=secrets.netezza_server,
        port=secrets.netezza_port,
        username=secrets.netezza_user,
        password=secrets.netezza_password,
        connect_timeout_sec=connect_timeout_sec,
        query_timeout_sec=query_timeout_sec,
    )


def build_io_manager(
    secrets: RuntimeSecrets,
    *,
    local_output_dir: str,
    azure_container: str,
    azure_base_prefix: str,
    azure_history_prefix: str,
    azure_latest_prefix: str,
    dry_run: bool = False,
) -> Any:
    if secrets.dq_env in ("dev", "test") or dry_run:
        return LocalParquetIOManager(
            output_dir=secrets.local_output_dir or local_output_dir,
            base_prefix=azure_base_prefix,
            history_prefix=azure_history_prefix,
            latest_prefix=azure_latest_prefix,
        )
    return AzureBlobParquetIOManager(
        container_name=secrets.azure_storage_container or azure_container,
        connection_string=secrets.azure_storage_connection_string,
        account_url=secrets.azure_storage_account_url,
        sas_token=secrets.azure_storage_sas_token,
        http_proxy=secrets.http_proxy,
        https_proxy=secrets.https_proxy,
        ca_bundle_path=secrets.azure_ca_bundle,
        base_prefix=azure_base_prefix,
        history_prefix=azure_history_prefix,
        latest_prefix=azure_latest_prefix,
    )


def build_definitions(
    *,
    secrets: RuntimeSecrets | None = None,
    settings_path: str | Path | None = None,
    rules_path: str | Path | None = None,
    manifest_path: str | Path | None = None,
    views_override: list[DiscoveredView] | None = None,
    dry_run: bool = False,
    warehouse_override: Any | None = None,
    io_manager_override: Any | None = None,
    apply_env: bool = True,
) -> dg.Definitions:
    """Build Dagster Definitions with zero database calls at import time."""
    runtime = secrets if secrets is not None else RuntimeSecrets.from_env()
    if apply_env:
        apply_normalized_proxy_env(
            http_proxy=runtime.http_proxy,
            https_proxy=runtime.https_proxy,
            no_proxy=runtime.no_proxy,
        )
    settings = load_settings(settings_path)
    rules = load_rules(rules_path)
    manifest_target = Path(manifest_path or runtime.manifest_path)
    views = views_override if views_override is not None else load_manifest(manifest_target)

    external_specs = build_external_view_specs(views)
    dq_asset = build_dq_multi_asset(
        views=views,
        settings=settings,
        rules=rules,
        environment=runtime.dq_env,
    )
    dq_job = dg.define_asset_job(
        name="dq_profile_job",
        selection=dg.AssetSelection.assets(dq_asset),
    )

    warehouse = (
        warehouse_override
        if warehouse_override is not None
        else build_warehouse_resource(
            runtime,
            settings.database,
            connect_timeout_sec=settings.execution.connect_timeout_sec,
            query_timeout_sec=settings.execution.query_timeout_sec,
        )
    )
    parquet_io = (
        io_manager_override
        if io_manager_override is not None
        else build_io_manager(
            runtime,
            local_output_dir=settings.storage.local_output_dir,
            azure_container=settings.storage.azure_container,
            azure_base_prefix=settings.storage.azure_base_prefix,
            azure_history_prefix=settings.storage.azure_history_prefix,
            azure_latest_prefix=settings.storage.azure_latest_prefix,
            dry_run=dry_run,
        )
    )

    return dg.Definitions(
        assets=[*external_specs, dq_asset],
        jobs=[dq_job],
        resources={
            "warehouse": warehouse,
            "parquet_io_manager": parquet_io,
        },
    )


# Convenience default export for `dagster dev -m netezza_dq.dagster_app.definitions`
defs = build_definitions(apply_env=False)
