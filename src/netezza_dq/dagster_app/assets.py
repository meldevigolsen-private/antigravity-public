"""Dagster external AssetSpecs and batched star-schema @multi_asset."""

from collections.abc import Iterator
from datetime import UTC, datetime
from typing import Any

import dagster as dg
import pyarrow as pa
from pydantic import Field

from netezza_dq import __version__
from netezza_dq.config import RulesConfig, SettingsConfig
from netezza_dq.engine.assembler import assemble_star_schema_tables
from netezza_dq.engine.drift import (
    baseline_from_tables,
    load_local_baseline,
    save_local_baseline,
)
from netezza_dq.engine.profiler import run_profiling
from netezza_dq.manifest import filter_views
from netezza_dq.models import DiscoveredView, RunContext
from netezza_dq.schemas import DQ_TABLES


class DqRunConfig(dg.Config):
    """Per-run filtering and execution flags passed via run_config."""

    schema_filter: list[str] = Field(default_factory=list)
    view_filter: list[str] = Field(default_factory=list)
    dry_run: bool = False


def build_external_view_specs(views: list[DiscoveredView]) -> list[dg.AssetSpec]:
    """Represent each discovered Netezza view as a Dagster external AssetSpec."""
    specs: list[dg.AssetSpec] = []
    for view in views:
        specs.append(
            dg.AssetSpec(
                key=dg.AssetKey(["netezza", view.schema_name.lower(), view.view_name.lower()]),
                group_name=f"netezza_{view.schema_name.lower()}",
                description=(
                    f"External Netezza view {view.database_name}.{view.schema_name}.{view.view_name}"
                ),
                metadata={
                    "database": view.database_name,
                    "schema": view.schema_name,
                    "view": view.view_name,
                    "owner": view.owner_name,
                    "column_count": len(view.columns),
                    "schema_hash": view.schema_hash,
                },
                kinds={"netezza", "view"},
            )
        )
    return specs


def build_dq_multi_asset(
    views: list[DiscoveredView],
    settings: SettingsConfig,
    rules: RulesConfig,
    *,
    environment: str,
) -> dg.AssetsDefinition:
    """Create one batched @multi_asset depending on all view specs and emitting 6 Parquet tables."""
    deps = [dg.AssetKey(["netezza", v.schema_name.lower(), v.view_name.lower()]) for v in views]
    outs = {
        table_name: dg.AssetOut(
            key=dg.AssetKey(["dq", table_name]),
            io_manager_key="parquet_io_manager",
            group_name="dq_star_schema",
            description=f"Power BI star-schema Parquet table '{table_name}'.",
            kinds={"parquet"},
        )
        for table_name in DQ_TABLES
    }

    @dg.multi_asset(
        name="netezza_dq_star_schema",
        deps=deps,
        outs=outs,
        required_resource_keys={"warehouse", "parquet_io_manager"},
    )
    def _netezza_dq_star_schema(
        context: dg.AssetExecutionContext,
        config: DqRunConfig,
    ) -> Iterator[dg.Output[pa.Table]]:
        warehouse: Any = context.resources.warehouse
        io_manager: Any = context.resources.parquet_io_manager

        selected = filter_views(
            views,
            schemas=config.schema_filter or None,
            view_names=config.view_filter or None,
        )
        is_subset_run = bool(config.schema_filter or config.view_filter)

        # Load schema-drift baseline from latest Parquet snapshots, falling back to local JSON.
        baseline = None
        if not config.dry_run:
            try:
                latest_assets = io_manager.load_latest_table("dim_assets")
                latest_cols = io_manager.load_latest_table("fact_column_metrics")
                baseline = baseline_from_tables(latest_assets, latest_cols)
            except Exception as exc:
                context.log.warning(
                    f"Could not read latest Parquet baseline ({exc}); falling back to local cache."
                )
        if baseline is None:
            baseline = load_local_baseline(settings.storage.local_baseline_path)

        started_at = datetime.now(UTC).replace(tzinfo=None)
        current_run_id = context.run.run_id
        if hasattr(io_manager, "register_run_timestamp"):
            io_manager.register_run_timestamp(current_run_id, started_at)
        run_ctx = RunContext(
            run_id=current_run_id,
            run_date=started_at.date(),
            started_at_utc=started_at,
            environment=environment,
            bundle_version=__version__,
        )

        result = run_profiling(
            warehouse=warehouse,
            views_to_profile=selected,
            all_discovered_views=views,
            run_ctx=run_ctx,
            settings=settings,
            rules=rules,
            baseline=baseline,
        )

        if not is_subset_run and not config.dry_run:
            save_local_baseline(settings.storage.local_baseline_path, views)
        elif is_subset_run:
            # Keep baseline clean: drop removed_assets warnings on subset test runs.
            result.removed_assets = []
            result.extra_checks = []

        tables = assemble_star_schema_tables(result)
        context.log.info(
            f"DQ run complete: status={result.overall_status} "
            f"profiled={result.views_profiled} failed_views={result.views_failed} "
            f"failed_error_checks={result.failed_error_checks} "
            f"exit_code={result.exit_code}"
        )

        iso_started = started_at.isoformat()
        for table_name in DQ_TABLES:
            yield dg.Output(
                tables[table_name],
                output_name=table_name,
                metadata={
                    "run_started_at_utc": iso_started,
                    "dq_exit_code": result.exit_code,
                    "overall_status": result.overall_status,
                    "views_profiled": result.views_profiled,
                    "views_failed": result.views_failed,
                    "failed_error_checks": result.failed_error_checks,
                },
            )

    return _netezza_dq_star_schema
