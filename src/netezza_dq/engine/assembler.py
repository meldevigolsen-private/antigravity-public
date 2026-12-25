"""Assemble RunExecutionResult into the 6 canonical star-schema PyArrow tables."""

from __future__ import annotations

import pyarrow as pa

from netezza_dq.models import RunExecutionResult
from netezza_dq.schemas import build_table


def assemble_star_schema_tables(result: RunExecutionResult) -> dict[str, pa.Table]:
    ctx = result.run_context
    all_checks = result.all_checks
    failed_checks = sum(1 for c in all_checks if not c["passed"])
    duration_sec = round(max((result.ended_at_utc - ctx.started_at_utc).total_seconds(), 0.0), 3)

    error_views = [
        f"{vr.view.qualified_key} ({vr.table_metric['status']})"
        for vr in result.view_results
        if vr.table_metric["status"] != "ok"
    ]
    error_summary = "; ".join(error_views[:20]) if error_views else None

    dim_runs_rows = [
        {
            "run_id": ctx.run_id,
            "run_date": ctx.run_date,
            "started_at_utc": ctx.started_at_utc,
            "ended_at_utc": result.ended_at_utc,
            "duration_sec": duration_sec,
            "environment": ctx.environment,
            "bundle_version": ctx.bundle_version,
            "overall_status": result.overall_status,
            "views_discovered": result.views_discovered,
            "views_profiled": result.views_profiled,
            "views_succeeded": result.views_succeeded,
            "views_failed": result.views_failed,
            "checks_total": len(all_checks),
            "checks_failed": failed_checks,
            "exit_code": result.exit_code,
            "error_summary": error_summary,
        }
    ]

    dim_assets_rows: list[dict[str, object]] = []
    fact_table_rows: list[dict[str, object]] = []
    fact_column_rows: list[dict[str, object]] = []
    fact_top_rows: list[dict[str, object]] = []

    for vr in result.view_results:
        view = vr.view
        drift = vr.drift
        dim_assets_rows.append(
            {
                "run_id": ctx.run_id,
                "run_date": ctx.run_date,
                "asset_key": view.asset_key,
                "database_name": view.database_name,
                "schema_name": view.schema_name,
                "view_name": view.view_name,
                "owner_name": view.owner_name,
                "column_count": len(view.columns),
                "schema_hash": view.schema_hash,
                "schema_drift_status": drift.status,
                "added_columns": ",".join(drift.added_columns) or None,
                "removed_columns": ",".join(drift.removed_columns) or None,
                "changed_type_columns": ",".join(drift.changed_type_columns) or None,
                "is_active": True,
            }
        )
        fact_table_rows.append(vr.table_metric)
        fact_column_rows.extend(vr.column_metrics)
        fact_top_rows.extend(vr.top_values)

    for rem in result.removed_assets:
        dim_assets_rows.append(
            {
                "run_id": ctx.run_id,
                "run_date": ctx.run_date,
                "asset_key": rem["asset_key"],
                "database_name": rem["database_name"],
                "schema_name": rem["schema_name"],
                "view_name": rem["view_name"],
                "owner_name": rem["owner_name"],
                "column_count": rem["column_count"],
                "schema_hash": rem["schema_hash"],
                "schema_drift_status": "removed",
                "added_columns": None,
                "removed_columns": None,
                "changed_type_columns": None,
                "is_active": False,
            }
        )

    return {
        "dim_runs": build_table("dim_runs", dim_runs_rows),
        "dim_assets": build_table("dim_assets", dim_assets_rows),
        "fact_table_metrics": build_table("fact_table_metrics", fact_table_rows),
        "fact_column_metrics": build_table("fact_column_metrics", fact_column_rows),
        "fact_check_results": build_table("fact_check_results", all_checks),
        "fact_top_values": build_table("fact_top_values", fact_top_rows),
    }
