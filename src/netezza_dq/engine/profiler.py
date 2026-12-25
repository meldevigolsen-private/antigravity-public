"""Bounded parallel pushdown SQL profiler with continue-on-error isolation."""

from __future__ import annotations

import math
import time
from collections.abc import Sequence
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import UTC, datetime
from typing import Any

from netezza_dq.config import RulesConfig, SettingsConfig
from netezza_dq.engine.drift import detect_drift
from netezza_dq.models import (
    ColumnInfo,
    DiscoveredView,
    DriftResult,
    RunContext,
    RunExecutionResult,
    ViewProfileResult,
)
from netezza_dq.network import redact_secret
from netezza_dq.privacy import apply_k_anonymity, compile_pii_patterns, evaluate_top_n_eligibility
from netezza_dq.schemas import to_naive_utc
from netezza_dq.sql.dialect import (
    build_column_stats_batch_sql,
    build_distinct_batch_sql,
    build_duplicate_key_sql,
    build_freshness_sql,
    build_row_count_sql,
    build_top_n_sql,
)
from netezza_dq.sql.quoting import validate_custom_sql
from netezza_dq.warehouse.base import QueryTimeoutError, WarehouseClient


def _chunks(items: Sequence[Any], size: int) -> list[list[Any]]:
    return [list(items[i : i + size]) for i in range(0, len(items), size)]


def _safe_float(value: Any) -> float | None:
    if value is None:
        return None
    result = float(value)
    if math.isnan(result) or math.isinf(result):
        return None
    return round(result, 6)


def _safe_int(value: Any) -> int | None:
    if value is None:
        return None
    return int(value)


def _safe_str(value: Any) -> str | None:
    if value is None:
        return None
    return str(value)[:255]


def _make_check_row(
    run_ctx: RunContext,
    view: DiscoveredView,
    *,
    column_name: str | None,
    check_name: str,
    check_type: str,
    severity: str,
    passed: bool,
    observed_value: str | None = None,
    threshold_value: str | None = None,
    fail_count: int | None = None,
    details: str | None = None,
) -> dict[str, object]:
    return {
        "run_id": run_ctx.run_id,
        "run_date": run_ctx.run_date,
        "asset_key": view.asset_key,
        "schema_name": view.schema_name,
        "view_name": view.view_name,
        "column_name": column_name,
        "check_name": check_name,
        "check_type": check_type,
        "severity": severity,
        "passed": passed,
        "observed_value": observed_value,
        "threshold_value": threshold_value,
        "fail_count": fail_count,
        "details": details,
    }


def _profile_single_view(
    warehouse: WarehouseClient,
    view: DiscoveredView,
    drift: DriftResult,
    run_ctx: RunContext,
    settings: SettingsConfig,
    rules: RulesConfig,
) -> ViewProfileResult:
    started = time.perf_counter()
    profiled_at = datetime.now(UTC).replace(tzinfo=None)
    view_rule = rules.get_view_rule(view.schema_name, view.view_name)
    dialect = warehouse.dialect
    pii_patterns = compile_pii_patterns(settings.top_n.extra_pii_denylist_patterns)
    where_filter = view_rule.where_filter

    column_metrics: list[dict[str, object]] = []
    check_results: list[dict[str, object]] = []
    top_values: list[dict[str, object]] = []

    # Record schema drift check regardless of query outcome.
    if drift.status == "changed":
        diff_parts = []
        if drift.added_columns:
            diff_parts.append(f"+{','.join(drift.added_columns)}")
        if drift.removed_columns:
            diff_parts.append(f"-{','.join(drift.removed_columns)}")
        if drift.changed_type_columns:
            diff_parts.append(f"~{','.join(drift.changed_type_columns)}")
        check_results.append(
            _make_check_row(
                run_ctx,
                view,
                column_name=None,
                check_name="schema_drift",
                check_type="schema_drift",
                severity="warn",
                passed=False,
                observed_value="changed",
                threshold_value="unchanged",
                fail_count=len(drift.added_columns)
                + len(drift.removed_columns)
                + len(drift.changed_type_columns),
                details="; ".join(diff_parts),
            )
        )
    elif drift.status == "unchanged":
        check_results.append(
            _make_check_row(
                run_ctx,
                view,
                column_name=None,
                check_name="schema_drift",
                check_type="schema_drift",
                severity="warn",
                passed=True,
                observed_value="unchanged",
                threshold_value="unchanged",
                fail_count=0,
            )
        )

    try:
        with warehouse.open_session() as session:
            # 1. Row count
            rc_row = session.fetch_one(build_row_count_sql(view, where_filter=where_filter))
            row_count = int(rc_row[0]) if rc_row and rc_row[0] is not None else 0

            # 2. Column stats batches
            indexed_cols: list[tuple[int, ColumnInfo]] = list(enumerate(view.columns))
            stats_by_idx: dict[int, dict[str, Any]] = {idx: {} for idx, _ in indexed_cols}

            for batch in _chunks(indexed_cols, settings.execution.columns_per_batch):
                sql = build_column_stats_batch_sql(
                    dialect,
                    view,
                    batch,
                    where_filter=where_filter,
                    max_minmax_string_len=settings.execution.max_minmax_string_len,
                )
                col_names, rows = session.fetch_all(sql)
                if rows:
                    row_map = dict(zip(col_names, rows[0], strict=False))
                    for idx, _ in batch:
                        prefix = f"c{idx}_"
                        for k, v in row_map.items():
                            kl = k.lower()
                            if kl.startswith(prefix):
                                stats_by_idx[idx][kl.removeprefix(prefix)] = v

            # 3. Distinct counts in smaller batches to reduce Netezza SPU memory pressure.
            for batch in _chunks(indexed_cols, settings.execution.distinct_columns_per_batch):
                sql = build_distinct_batch_sql(view, batch, where_filter=where_filter)
                col_names, rows = session.fetch_all(sql)
                if rows:
                    row_map = dict(zip(col_names, rows[0], strict=False))
                    for idx, _ in batch:
                        key = f"c{idx}_distinct"
                        for k, v in row_map.items():
                            if k.lower() == key:
                                stats_by_idx[idx]["distinct"] = _safe_int(v)

            # 4. Assemble column metrics + guarded Top-N profiling
            for idx, col in indexed_cols:
                st = stats_by_idx[idx]
                null_count = _safe_int(st.get("nulls")) or 0
                null_pct = round((null_count / row_count) * 100.0, 4) if row_count > 0 else 0.0
                distinct_count = _safe_int(st.get("distinct"))
                non_null_total = max(row_count - null_count, 0)
                col_override = view_rule.get_column_override(col.column_name)

                eligible, skip_reason = evaluate_top_n_eligibility(
                    column_name=col.column_name,
                    distinct_count=distinct_count,
                    type_category=col.type_category,
                    top_n_config=settings.top_n,
                    column_override=col_override,
                    compiled_pii_patterns=pii_patterns,
                )

                if eligible:
                    top_sql = build_top_n_sql(
                        dialect,
                        view,
                        col,
                        top_k=settings.top_n.top_k,
                        where_filter=where_filter,
                    )
                    _, raw_top = session.fetch_all(top_sql)
                    buckets = apply_k_anonymity(
                        [(None if r[0] is None else str(r[0]), int(r[1])) for r in raw_top],
                        non_null_total=non_null_total,
                        top_k=settings.top_n.top_k,
                        min_count_k_anonymity=settings.top_n.min_count_k_anonymity,
                    )
                    for bucket in buckets:
                        top_values.append(
                            {
                                "run_id": run_ctx.run_id,
                                "run_date": run_ctx.run_date,
                                "asset_key": view.asset_key,
                                "schema_name": view.schema_name,
                                "view_name": view.view_name,
                                "column_name": col.column_name,
                                **bucket,
                            }
                        )

                column_metrics.append(
                    {
                        "run_id": run_ctx.run_id,
                        "run_date": run_ctx.run_date,
                        "asset_key": view.asset_key,
                        "schema_name": view.schema_name,
                        "view_name": view.view_name,
                        "column_order": col.column_order,
                        "column_name": col.column_name,
                        "data_type": col.data_type,
                        "type_category": col.type_category,
                        "nullable_flag": col.nullable,
                        "total_rows": row_count,
                        "null_count": null_count,
                        "null_pct": null_pct,
                        "distinct_count": distinct_count,
                        "min_value": _safe_str(st.get("min")),
                        "max_value": _safe_str(st.get("max")),
                        "numeric_avg": _safe_float(st.get("avg")),
                        "numeric_stddev": _safe_float(st.get("std")),
                        "empty_string_count": _safe_int(st.get("empty")),
                        "whitespace_only_count": _safe_int(st.get("ws")),
                        "zero_count": _safe_int(st.get("zero")),
                        "negative_count": _safe_int(st.get("neg")),
                        "top_n_eligible": eligible,
                        "top_n_skip_reason": skip_reason,
                    }
                )

                # Column null_pct check
                null_limit = (
                    col_override.null_pct_max
                    if col_override is not None and col_override.null_pct_max is not None
                    else rules.defaults.null_pct_max
                )
                if null_limit is not None:
                    passed = null_pct <= null_limit
                    check_results.append(
                        _make_check_row(
                            run_ctx,
                            view,
                            column_name=col.column_name,
                            check_name=f"null_pct_max:{col.column_name}",
                            check_type="null_pct",
                            severity="error",
                            passed=passed,
                            observed_value=f"{null_pct:.4f}",
                            threshold_value=f"{null_limit:.4f}",
                            fail_count=0 if passed else null_count,
                        )
                    )

            # 5. Table-level checks: row count bounds
            if view_rule.row_count_min is not None:
                passed = row_count >= view_rule.row_count_min
                check_results.append(
                    _make_check_row(
                        run_ctx,
                        view,
                        column_name=None,
                        check_name="row_count_min",
                        check_type="row_count_bounds",
                        severity="error",
                        passed=passed,
                        observed_value=str(row_count),
                        threshold_value=str(view_rule.row_count_min),
                        fail_count=0 if passed else max(view_rule.row_count_min - row_count, 1),
                    )
                )
            if view_rule.row_count_max is not None:
                passed = row_count <= view_rule.row_count_max
                check_results.append(
                    _make_check_row(
                        run_ctx,
                        view,
                        column_name=None,
                        check_name="row_count_max",
                        check_type="row_count_bounds",
                        severity="error",
                        passed=passed,
                        observed_value=str(row_count),
                        threshold_value=str(view_rule.row_count_max),
                        fail_count=0 if passed else row_count - view_rule.row_count_max,
                    )
                )

            # 6. Freshness check
            freshness_max_ts = None
            freshness_age_hours = None
            col_names_upper = {c.column_name.upper(): c.column_name for c in view.columns}
            if view_rule.freshness_column and view_rule.freshness_column.upper() in col_names_upper:
                real_fresh_col = col_names_upper[view_rule.freshness_column.upper()]
                fr_row = session.fetch_one(
                    build_freshness_sql(view, real_fresh_col, where_filter=where_filter)
                )
                raw_ts = fr_row[0] if fr_row else None
                freshness_max_ts = to_naive_utc(raw_ts) if raw_ts is not None else None
                if freshness_max_ts is not None:
                    delta = run_ctx.started_at_utc.replace(tzinfo=None) - freshness_max_ts
                    freshness_age_hours = round(delta.total_seconds() / 3600.0, 2)

                max_age = (
                    view_rule.freshness_max_age_hours
                    if view_rule.freshness_max_age_hours is not None
                    else rules.defaults.freshness_max_age_hours
                )
                if max_age is not None:
                    passed = freshness_age_hours is not None and freshness_age_hours <= max_age
                    check_results.append(
                        _make_check_row(
                            run_ctx,
                            view,
                            column_name=real_fresh_col,
                            check_name="freshness_sla",
                            check_type="freshness_sla",
                            severity="error",
                            passed=passed,
                            observed_value=(
                                f"{freshness_age_hours:.2f}h"
                                if freshness_age_hours is not None
                                else "NULL"
                            ),
                            threshold_value=f"{max_age:.2f}h",
                            fail_count=0 if passed else 1,
                        )
                    )

            # 7. Duplicate key check
            duplicate_key_rows = None
            if view_rule.primary_key_columns:
                resolved_pks = [
                    col_names_upper[pk.upper()]
                    for pk in view_rule.primary_key_columns
                    if pk.upper() in col_names_upper
                ]
                if len(resolved_pks) == len(view_rule.primary_key_columns):
                    dup_row = session.fetch_one(
                        build_duplicate_key_sql(view, resolved_pks, where_filter=where_filter)
                    )
                    duplicate_key_rows = (
                        int(dup_row[0]) if dup_row and dup_row[0] is not None else 0
                    )
                    passed = duplicate_key_rows == 0
                    check_results.append(
                        _make_check_row(
                            run_ctx,
                            view,
                            column_name=",".join(resolved_pks),
                            check_name="duplicate_primary_key",
                            check_type="duplicate_key",
                            severity="error",
                            passed=passed,
                            observed_value=str(duplicate_key_rows),
                            threshold_value="0",
                            fail_count=duplicate_key_rows,
                        )
                    )

            # 8. Custom SQL assertions
            for custom in view_rule.custom_sql_checks:
                safe_sql = validate_custom_sql(custom.sql)
                custom_row = session.fetch_one(safe_sql)
                fail_count = int(custom_row[0]) if custom_row and custom_row[0] is not None else 0
                passed = fail_count == 0
                check_results.append(
                    _make_check_row(
                        run_ctx,
                        view,
                        column_name=None,
                        check_name=custom.name,
                        check_type="custom_sql",
                        severity=custom.severity,
                        passed=passed,
                        observed_value=str(fail_count),
                        threshold_value="0",
                        fail_count=fail_count,
                    )
                )

        duration_ms = int((time.perf_counter() - started) * 1000)
        return ViewProfileResult(
            view=view,
            drift=drift,
            table_metric={
                "run_id": run_ctx.run_id,
                "run_date": run_ctx.run_date,
                "profiled_at_utc": profiled_at,
                "asset_key": view.asset_key,
                "schema_name": view.schema_name,
                "view_name": view.view_name,
                "status": "ok",
                "duration_ms": duration_ms,
                "row_count": row_count,
                "column_count": len(view.columns),
                "freshness_column": view_rule.freshness_column,
                "freshness_max_ts": freshness_max_ts,
                "freshness_age_hours": freshness_age_hours,
                "duplicate_key_rows": duplicate_key_rows,
                "where_filter_applied": where_filter,
                "error_type": None,
                "error_message": None,
            },
            column_metrics=column_metrics,
            check_results=check_results,
            top_values=top_values,
        )

    except QueryTimeoutError as exc:
        duration_ms = int((time.perf_counter() - started) * 1000)
        return ViewProfileResult(
            view=view,
            drift=drift,
            table_metric={
                "run_id": run_ctx.run_id,
                "run_date": run_ctx.run_date,
                "profiled_at_utc": profiled_at,
                "asset_key": view.asset_key,
                "schema_name": view.schema_name,
                "view_name": view.view_name,
                "status": "timeout",
                "duration_ms": duration_ms,
                "row_count": None,
                "column_count": len(view.columns),
                "freshness_column": view_rule.freshness_column,
                "freshness_max_ts": None,
                "freshness_age_hours": None,
                "duplicate_key_rows": None,
                "where_filter_applied": where_filter,
                "error_type": type(exc).__name__,
                "error_message": redact_secret(str(exc))[:1000],
            },
            column_metrics=[],
            check_results=check_results,
            top_values=[],
        )
    except Exception as exc:
        duration_ms = int((time.perf_counter() - started) * 1000)
        return ViewProfileResult(
            view=view,
            drift=drift,
            table_metric={
                "run_id": run_ctx.run_id,
                "run_date": run_ctx.run_date,
                "profiled_at_utc": profiled_at,
                "asset_key": view.asset_key,
                "schema_name": view.schema_name,
                "view_name": view.view_name,
                "status": "error",
                "duration_ms": duration_ms,
                "row_count": None,
                "column_count": len(view.columns),
                "freshness_column": view_rule.freshness_column,
                "freshness_max_ts": None,
                "freshness_age_hours": None,
                "duplicate_key_rows": None,
                "where_filter_applied": where_filter,
                "error_type": type(exc).__name__,
                "error_message": redact_secret(str(exc))[:1000],
            },
            column_metrics=[],
            check_results=check_results,
            top_values=[],
        )


def run_profiling(
    warehouse: WarehouseClient,
    views_to_profile: list[DiscoveredView],
    all_discovered_views: list[DiscoveredView],
    run_ctx: RunContext,
    settings: SettingsConfig,
    rules: RulesConfig,
    *,
    baseline: dict[str, dict[str, Any]] | None = None,
) -> RunExecutionResult:
    """Profile all selected views with bounded concurrency and continue-on-error."""
    drift_by_key, removed_assets = detect_drift(all_discovered_views, baseline)

    extra_checks: list[dict[str, object]] = []
    for rem in removed_assets:
        extra_checks.append(
            {
                "run_id": run_ctx.run_id,
                "run_date": run_ctx.run_date,
                "asset_key": rem["asset_key"],
                "schema_name": rem["schema_name"],
                "view_name": rem["view_name"],
                "column_name": None,
                "check_name": "schema_drift_removed_view",
                "check_type": "schema_drift",
                "severity": "warn",
                "passed": False,
                "observed_value": "removed",
                "threshold_value": "present",
                "fail_count": 1,
                "details": "View present in previous baseline was not discovered in current manifest.",
            }
        )

    results: list[ViewProfileResult] = []
    max_workers = max(1, min(settings.execution.max_workers, len(views_to_profile) or 1))

    if max_workers == 1 or len(views_to_profile) <= 1:
        for view in views_to_profile:
            results.append(
                _profile_single_view(
                    warehouse,
                    view,
                    drift_by_key[view.asset_key],
                    run_ctx,
                    settings,
                    rules,
                )
            )
    else:
        with ThreadPoolExecutor(max_workers=max_workers) as pool:
            futures = [
                pool.submit(
                    _profile_single_view,
                    warehouse,
                    view,
                    drift_by_key[view.asset_key],
                    run_ctx,
                    settings,
                    rules,
                )
                for view in views_to_profile
            ]
            for fut in as_completed(futures):
                results.append(fut.result())

    results.sort(key=lambda r: (r.view.schema_name.upper(), r.view.view_name.upper()))
    ended_at = datetime.now(UTC).replace(tzinfo=None)
    return RunExecutionResult(
        run_context=run_ctx,
        ended_at_utc=ended_at,
        views_discovered=len(all_discovered_views),
        view_results=results,
        removed_assets=removed_assets,
        extra_checks=extra_checks,
    )
