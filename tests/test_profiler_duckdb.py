"""End-to-end profiling tests against synthetic DuckDB banking views."""

from __future__ import annotations

from datetime import UTC, datetime

from netezza_dq.config import RulesConfig, SettingsConfig
from netezza_dq.engine.assembler import assemble_star_schema_tables
from netezza_dq.engine.discover import discover_views
from netezza_dq.engine.profiler import run_profiling
from netezza_dq.models import RunContext
from netezza_dq.privacy import SUPPRESSED_VALUE
from netezza_dq.warehouse.duckdb_mock import DuckDbMockResource


def test_full_profiling_metrics_privacy_and_checks(
    duckdb_warehouse: DuckDbMockResource,
    base_settings: SettingsConfig,
    sample_rules: RulesConfig,
) -> None:
    views = discover_views(duckdb_warehouse, base_settings.discovery)
    now = datetime.now(UTC).replace(tzinfo=None)
    ctx = RunContext("run-001", now.date(), now, "dev", "0.1.0")

    result = run_profiling(duckdb_warehouse, views, views, ctx, base_settings, sample_rules)
    assert result.views_succeeded == 3
    assert result.views_failed == 0
    # V_TRANSACTIONS has duplicate PK + stale freshness -> exit_code 2
    assert result.exit_code == 2

    tables = assemble_star_schema_tables(result)
    assert tables["dim_runs"].num_rows == 1
    assert tables["dim_assets"].num_rows == 3
    assert tables["fact_table_metrics"].num_rows == 3

    col_rows = tables["fact_column_metrics"].to_pylist()
    by_col = {(r["view_name"], r["column_name"]): r for r in col_rows}

    notes = by_col[("V_ACCOUNTS", "NOTES")]
    assert notes["null_count"] == 1
    assert notes["empty_string_count"] == 1
    assert notes["whitespace_only_count"] == 2  # "" and "   " both trim to length 0

    bal = by_col[("V_ACCOUNTS", "BALANCE_AMT")]
    assert bal["zero_count"] == 1
    assert bal["negative_count"] == 1

    # PII columns must never appear in fact_top_values
    assert by_col[("V_ACCOUNTS", "CUSTOMER_NAME")]["top_n_skip_reason"] == "pii_pattern"
    assert by_col[("V_ACCOUNTS", "CPR_NR")]["top_n_skip_reason"] == "pii_pattern"

    top_rows = tables["fact_top_values"].to_pylist()
    assert all(r["column_name"] not in ("CUSTOMER_NAME", "CPR_NR") for r in top_rows)

    status_top = [r for r in top_rows if r["column_name"] == "ACCOUNT_STATUS"]
    assert [(r["value_text"], r["value_count"], r["is_suppressed"]) for r in status_top] == [
        ("ACTIVE", 15, False),
        ("CLOSED", 12, False),
        (SUPPRESSED_VALUE, 3, True),
    ]

    checks = {
        (r["view_name"], r["check_name"]): r for r in tables["fact_check_results"].to_pylist()
    }
    assert checks[("V_ACCOUNTS", "duplicate_primary_key")]["passed"] is True
    assert checks[("V_ACCOUNTS", "freshness_sla")]["passed"] is True
    assert checks[("V_ACCOUNTS", "negative_balance_warn")]["passed"] is False
    assert checks[("V_ACCOUNTS", "negative_balance_warn")]["severity"] == "warn"
    assert checks[("V_TRANSACTIONS", "duplicate_primary_key")]["passed"] is False
    assert checks[("V_TRANSACTIONS", "duplicate_primary_key")]["fail_count"] == 1
    assert checks[("V_TRANSACTIONS", "freshness_sla")]["passed"] is False


def test_continue_on_error_isolates_failing_view(
    duckdb_warehouse_with_failure: DuckDbMockResource,
    base_settings: SettingsConfig,
    sample_rules: RulesConfig,
) -> None:
    views = discover_views(duckdb_warehouse_with_failure, base_settings.discovery)
    now = datetime.now(UTC).replace(tzinfo=None)
    ctx = RunContext("run-err", now.date(), now, "dev", "0.1.0")

    result = run_profiling(
        duckdb_warehouse_with_failure, views, views, ctx, base_settings, sample_rules
    )
    assert result.views_discovered == 4
    assert result.views_succeeded == 3
    assert result.views_failed == 1
    assert result.exit_code == 2

    metrics = {r.view.view_name: r.table_metric for r in result.view_results}
    assert metrics["V_BROKEN"]["status"] == "error"
    assert "Simulated ODBC error" in str(metrics["V_BROKEN"]["error_message"])
    assert metrics["V_ACCOUNTS"]["status"] == "ok"
