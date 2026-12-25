"""Canonical flat PyArrow schemas optimized for Power BI ingestion."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import UTC, date, datetime
from typing import Any

import pyarrow as pa

DQ_TABLES: tuple[str, ...] = (
    "dim_runs",
    "dim_assets",
    "fact_table_metrics",
    "fact_column_metrics",
    "fact_check_results",
    "fact_top_values",
)

# Use naive UTC timestamp[us] plus an explicit date32 run_date column for Power BI compatibility.
TS_UTC_NAIVE = pa.timestamp("us")

PYARROW_SCHEMAS: dict[str, pa.Schema] = {
    "dim_runs": pa.schema(
        [
            pa.field("run_id", pa.string(), nullable=False),
            pa.field("run_date", pa.date32(), nullable=False),
            pa.field("started_at_utc", TS_UTC_NAIVE, nullable=False),
            pa.field("ended_at_utc", TS_UTC_NAIVE, nullable=False),
            pa.field("duration_sec", pa.float64(), nullable=False),
            pa.field("environment", pa.string(), nullable=False),
            pa.field("bundle_version", pa.string(), nullable=False),
            pa.field("overall_status", pa.string(), nullable=False),
            pa.field("views_discovered", pa.int64(), nullable=False),
            pa.field("views_profiled", pa.int64(), nullable=False),
            pa.field("views_succeeded", pa.int64(), nullable=False),
            pa.field("views_failed", pa.int64(), nullable=False),
            pa.field("checks_total", pa.int64(), nullable=False),
            pa.field("checks_failed", pa.int64(), nullable=False),
            pa.field("exit_code", pa.int64(), nullable=False),
            pa.field("error_summary", pa.string(), nullable=True),
        ]
    ),
    "dim_assets": pa.schema(
        [
            pa.field("run_id", pa.string(), nullable=False),
            pa.field("run_date", pa.date32(), nullable=False),
            pa.field("asset_key", pa.string(), nullable=False),
            pa.field("database_name", pa.string(), nullable=False),
            pa.field("schema_name", pa.string(), nullable=False),
            pa.field("view_name", pa.string(), nullable=False),
            pa.field("owner_name", pa.string(), nullable=False),
            pa.field("column_count", pa.int64(), nullable=False),
            pa.field("schema_hash", pa.string(), nullable=False),
            pa.field("schema_drift_status", pa.string(), nullable=False),
            pa.field("added_columns", pa.string(), nullable=True),
            pa.field("removed_columns", pa.string(), nullable=True),
            pa.field("changed_type_columns", pa.string(), nullable=True),
            pa.field("is_active", pa.bool_(), nullable=False),
        ]
    ),
    "fact_table_metrics": pa.schema(
        [
            pa.field("run_id", pa.string(), nullable=False),
            pa.field("run_date", pa.date32(), nullable=False),
            pa.field("profiled_at_utc", TS_UTC_NAIVE, nullable=False),
            pa.field("asset_key", pa.string(), nullable=False),
            pa.field("schema_name", pa.string(), nullable=False),
            pa.field("view_name", pa.string(), nullable=False),
            pa.field("status", pa.string(), nullable=False),
            pa.field("duration_ms", pa.int64(), nullable=False),
            pa.field("row_count", pa.int64(), nullable=True),
            pa.field("column_count", pa.int64(), nullable=False),
            pa.field("freshness_column", pa.string(), nullable=True),
            pa.field("freshness_max_ts", TS_UTC_NAIVE, nullable=True),
            pa.field("freshness_age_hours", pa.float64(), nullable=True),
            pa.field("duplicate_key_rows", pa.int64(), nullable=True),
            pa.field("where_filter_applied", pa.string(), nullable=True),
            pa.field("error_type", pa.string(), nullable=True),
            pa.field("error_message", pa.string(), nullable=True),
        ]
    ),
    "fact_column_metrics": pa.schema(
        [
            pa.field("run_id", pa.string(), nullable=False),
            pa.field("run_date", pa.date32(), nullable=False),
            pa.field("asset_key", pa.string(), nullable=False),
            pa.field("schema_name", pa.string(), nullable=False),
            pa.field("view_name", pa.string(), nullable=False),
            pa.field("column_order", pa.int64(), nullable=False),
            pa.field("column_name", pa.string(), nullable=False),
            pa.field("data_type", pa.string(), nullable=False),
            pa.field("type_category", pa.string(), nullable=False),
            pa.field("nullable_flag", pa.bool_(), nullable=False),
            pa.field("total_rows", pa.int64(), nullable=True),
            pa.field("null_count", pa.int64(), nullable=True),
            pa.field("null_pct", pa.float64(), nullable=True),
            pa.field("distinct_count", pa.int64(), nullable=True),
            pa.field("min_value", pa.string(), nullable=True),
            pa.field("max_value", pa.string(), nullable=True),
            pa.field("numeric_avg", pa.float64(), nullable=True),
            pa.field("numeric_stddev", pa.float64(), nullable=True),
            pa.field("empty_string_count", pa.int64(), nullable=True),
            pa.field("whitespace_only_count", pa.int64(), nullable=True),
            pa.field("zero_count", pa.int64(), nullable=True),
            pa.field("negative_count", pa.int64(), nullable=True),
            pa.field("top_n_eligible", pa.bool_(), nullable=False),
            pa.field("top_n_skip_reason", pa.string(), nullable=True),
        ]
    ),
    "fact_check_results": pa.schema(
        [
            pa.field("run_id", pa.string(), nullable=False),
            pa.field("run_date", pa.date32(), nullable=False),
            pa.field("asset_key", pa.string(), nullable=False),
            pa.field("schema_name", pa.string(), nullable=False),
            pa.field("view_name", pa.string(), nullable=False),
            pa.field("column_name", pa.string(), nullable=True),
            pa.field("check_name", pa.string(), nullable=False),
            pa.field("check_type", pa.string(), nullable=False),
            pa.field("severity", pa.string(), nullable=False),
            pa.field("passed", pa.bool_(), nullable=False),
            pa.field("observed_value", pa.string(), nullable=True),
            pa.field("threshold_value", pa.string(), nullable=True),
            pa.field("fail_count", pa.int64(), nullable=True),
            pa.field("details", pa.string(), nullable=True),
        ]
    ),
    "fact_top_values": pa.schema(
        [
            pa.field("run_id", pa.string(), nullable=False),
            pa.field("run_date", pa.date32(), nullable=False),
            pa.field("asset_key", pa.string(), nullable=False),
            pa.field("schema_name", pa.string(), nullable=False),
            pa.field("view_name", pa.string(), nullable=False),
            pa.field("column_name", pa.string(), nullable=False),
            pa.field("value_rank", pa.int64(), nullable=False),
            pa.field("value_text", pa.string(), nullable=False),
            pa.field("value_count", pa.int64(), nullable=False),
            pa.field("value_pct", pa.float64(), nullable=False),
            pa.field("is_suppressed", pa.bool_(), nullable=False),
        ]
    ),
}


def to_naive_utc(value: datetime | date | None) -> datetime | None:
    """Normalize a datetime/date value into naive UTC for Power BI Parquet output."""
    if value is None:
        return None
    if isinstance(value, datetime):
        if value.tzinfo is not None:
            return value.astimezone(UTC).replace(tzinfo=None)
        return value
    return datetime(value.year, value.month, value.day)


def empty_table(table_name: str) -> pa.Table:
    schema = PYARROW_SCHEMAS[table_name]
    arrays = [pa.array([], type=field.type) for field in schema]
    return pa.Table.from_arrays(arrays, schema=schema)


def build_table(table_name: str, rows: Sequence[Mapping[str, Any]]) -> pa.Table:
    """Build a strictly typed PyArrow Table matching the canonical schema."""
    schema = PYARROW_SCHEMAS[table_name]
    if not rows:
        return empty_table(table_name)
    columns: list[pa.Array] = []
    for field in schema:
        raw_values = [row.get(field.name) for row in rows]
        if pa.types.is_timestamp(field.type):
            raw_values = [to_naive_utc(v) for v in raw_values]
        columns.append(pa.array(raw_values, type=field.type))
    return pa.Table.from_arrays(columns, schema=schema)


def enforce_schema(table_name: str, table: pa.Table) -> pa.Table:
    """Reorder and cast an existing PyArrow Table to the exact canonical schema."""
    schema = PYARROW_SCHEMAS[table_name]
    missing = [field.name for field in schema if field.name not in table.column_names]
    if missing:
        raise ValueError(f"Table '{table_name}' is missing required columns: {missing}")
    ordered = table.select([field.name for field in schema])
    return ordered.cast(schema, safe=False)
