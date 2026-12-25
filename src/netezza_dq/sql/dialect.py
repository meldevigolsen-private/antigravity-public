"""SQL dialect protocol and shared pushdown query builders."""

from __future__ import annotations

import re
from collections.abc import Sequence
from typing import Protocol

from netezza_dq.models import ColumnInfo, DiscoveredView
from netezza_dq.sql.quoting import qualified_view, quote_ident, validate_where_filter

_STRING_LEN_RE = re.compile(r"\(\s*(\d+)\s*\)")


def extract_declared_length(data_type: str) -> int | None:
    match = _STRING_LEN_RE.search(data_type)
    if not match:
        return None
    return int(match.group(1))


def should_skip_minmax(col: ColumnInfo, max_minmax_string_len: int) -> bool:
    if col.type_category == "other":
        return True
    if col.type_category == "string":
        declared = extract_declared_length(col.data_type)
        if declared is not None and declared > max_minmax_string_len:
            return True
    return False


class SqlDialect(Protocol):
    """Dialect-specific expression builders for Netezza 7.x and DuckDB."""

    name: str

    def probe_catalog_sql(self) -> str: ...

    def discover_views_sql(self, catalog_columns: Sequence[str]) -> str: ...

    def cast_double(self, expr: str) -> str: ...

    def cast_text_255(self, expr: str) -> str: ...

    def stddev_expr(self, expr: str) -> str: ...

    def is_empty_string_expr(self, expr: str) -> str: ...

    def is_whitespace_only_expr(self, expr: str) -> str: ...

    def limit_clause(self, top_k: int) -> str: ...


def _where_clause(where_filter: str | None) -> str:
    validated = validate_where_filter(where_filter)
    return f" WHERE {validated}" if validated else ""


def build_row_count_sql(view: DiscoveredView, where_filter: str | None = None) -> str:
    target = qualified_view(view.schema_name, view.view_name)
    return f"SELECT COUNT(*) AS row_count FROM {target}{_where_clause(where_filter)}"


def build_column_stats_batch_sql(
    dialect: SqlDialect,
    view: DiscoveredView,
    columns: Sequence[tuple[int, ColumnInfo]],
    *,
    where_filter: str | None = None,
    max_minmax_string_len: int = 1024,
) -> str:
    """Build one pushdown aggregate query covering a batch of columns."""
    select_parts: list[str] = []
    for idx, col in columns:
        qcol = quote_ident(col.column_name)
        select_parts.append(f"SUM(CASE WHEN {qcol} IS NULL THEN 1 ELSE 0 END) AS c{idx}_nulls")

        if should_skip_minmax(col, max_minmax_string_len):
            select_parts.append(f"CAST(NULL AS VARCHAR(1)) AS c{idx}_min")
            select_parts.append(f"CAST(NULL AS VARCHAR(1)) AS c{idx}_max")
        else:
            select_parts.append(f"{dialect.cast_text_255(f'MIN({qcol})')} AS c{idx}_min")
            select_parts.append(f"{dialect.cast_text_255(f'MAX({qcol})')} AS c{idx}_max")

        if col.type_category == "numeric":
            dbl = dialect.cast_double(qcol)
            select_parts.append(f"AVG({dbl}) AS c{idx}_avg")
            select_parts.append(f"{dialect.stddev_expr(dbl)} AS c{idx}_std")
            select_parts.append(f"SUM(CASE WHEN {qcol} = 0 THEN 1 ELSE 0 END) AS c{idx}_zero")
            select_parts.append(f"SUM(CASE WHEN {qcol} < 0 THEN 1 ELSE 0 END) AS c{idx}_neg")
        elif col.type_category == "string":
            select_parts.append(
                f"SUM(CASE WHEN {dialect.is_empty_string_expr(qcol)} THEN 1 ELSE 0 END) AS c{idx}_empty"
            )
            select_parts.append(
                f"SUM(CASE WHEN {dialect.is_whitespace_only_expr(qcol)} THEN 1 ELSE 0 END) AS c{idx}_ws"
            )

    target = qualified_view(view.schema_name, view.view_name)
    return f"SELECT {', '.join(select_parts)} FROM {target}{_where_clause(where_filter)}"


def build_distinct_batch_sql(
    view: DiscoveredView,
    columns: Sequence[tuple[int, ColumnInfo]],
    *,
    where_filter: str | None = None,
) -> str:
    """Build a small-batch COUNT(DISTINCT) query (separated to reduce SPU memory pressure)."""
    parts = [
        f"COUNT(DISTINCT {quote_ident(col.column_name)}) AS c{idx}_distinct" for idx, col in columns
    ]
    target = qualified_view(view.schema_name, view.view_name)
    return f"SELECT {', '.join(parts)} FROM {target}{_where_clause(where_filter)}"


def build_freshness_sql(
    view: DiscoveredView,
    freshness_column: str,
    *,
    where_filter: str | None = None,
) -> str:
    target = qualified_view(view.schema_name, view.view_name)
    qcol = quote_ident(freshness_column)
    return f"SELECT MAX({qcol}) AS freshness_max FROM {target}{_where_clause(where_filter)}"


def build_duplicate_key_sql(
    view: DiscoveredView,
    primary_key_columns: Sequence[str],
    *,
    where_filter: str | None = None,
) -> str:
    """Count total excess rows sharing a duplicate primary/composite key."""
    target = qualified_view(view.schema_name, view.view_name)
    quoted_keys = ", ".join(quote_ident(k) for k in primary_key_columns)
    where = _where_clause(where_filter)
    return (
        f"SELECT COALESCE(SUM(grp_cnt - 1), 0) AS duplicate_rows FROM ("
        f"SELECT COUNT(*) AS grp_cnt FROM {target}{where} "
        f"GROUP BY {quoted_keys} HAVING COUNT(*) > 1"
        f") dq_dup"
    )


def build_top_n_sql(
    dialect: SqlDialect,
    view: DiscoveredView,
    column: ColumnInfo,
    *,
    top_k: int,
    where_filter: str | None = None,
) -> str:
    target = qualified_view(view.schema_name, view.view_name)
    qcol = quote_ident(column.column_name)
    val_expr = dialect.cast_text_255(qcol)
    validated = validate_where_filter(where_filter)
    if validated:
        where = f" WHERE ({validated}) AND {qcol} IS NOT NULL"
    else:
        where = f" WHERE {qcol} IS NOT NULL"
    return (
        f"SELECT {val_expr} AS val, COUNT(*) AS cnt "
        f"FROM {target}{where} "
        f"GROUP BY 1 ORDER BY cnt DESC, val ASC {dialect.limit_clause(top_k)}"
    )
