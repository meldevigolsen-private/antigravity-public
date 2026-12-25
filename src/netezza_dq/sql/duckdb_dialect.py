"""DuckDB SQL dialect used strictly in offline dev and automated tests."""

from __future__ import annotations

from collections.abc import Sequence


class DuckDbDialect:
    """SQL dialect mirroring Netezza pushdown queries inside DuckDB."""

    name = "duckdb"

    def probe_catalog_sql(self) -> str:
        return (
            "SELECT table_schema AS schema_name, table_schema AS owner_name, "
            "table_name AS view_name, ordinal_position AS column_order, "
            "column_name, data_type, "
            "CASE WHEN is_nullable = 'NO' THEN TRUE ELSE FALSE END AS attnotnull "
            "FROM information_schema.columns WHERE 1=0"
        )

    def discover_views_sql(self, catalog_columns: Sequence[str]) -> str:
        _ = catalog_columns
        return (
            "SELECT c.table_schema AS schema_name, "
            "c.table_schema AS owner_name, "
            "c.table_name AS view_name, "
            "c.ordinal_position AS column_order, "
            "c.column_name AS column_name, "
            "c.data_type AS data_type, "
            "CASE WHEN c.is_nullable = 'NO' THEN TRUE ELSE FALSE END AS attnotnull "
            "FROM information_schema.columns c "
            "INNER JOIN information_schema.tables t "
            "  ON c.table_schema = t.table_schema AND c.table_name = t.table_name "
            "WHERE UPPER(t.table_type) = 'VIEW' "
            "ORDER BY c.table_schema, c.table_name, c.ordinal_position"
        )

    def cast_double(self, expr: str) -> str:
        return f"CAST({expr} AS DOUBLE)"

    def cast_text_255(self, expr: str) -> str:
        return f"SUBSTR(CAST({expr} AS VARCHAR), 1, 255)"

    def stddev_expr(self, expr: str) -> str:
        return f"STDDEV_SAMP({expr})"

    def is_empty_string_expr(self, expr: str) -> str:
        return f"{expr} IS NOT NULL AND {expr} = ''"

    def is_whitespace_only_expr(self, expr: str) -> str:
        return f"{expr} IS NOT NULL AND LENGTH(TRIM({expr})) = 0"

    def limit_clause(self, top_k: int) -> str:
        return f"LIMIT {int(top_k)}"
