"""Netezza 7.x SQL dialect and dynamic _V_RELATION_COLUMN catalog mapper."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass

from netezza_dq.sql.quoting import quote_ident


@dataclass(frozen=True)
class CatalogColumnMap:
    """Resolved column names from Netezza ``_V_RELATION_COLUMN``."""

    schema_or_owner_col: str
    owner_col: str
    view_name_col: str
    object_type_col: str
    attnum_col: str
    attname_col: str
    type_col: str | None
    notnull_col: str | None


def resolve_netezza_catalog_columns(raw_columns: Sequence[str]) -> CatalogColumnMap:
    """Adapt to NPS 7.0 (OWNER/OBJECTNAME/OBJECTTYPE) and 7.0.3+ (SCHEMA/NAME/TYPE)."""
    by_lower = {c.lower(): c for c in raw_columns}

    def pick(*candidates: str) -> str | None:
        for cand in candidates:
            if cand.lower() in by_lower:
                return by_lower[cand.lower()]
        return None

    owner_col = pick("owner")
    schema_col = pick("schema", "owner")
    view_col = pick("objectname", "name")
    type_col = pick("objecttype", "type")
    attnum_col = pick("attnum")
    attname_col = pick("attname")

    if not all((schema_col, view_col, type_col, attnum_col, attname_col)):
        raise ValueError(
            f"Unable to map required _V_RELATION_COLUMN columns from: {list(raw_columns)}"
        )

    fmt_col = pick("format_type")
    if fmt_col is None:
        for lower, original in by_lower.items():
            if "format_type" in lower:
                fmt_col = original
                break
    if fmt_col is None:
        fmt_col = pick("atttypid")

    notnull_col = pick("attnotnull")

    assert schema_col and view_col and type_col and attnum_col and attname_col
    return CatalogColumnMap(
        schema_or_owner_col=schema_col,
        owner_col=owner_col or schema_col,
        view_name_col=view_col,
        object_type_col=type_col,
        attnum_col=attnum_col,
        attname_col=attname_col,
        type_col=fmt_col,
        notnull_col=notnull_col,
    )


class NetezzaDialect:
    """SQL dialect targeting IBM Netezza 7.x via 64-bit ODBC."""

    name = "netezza"

    def probe_catalog_sql(self) -> str:
        return "SELECT * FROM _V_RELATION_COLUMN WHERE 1=0"

    def discover_views_sql(self, catalog_columns: Sequence[str]) -> str:
        cmap = resolve_netezza_catalog_columns(catalog_columns)
        q_schema = quote_ident(cmap.schema_or_owner_col)
        q_owner = quote_ident(cmap.owner_col)
        q_view = quote_ident(cmap.view_name_col)
        q_type = quote_ident(cmap.object_type_col)
        q_attnum = quote_ident(cmap.attnum_col)
        q_attname = quote_ident(cmap.attname_col)
        type_expr = (
            f"CAST({quote_ident(cmap.type_col)} AS VARCHAR(128))"
            if cmap.type_col
            else "CAST('UNKNOWN' AS VARCHAR(128))"
        )
        notnull_expr = quote_ident(cmap.notnull_col) if cmap.notnull_col else "FALSE"

        return (
            f"SELECT {q_schema} AS schema_name, "
            f"{q_owner} AS owner_name, "
            f"{q_view} AS view_name, "
            f"{q_attnum} AS column_order, "
            f"{q_attname} AS column_name, "
            f"{type_expr} AS data_type, "
            f"{notnull_expr} AS attnotnull "
            f"FROM _V_RELATION_COLUMN "
            f"WHERE UPPER({q_type}) = 'VIEW' "
            f"AND UPPER({q_view}) NOT LIKE '_V_%' "
            f"AND UPPER({q_view}) NOT LIKE '_T_%' "
            f"AND UPPER({q_view}) NOT LIKE '_VT_%' "
            f"ORDER BY {q_schema}, {q_view}, {q_attnum}"
        )

    def cast_double(self, expr: str) -> str:
        return f"CAST({expr} AS DOUBLE)"

    def cast_text_255(self, expr: str) -> str:
        return f"CAST({expr} AS VARCHAR(255))"

    def stddev_expr(self, expr: str) -> str:
        return f"STDDEV({expr})"

    def is_empty_string_expr(self, expr: str) -> str:
        return f"{expr} IS NOT NULL AND {expr} = ''"

    def is_whitespace_only_expr(self, expr: str) -> str:
        return f"{expr} IS NOT NULL AND LENGTH(TRIM({expr})) = 0"

    def limit_clause(self, top_k: int) -> str:
        return f"LIMIT {int(top_k)}"
