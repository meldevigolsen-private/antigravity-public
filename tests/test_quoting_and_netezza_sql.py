"""Tests for SQL quoting, safety guards, and Netezza 7.x SQL generation snapshots."""

from __future__ import annotations

import pytest

from netezza_dq.models import ColumnInfo, DiscoveredView
from netezza_dq.sql.dialect import (
    build_column_stats_batch_sql,
    build_distinct_batch_sql,
    build_duplicate_key_sql,
    build_row_count_sql,
    build_top_n_sql,
)
from netezza_dq.sql.netezza import NetezzaDialect, resolve_netezza_catalog_columns
from netezza_dq.sql.quoting import quote_ident, validate_custom_sql, validate_where_filter


def test_quote_ident_escapes_double_quotes() -> None:
    assert quote_ident('MY"VIEW') == '"MY""VIEW"'
    with pytest.raises(ValueError):
        quote_ident("")
    with pytest.raises(ValueError):
        quote_ident("BAD\x00NAME")


def test_validate_custom_sql_enforces_readonly() -> None:
    assert validate_custom_sql("SELECT COUNT(*) FROM V;") == "SELECT COUNT(*) FROM V"
    assert validate_custom_sql("WITH x AS (SELECT 1 AS a) SELECT a FROM x")

    for bad in (
        "DELETE FROM V",
        "SELECT 1; DROP TABLE V",
        "SELECT * INTO T FROM V",
        "UPDATE V SET A = 1",
    ):
        with pytest.raises(ValueError):
            validate_custom_sql(bad)


def test_validate_where_filter_guards() -> None:
    assert validate_where_filter(None) is None
    assert validate_where_filter("  ") is None
    assert validate_where_filter("BOOKING_DATE >= '2026-01-01'") == "BOOKING_DATE >= '2026-01-01'"

    with pytest.raises(ValueError):
        validate_where_filter("WHERE A = 1")
    with pytest.raises(ValueError):
        validate_where_filter("A = 1; DROP TABLE X")


def test_netezza_catalog_column_resolution_both_nps_layouts() -> None:
    # NPS 7.0 default single-schema layout
    cmap_70 = resolve_netezza_catalog_columns(
        [
            "OBJID",
            "OBJECTNAME",
            "OWNER",
            "OBJECTTYPE",
            "ATTNUM",
            "ATTNAME",
            "FORMAT_TYPE",
            "ATTNOTNULL",
        ]
    )
    assert cmap_70.schema_or_owner_col == "OWNER"
    assert cmap_70.view_name_col == "OBJECTNAME"
    assert cmap_70.object_type_col == "OBJECTTYPE"
    assert cmap_70.type_col == "FORMAT_TYPE"

    # NPS 7.0.3+ multi-schema layout with expression column alias
    cmap_ms = resolve_netezza_catalog_columns(
        [
            "OBJID",
            "SCHEMA",
            "OWNER",
            "NAME",
            "TYPE",
            "ATTNUM",
            "ATTNAME",
            "FORMAT_TYPE(ATTYPID,ATTYPMOD)",
        ]
    )
    assert cmap_ms.schema_or_owner_col == "SCHEMA"
    assert cmap_ms.view_name_col == "NAME"
    assert cmap_ms.object_type_col == "TYPE"
    assert cmap_ms.type_col == "FORMAT_TYPE(ATTYPID,ATTYPMOD)"


def test_netezza_sql_snapshot_generation() -> None:
    dialect = NetezzaDialect()
    view = DiscoveredView(
        database_name="PROD_DB",
        schema_name="CORE",
        view_name="V_ACCOUNTS",
        owner_name="CORE",
        schema_hash="abc",
        columns=[
            ColumnInfo(1, "BALANCE", "NUMERIC(18,2)", True),
            ColumnInfo(2, "STATUS", "VARCHAR(20)", False),
            ColumnInfo(3, "BIG_NOTES", "VARCHAR(4000)", True),
        ],
    )

    rc_sql = build_row_count_sql(view, where_filter="STATUS <> 'TEST'")
    assert (
        rc_sql == 'SELECT COUNT(*) AS row_count FROM "CORE"."V_ACCOUNTS" WHERE STATUS <> \'TEST\''
    )

    stats_sql = build_column_stats_batch_sql(
        dialect,
        view,
        list(enumerate(view.columns)),
        max_minmax_string_len=1024,
    )
    assert 'AVG(CAST("BALANCE" AS DOUBLE)) AS c0_avg' in stats_sql
    assert 'STDDEV(CAST("BALANCE" AS DOUBLE)) AS c0_std' in stats_sql
    assert (
        'SUM(CASE WHEN "STATUS" IS NOT NULL AND LENGTH(TRIM("STATUS")) = 0 THEN 1 ELSE 0 END) AS c1_ws'
        in stats_sql
    )
    # BIG_NOTES exceeds 1024 -> MIN/MAX skipped
    assert "CAST(NULL AS VARCHAR(1)) AS c2_min" in stats_sql

    dist_sql = build_distinct_batch_sql(view, list(enumerate(view.columns[:2])))
    assert 'COUNT(DISTINCT "BALANCE") AS c0_distinct' in dist_sql
    assert 'COUNT(DISTINCT "STATUS") AS c1_distinct' in dist_sql

    dup_sql = build_duplicate_key_sql(view, ["STATUS", "BALANCE"])
    assert 'GROUP BY "STATUS", "BALANCE" HAVING COUNT(*) > 1' in dup_sql

    top_sql = build_top_n_sql(dialect, view, view.columns[1], top_k=10)
    assert 'CAST("STATUS" AS VARCHAR(255)) AS val' in top_sql
    assert top_sql.endswith("LIMIT 10")
