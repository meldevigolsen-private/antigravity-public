"""Dynamic view discovery from Netezza _V_RELATION_COLUMN (or DuckDB catalog)."""

from __future__ import annotations

import re
from collections import defaultdict

from netezza_dq.config import DiscoveryConfig
from netezza_dq.manifest import compute_schema_hash
from netezza_dq.models import ColumnInfo, DiscoveredView
from netezza_dq.warehouse.base import WarehouseClient


def _matches_filters(schema_name: str, view_name: str, cfg: DiscoveryConfig) -> bool:
    schema_up = schema_name.upper()
    if cfg.schema_allowlist and schema_up not in {s.upper() for s in cfg.schema_allowlist}:
        return False
    if schema_up in {s.upper() for s in cfg.schema_denylist}:
        return False

    if cfg.view_allowlist_patterns and not any(
        re.search(pat, view_name, re.IGNORECASE) for pat in cfg.view_allowlist_patterns
    ):
        return False
    return not any(re.search(pat, view_name, re.IGNORECASE) for pat in cfg.view_denylist_patterns)


def discover_views(
    warehouse: WarehouseClient,
    discovery_cfg: DiscoveryConfig,
) -> list[DiscoveredView]:
    """Probe catalog columns, fetch views + columns, and apply allow/deny filters."""
    dialect = warehouse.dialect
    with warehouse.open_session() as session:
        catalog_cols, _ = session.fetch_all(dialect.probe_catalog_sql())
        sql = dialect.discover_views_sql(catalog_cols)
        _, rows = session.fetch_all(sql)

    grouped: dict[tuple[str, str], tuple[str, list[ColumnInfo]]] = {}
    columns_map: dict[tuple[str, str], list[ColumnInfo]] = defaultdict(list)
    owners: dict[tuple[str, str], str] = {}

    for row in rows:
        schema_name = str(row[0]).strip()
        owner_name = str(row[1]).strip() if row[1] is not None else schema_name
        view_name = str(row[2]).strip()
        col_order = int(row[3])
        col_name = str(row[4]).strip()
        data_type = str(row[5]).strip() if row[5] is not None else "UNKNOWN"
        not_null = bool(row[6]) if len(row) > 6 and row[6] is not None else False

        if not _matches_filters(schema_name, view_name, discovery_cfg):
            continue

        key = (schema_name, view_name)
        owners[key] = owner_name
        columns_map[key].append(
            ColumnInfo(
                column_order=col_order,
                column_name=col_name,
                data_type=data_type,
                nullable=not not_null,
            )
        )

    for key, cols in columns_map.items():
        grouped[key] = (owners[key], sorted(cols, key=lambda c: (c.column_order, c.column_name)))

    discovered: list[DiscoveredView] = []
    for (schema_name, view_name), (owner_name, cols) in sorted(
        grouped.items(), key=lambda item: (item[0][0].upper(), item[0][1].upper())
    ):
        discovered.append(
            DiscoveredView(
                database_name=warehouse.database_name,
                schema_name=schema_name,
                view_name=view_name,
                owner_name=owner_name,
                schema_hash=compute_schema_hash(cols),
                columns=cols,
            )
        )
    return discovered
