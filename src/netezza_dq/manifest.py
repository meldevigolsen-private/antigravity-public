"""Read/write deterministic discovered_views.json manifests."""

from __future__ import annotations

import hashlib
import json
import os
import tempfile
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from netezza_dq.models import ColumnInfo, DiscoveredView


def compute_schema_hash(columns: list[ColumnInfo]) -> str:
    """Compute a deterministic SHA-256 hash over ordered column metadata."""
    ordered = sorted(columns, key=lambda c: (c.column_order, c.column_name.upper()))
    canonical = [
        {
            "column_order": c.column_order,
            "column_name": c.column_name.upper(),
            "data_type": c.data_type.upper(),
            "nullable": bool(c.nullable),
        }
        for c in ordered
    ]
    payload = json.dumps(canonical, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def serialize_view(view: DiscoveredView) -> dict[str, Any]:
    return {
        "database_name": view.database_name,
        "schema_name": view.schema_name,
        "view_name": view.view_name,
        "owner_name": view.owner_name,
        "schema_hash": view.schema_hash,
        "columns": [
            {
                "column_order": c.column_order,
                "column_name": c.column_name,
                "data_type": c.data_type,
                "nullable": c.nullable,
            }
            for c in sorted(view.columns, key=lambda col: (col.column_order, col.column_name))
        ],
    }


def deserialize_view(raw: dict[str, Any]) -> DiscoveredView:
    cols = [
        ColumnInfo(
            column_order=int(c["column_order"]),
            column_name=str(c["column_name"]),
            data_type=str(c["data_type"]),
            nullable=bool(c.get("nullable", True)),
        )
        for c in raw.get("columns", [])
    ]
    schema_hash = str(raw.get("schema_hash") or compute_schema_hash(cols))
    return DiscoveredView(
        database_name=str(raw["database_name"]),
        schema_name=str(raw["schema_name"]),
        view_name=str(raw["view_name"]),
        owner_name=str(raw.get("owner_name") or raw["schema_name"]),
        schema_hash=schema_hash,
        columns=cols,
    )


def save_manifest(
    path: str | Path,
    views: list[DiscoveredView],
    *,
    database_name: str,
) -> Path:
    """Write discovered_views.json atomically."""
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        "version": 1,
        "generated_at_utc": datetime.now(UTC).isoformat(),
        "database_name": database_name,
        "view_count": len(views),
        "views": [
            serialize_view(v)
            for v in sorted(views, key=lambda x: (x.schema_name.upper(), x.view_name.upper()))
        ],
    }
    fd, tmp_name = tempfile.mkstemp(dir=target.parent, prefix=".manifest_", suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(payload, fh, indent=2, sort_keys=False)
            fh.write("\n")
        os.replace(tmp_name, target)
    except Exception:
        if os.path.exists(tmp_name):
            os.unlink(tmp_name)
        raise
    return target


def load_manifest(path: str | Path) -> list[DiscoveredView]:
    """Load discovered views from JSON manifest; returns [] if file does not exist."""
    target = Path(path)
    if not target.is_file():
        return []
    raw = json.loads(target.read_text(encoding="utf-8"))
    return [deserialize_view(item) for item in raw.get("views", [])]


def filter_views(
    views: list[DiscoveredView],
    *,
    schemas: list[str] | None = None,
    view_names: list[str] | None = None,
) -> list[DiscoveredView]:
    """Filter views by optional schema list or view list (supports 'VIEW' or 'SCHEMA.VIEW')."""
    schema_set = {s.strip().upper() for s in (schemas or []) if s.strip()}
    view_set = {v.strip().upper() for v in (view_names or []) if v.strip()}

    filtered: list[DiscoveredView] = []
    for view in views:
        if schema_set and view.schema_name.upper() not in schema_set:
            continue
        if view_set and (
            view.view_name.upper() not in view_set and view.qualified_key.upper() not in view_set
        ):
            continue
        filtered.append(view)
    return filtered
