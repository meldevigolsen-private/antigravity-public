"""Shared base logic for star-schema Parquet IO managers."""

from __future__ import annotations

import io
from datetime import UTC, datetime
from typing import Any

import dagster as dg
import pyarrow as pa
import pyarrow.parquet as pq
from pydantic import PrivateAttr

from netezza_dq.schemas import DQ_TABLES, enforce_schema


def format_history_relpath(
    *,
    base_prefix: str,
    history_prefix: str,
    table_name: str,
    run_started_utc: datetime,
    run_id: str,
) -> str:
    ts = run_started_utc.astimezone(UTC) if run_started_utc.tzinfo else run_started_utc
    short_id = run_id.replace("-", "")[:8]
    stamp = ts.strftime("%Y%m%dT%H%M%SZ")
    parts = [
        p.strip("/")
        for p in (
            base_prefix,
            history_prefix,
            table_name,
            f"year={ts.year:04d}",
            f"month={ts.month:02d}",
            f"run_{stamp}_{short_id}.parquet",
        )
        if p and p.strip("/")
    ]
    return "/".join(parts)


def format_latest_relpath(
    *,
    base_prefix: str,
    latest_prefix: str,
    table_name: str,
) -> str:
    parts = [
        p.strip("/")
        for p in (base_prefix, latest_prefix, f"{table_name}.parquet")
        if p and p.strip("/")
    ]
    return "/".join(parts)


def table_to_parquet_bytes(table: pa.Table) -> bytes:
    buf = io.BytesIO()
    pq.write_table(table, buf, compression="snappy", use_dictionary=True)
    return buf.getvalue()


def parquet_bytes_to_table(payload: bytes) -> pa.Table:
    return pq.read_table(io.BytesIO(payload))


def extract_run_started_utc(table: pa.Table) -> datetime:
    if "started_at_utc" in table.column_names and table.num_rows > 0:
        val = table.column("started_at_utc")[0].as_py()
        if isinstance(val, datetime):
            return val
    if "run_date" in table.column_names and table.num_rows > 0:
        val = table.column("run_date")[0].as_py()
        if val is not None:
            return datetime(val.year, val.month, val.day)
    return datetime.now(UTC).replace(tzinfo=None)


class BaseParquetIOManager(dg.ConfigurableIOManager):
    """Writes immutable history Parquet first, then promotes ``latest/`` snapshots."""

    base_prefix: str = "dq"
    history_prefix: str = "history"
    latest_prefix: str = "latest"
    expected_tables_per_run: int = len(DQ_TABLES)

    # Buffers pending latest payloads per run_id until all expected history writes succeed.
    _pending_latest: dict[str, dict[str, bytes]] = PrivateAttr(default_factory=dict)
    _run_timestamps: dict[str, datetime] = PrivateAttr(default_factory=dict)

    def _write_bytes(self, relpath: str, payload: bytes) -> str:
        raise NotImplementedError

    def _read_bytes(self, relpath: str) -> bytes | None:
        raise NotImplementedError

    def load_latest_table(self, table_name: str) -> pa.Table | None:
        relpath = format_latest_relpath(
            base_prefix=self.base_prefix,
            latest_prefix=self.latest_prefix,
            table_name=table_name,
        )
        raw = self._read_bytes(relpath)
        if raw is None:
            return None
        return parquet_bytes_to_table(raw)

    def write_table_direct(
        self,
        table_name: str,
        table: pa.Table,
        *,
        run_id: str,
        run_started_utc: datetime,
        write_latest: bool = True,
    ) -> dict[str, Any]:
        typed = enforce_schema(table_name, table)
        payload = table_to_parquet_bytes(typed)
        hist_rel = format_history_relpath(
            base_prefix=self.base_prefix,
            history_prefix=self.history_prefix,
            table_name=table_name,
            run_started_utc=run_started_utc,
            run_id=run_id,
        )
        hist_uri = self._write_bytes(hist_rel, payload)
        latest_uri = None
        if write_latest:
            latest_rel = format_latest_relpath(
                base_prefix=self.base_prefix,
                latest_prefix=self.latest_prefix,
                table_name=table_name,
            )
            latest_uri = self._write_bytes(latest_rel, payload)
        return {
            "history_uri": hist_uri,
            "latest_uri": latest_uri,
            "rows": typed.num_rows,
            "bytes": len(payload),
        }

    def register_run_timestamp(self, run_id: str, run_started_utc: datetime) -> None:
        self._run_timestamps[run_id] = run_started_utc

    def handle_output(self, context: dg.OutputContext, obj: pa.Table) -> None:
        table_name = context.asset_key.path[-1]
        typed = enforce_schema(table_name, obj)
        payload = table_to_parquet_bytes(typed)
        run_id = context.run_id

        if run_id not in self._run_timestamps:
            self._run_timestamps[run_id] = extract_run_started_utc(typed)
        run_ts = self._run_timestamps[run_id]

        hist_rel = format_history_relpath(
            base_prefix=self.base_prefix,
            history_prefix=self.history_prefix,
            table_name=table_name,
            run_started_utc=run_ts,
            run_id=run_id,
        )
        hist_uri = self._write_bytes(hist_rel, payload)

        pending = self._pending_latest.setdefault(run_id, {})
        pending[table_name] = payload

        latest_rel = format_latest_relpath(
            base_prefix=self.base_prefix,
            latest_prefix=self.latest_prefix,
            table_name=table_name,
        )
        promoted = False
        if len(pending) >= self.expected_tables_per_run:
            # All history blobs are now durably persisted; promote latest snapshots.
            for tbl, tbl_bytes in pending.items():
                rel = format_latest_relpath(
                    base_prefix=self.base_prefix,
                    latest_prefix=self.latest_prefix,
                    table_name=tbl,
                )
                self._write_bytes(rel, tbl_bytes)
            self._pending_latest.pop(run_id, None)
            self._run_timestamps.pop(run_id, None)
            promoted = True

        context.add_output_metadata(
            {
                "row_count": typed.num_rows,
                "size_bytes": len(payload),
                "history_path": hist_uri,
                "latest_target": latest_rel,
                "latest_promoted": promoted,
            }
        )

    def load_input(self, context: dg.InputContext) -> pa.Table:
        table_name = context.asset_key.path[-1]
        table = self.load_latest_table(table_name)
        if table is None:
            raise FileNotFoundError(f"No latest Parquet snapshot found for table '{table_name}'")
        return table
