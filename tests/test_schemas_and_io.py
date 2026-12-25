"""Tests for canonical PyArrow schemas, 0-row tables, local atomic IO, and mocked Azure Blob IO."""

from __future__ import annotations

from datetime import UTC, date, datetime
from pathlib import Path
from unittest.mock import MagicMock, patch

import pyarrow as pa
import pytest

from netezza_dq.io_managers.azure_blob_parquet import AzureBlobParquetIOManager
from netezza_dq.io_managers.base import (
    format_history_relpath,
    format_latest_relpath,
    parquet_bytes_to_table,
    table_to_parquet_bytes,
)
from netezza_dq.io_managers.local_parquet import LocalParquetIOManager
from netezza_dq.schemas import DQ_TABLES, PYARROW_SCHEMAS, build_table, empty_table


def test_all_empty_tables_roundtrip_with_exact_schema() -> None:
    for table_name in DQ_TABLES:
        tbl = empty_table(table_name)
        assert tbl.num_rows == 0
        assert tbl.schema == PYARROW_SCHEMAS[table_name]
        raw = table_to_parquet_bytes(tbl)
        restored = parquet_bytes_to_table(raw)
        assert restored.schema == PYARROW_SCHEMAS[table_name]


def test_history_and_latest_paths_follow_power_bi_layout() -> None:
    ts = datetime(2026, 12, 25, 5, 30, 15, tzinfo=UTC)
    hist = format_history_relpath(
        base_prefix="dq",
        history_prefix="history",
        table_name="fact_table_metrics",
        run_started_utc=ts,
        run_id="abcdef12-3456-7890",
    )
    assert (
        hist
        == "dq/history/fact_table_metrics/year=2026/month=12/run_20261225T053015Z_abcdef12.parquet"
    )
    assert (
        format_latest_relpath(
            base_prefix="dq", latest_prefix="latest", table_name="fact_table_metrics"
        )
        == "dq/latest/fact_table_metrics.parquet"
    )


def test_local_parquet_io_manager_roundtrip(tmp_path: Path) -> None:
    mgr = LocalParquetIOManager(output_dir=str(tmp_path))
    row = {
        "run_id": "r1",
        "run_date": date(2026, 12, 25),
        "started_at_utc": datetime(2026, 12, 25, 6, 0, tzinfo=UTC),
        "ended_at_utc": datetime(2026, 12, 25, 6, 1, tzinfo=UTC),
        "duration_sec": 60.0,
        "environment": "dev",
        "bundle_version": "0.1.0",
        "overall_status": "success",
        "views_discovered": 1,
        "views_profiled": 1,
        "views_succeeded": 1,
        "views_failed": 0,
        "checks_total": 0,
        "checks_failed": 0,
        "exit_code": 0,
        "error_summary": None,
    }
    tbl = build_table("dim_runs", [row])
    info = mgr.write_table_direct(
        "dim_runs",
        tbl,
        run_id="run-12345678",
        run_started_utc=datetime(2026, 12, 25, 6, 0),
        write_latest=True,
    )
    assert Path(info["history_uri"]).is_file()
    assert Path(info["latest_uri"]).is_file()

    loaded = mgr.load_latest_table("dim_runs")
    assert loaded is not None
    assert loaded.schema == PYARROW_SCHEMAS["dim_runs"]
    assert loaded.column("started_at_utc").type == pa.timestamp("us")  # naive UTC


def test_azure_blob_io_manager_passes_proxy_and_ca_bundle(tmp_path: Path) -> None:
    pem = tmp_path / "ca.pem"
    pem.write_text("FAKE-CA")
    mgr = AzureBlobParquetIOManager(
        container_name="dq-metrics",
        account_url="https://fakeacct.blob.core.windows.net",
        sas_token="?sv=2024&sig=abc",
        http_proxy="http://user@domain@proxy.local:80",
        ca_bundle_path=str(pem),
        base_prefix="test/smoke",
    )

    mock_blob = MagicMock()
    mock_service = MagicMock()
    mock_service.get_blob_client.return_value = mock_blob

    with patch("azure.storage.blob.BlobServiceClient", return_value=mock_service) as mock_cls:
        uri = mgr._write_bytes("test/smoke/probe.parquet", b"PAR1")

    assert uri == "az://dq-metrics/test/smoke/probe.parquet"
    call_kwargs = mock_cls.call_args.kwargs
    assert call_kwargs["proxies"]["https"] == "http://user%40domain@proxy.local:80"
    assert call_kwargs["connection_verify"] == str(pem.resolve())
    assert call_kwargs["credential"] == "sv=2024&sig=abc"
    mock_blob.upload_blob.assert_called_once()


def test_azure_blob_requires_auth() -> None:
    mgr = AzureBlobParquetIOManager(container_name="dq-metrics")
    with pytest.raises(ValueError, match="AZURE_STORAGE_CONNECTION_STRING"):
        mgr._write_bytes("a.parquet", b"x")
