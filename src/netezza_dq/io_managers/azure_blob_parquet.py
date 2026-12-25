"""Azure Blob Storage Parquet IO manager for production (and smoke tests)."""

from __future__ import annotations

from typing import Any

from netezza_dq.io_managers.base import BaseParquetIOManager
from netezza_dq.network import build_azure_transport_kwargs


def create_blob_service_client(
    *,
    connection_string: str | None = None,
    account_url: str | None = None,
    sas_token: str | None = None,
    http_proxy: str | None = None,
    https_proxy: str | None = None,
    ca_bundle_path: str | None = None,
) -> Any:
    """Create a ``BlobServiceClient`` configured with normalized proxy & CA bundle."""
    from azure.storage.blob import BlobServiceClient

    transport_kwargs = build_azure_transport_kwargs(
        http_proxy=http_proxy,
        https_proxy=https_proxy,
        ca_bundle_path=ca_bundle_path,
    )
    if connection_string:
        return BlobServiceClient.from_connection_string(connection_string, **transport_kwargs)
    if account_url and sas_token:
        credential = sas_token.lstrip("?")
        return BlobServiceClient(
            account_url=account_url,
            credential=credential,
            **transport_kwargs,
        )
    raise ValueError(
        "Azure Blob Storage requires AZURE_STORAGE_CONNECTION_STRING "
        "or both AZURE_STORAGE_ACCOUNT_URL and AZURE_STORAGE_SAS_TOKEN."
    )


class AzureBlobParquetIOManager(BaseParquetIOManager):
    """Stores star-schema Parquet files directly in Azure Blob Storage."""

    container_name: str
    connection_string: str | None = None
    account_url: str | None = None
    sas_token: str | None = None
    http_proxy: str | None = None
    https_proxy: str | None = None
    ca_bundle_path: str | None = None

    def _get_client(self) -> Any:
        return create_blob_service_client(
            connection_string=self.connection_string,
            account_url=self.account_url,
            sas_token=self.sas_token,
            http_proxy=self.http_proxy,
            https_proxy=self.https_proxy,
            ca_bundle_path=self.ca_bundle_path,
        )

    def _write_bytes(self, relpath: str, payload: bytes) -> str:
        service = self._get_client()
        blob_client = service.get_blob_client(container=self.container_name, blob=relpath)
        blob_client.upload_blob(
            payload,
            overwrite=True,
            content_type="application/octet-stream",
        )
        return f"az://{self.container_name}/{relpath}"

    def _read_bytes(self, relpath: str) -> bytes | None:
        from azure.core.exceptions import ResourceNotFoundError

        service = self._get_client()
        blob_client = service.get_blob_client(container=self.container_name, blob=relpath)
        try:
            downloader = blob_client.download_blob()
            return bytes(downloader.readall())
        except ResourceNotFoundError:
            return None

    def delete_blob(self, relpath: str) -> None:
        """Delete a blob (used by ``smoke-azure`` cleanup)."""
        service = self._get_client()
        blob_client = service.get_blob_client(container=self.container_name, blob=relpath)
        blob_client.delete_blob(delete_snapshots="include")
