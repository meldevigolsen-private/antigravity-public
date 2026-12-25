"""Environment, ODBC, proxy, TLS, Netezza, and Azure diagnostics."""

from __future__ import annotations

import importlib
import socket
import ssl
import struct
import sys
from dataclasses import dataclass
from typing import Any
from urllib.parse import urlsplit

from netezza_dq.config import RuntimeSecrets, SettingsConfig
from netezza_dq.network import (
    build_azure_transport_kwargs,
    normalize_proxy_url,
    redact_secret,
    resolve_ca_bundle,
)
from netezza_dq.sql.netezza import resolve_netezza_catalog_columns
from netezza_dq.warehouse.netezza_odbc import NetezzaOdbcResource


@dataclass(frozen=True)
class CheckOutcome:
    name: str
    status: str  # "OK" | "WARN" | "FAIL"
    detail: str


def _extract_azure_host(secrets: RuntimeSecrets) -> str | None:
    if secrets.azure_storage_account_url:
        return urlsplit(secrets.azure_storage_account_url).hostname
    if secrets.azure_storage_connection_string:
        parts = dict(
            item.split("=", 1)
            for item in secrets.azure_storage_connection_string.split(";")
            if "=" in item
        )
        account = parts.get("AccountName")
        suffix = parts.get("EndpointSuffix", "core.windows.net")
        if account:
            return f"{account}.blob.{suffix}"
    return None


def _check_python_and_imports(*, require_odbc: bool = True) -> list[CheckOutcome]:
    outcomes: list[CheckOutcome] = []
    bits = struct.calcsize("P") * 8
    outcomes.append(
        CheckOutcome(
            "python_runtime",
            "OK" if bits == 64 else "FAIL",
            f"Python {sys.version.split()[0]} ({bits}-bit) at {sys.executable}",
        )
    )
    for mod in ("dagster", "pyarrow", "pyodbc", "azure.storage.blob", "pydantic", "yaml"):
        try:
            loaded = importlib.import_module(mod)
            ver = getattr(loaded, "__version__", "installed")
            outcomes.append(CheckOutcome(f"import:{mod}", "OK", str(ver)))
        except Exception as exc:
            status = "WARN" if (mod == "pyodbc" and not require_odbc) else "FAIL"
            outcomes.append(CheckOutcome(f"import:{mod}", status, redact_secret(str(exc))))
    return outcomes


def _check_odbc_drivers(expected_driver: str, *, require_odbc: bool = True) -> CheckOutcome:
    fail_status = "FAIL" if require_odbc else "WARN"
    try:
        import pyodbc

        drivers = pyodbc.drivers()
        matched = [d for d in drivers if expected_driver.lower() in d.lower()]
        if matched:
            return CheckOutcome("odbc_drivers", "OK", f"Found: {', '.join(matched)}")
        if drivers:
            return CheckOutcome(
                "odbc_drivers",
                "WARN",
                f"Expected '{expected_driver}', found: {', '.join(drivers)}",
            )
        return CheckOutcome("odbc_drivers", fail_status, "No 64-bit ODBC drivers registered.")
    except Exception as exc:
        return CheckOutcome("odbc_drivers", fail_status, redact_secret(str(exc)))


def _check_proxy_and_ca(secrets: RuntimeSecrets) -> list[CheckOutcome]:
    outcomes: list[CheckOutcome] = []
    for label, raw in (("HTTP_PROXY", secrets.http_proxy), ("HTTPS_PROXY", secrets.https_proxy)):
        if not raw:
            outcomes.append(CheckOutcome(f"proxy:{label}", "OK", "not set (direct connection)"))
            continue
        try:
            norm = normalize_proxy_url(raw)
            encoded_note = " (percent-encoded '@' in userinfo)" if raw != norm else ""
            outcomes.append(
                CheckOutcome(f"proxy:{label}", "OK", f"{redact_secret(norm or '')}{encoded_note}")
            )
        except Exception as exc:
            outcomes.append(CheckOutcome(f"proxy:{label}", "FAIL", redact_secret(str(exc))))

    try:
        ca = resolve_ca_bundle(secrets.azure_ca_bundle)
        detail = "system/certifi trust store" if ca is True else f"PEM bundle: {ca}"
        outcomes.append(CheckOutcome("tls_ca_bundle", "OK", detail))
    except Exception as exc:
        outcomes.append(CheckOutcome("tls_ca_bundle", "FAIL", str(exc)))
    return outcomes


def _check_azure_reachability(secrets: RuntimeSecrets) -> CheckOutcome:
    host = _extract_azure_host(secrets)
    if not host:
        return CheckOutcome("azure_network", "WARN", "No Azure endpoint configured.")

    norm_proxy = normalize_proxy_url(secrets.https_proxy or secrets.http_proxy)
    try:
        if norm_proxy:
            parsed = urlsplit(norm_proxy)
            target_host = parsed.hostname or ""
            target_port = parsed.port or 80
            with socket.create_connection((target_host, target_port), timeout=5):
                return CheckOutcome(
                    "azure_network",
                    "OK",
                    f"TCP OK to proxy {target_host}:{target_port} (target Azure host: {host})",
                )
        ca = resolve_ca_bundle(secrets.azure_ca_bundle)
        ctx = (
            ssl.create_default_context(cafile=ca)
            if isinstance(ca, str)
            else ssl.create_default_context()
        )
        with (
            socket.create_connection((host, 443), timeout=5) as sock,
            ctx.wrap_socket(sock, server_hostname=host),
        ):
            return CheckOutcome("azure_network", "OK", f"Direct TLS 443 handshake OK to {host}")
    except ssl.SSLCertVerificationError as exc:
        return CheckOutcome(
            "azure_network",
            "FAIL",
            f"TLS certificate verification failed for {host}: {exc}. "
            "Export corporate root CA PEM and set AZURE_CA_BUNDLE.",
        )
    except Exception as exc:
        return CheckOutcome(
            "azure_network",
            "FAIL",
            redact_secret(f"Cannot reach Azure ({host}): {exc}"),
        )


def _check_netezza(secrets: RuntimeSecrets, settings: SettingsConfig) -> list[CheckOutcome]:
    if not (secrets.netezza_dsn or secrets.netezza_connection_string or secrets.netezza_server):
        return [CheckOutcome("netezza_connect", "WARN", "No Netezza connection configured.")]

    resource = NetezzaOdbcResource(
        database_name=secrets.netezza_database or settings.database,
        dsn=secrets.netezza_dsn,
        connection_string=secrets.netezza_connection_string,
        driver=secrets.netezza_driver,
        server=secrets.netezza_server,
        port=secrets.netezza_port,
        username=secrets.netezza_user,
        password=secrets.netezza_password,
        connect_timeout_sec=settings.execution.connect_timeout_sec,
        query_timeout_sec=settings.execution.query_timeout_sec,
    )
    outcomes: list[CheckOutcome] = []
    try:
        with resource.open_session() as session:
            one = session.fetch_one("SELECT 1")
            outcomes.append(CheckOutcome("netezza_connect", "OK", f"SELECT 1 -> {one}"))
            cols, _ = session.fetch_all(resource.dialect.probe_catalog_sql())
            cmap = resolve_netezza_catalog_columns(cols)
            outcomes.append(
                CheckOutcome(
                    "netezza_catalog",
                    "OK",
                    f"Mapped _V_RELATION_COLUMN: schema={cmap.schema_or_owner_col}, "
                    f"view={cmap.view_name_col}, type={cmap.object_type_col}, "
                    f"col={cmap.attname_col}, fmt={cmap.type_col}",
                )
            )
    except Exception as exc:
        outcomes.append(CheckOutcome("netezza_connect", "FAIL", redact_secret(str(exc))))
    return outcomes


def run_preflight(
    secrets: RuntimeSecrets,
    settings: SettingsConfig,
    *,
    skip_network: bool = False,
) -> list[CheckOutcome]:
    require_odbc = secrets.dq_env in ("test", "prod")
    outcomes = _check_python_and_imports(require_odbc=require_odbc)
    outcomes.append(_check_odbc_drivers(secrets.netezza_driver, require_odbc=require_odbc))
    outcomes.extend(_check_proxy_and_ca(secrets))
    if not skip_network and secrets.dq_env in ("test", "prod"):
        outcomes.append(_check_azure_reachability(secrets))
        outcomes.extend(_check_netezza(secrets, settings))
    # Verify azure transport kwargs compile cleanly without logging secrets.
    try:
        _ = build_azure_transport_kwargs(
            http_proxy=secrets.http_proxy,
            https_proxy=secrets.https_proxy,
            ca_bundle_path=secrets.azure_ca_bundle,
        )
    except Exception as exc:
        outcomes.append(CheckOutcome("azure_transport", "FAIL", redact_secret(str(exc))))
    return outcomes


def format_preflight_report(outcomes: list[CheckOutcome]) -> tuple[str, int]:
    lines: list[str] = []
    has_fail = False
    for item in outcomes:
        lines.append(f"[{item.status:4s}] {item.name}: {item.detail}")
        if item.status == "FAIL":
            has_fail = True
    return "\n".join(lines), (1 if has_fail else 0)


def smoke_test_azure_dict(secrets: RuntimeSecrets, container: str) -> dict[str, Any]:
    """Return safe config summary for ``smoke-azure`` logging."""
    return {
        "container": container,
        "has_connection_string": bool(secrets.azure_storage_connection_string),
        "account_url": secrets.azure_storage_account_url,
        "has_sas_token": bool(secrets.azure_storage_sas_token),
        "has_proxy": bool(secrets.https_proxy or secrets.http_proxy),
        "has_ca_bundle": bool(secrets.azure_ca_bundle),
    }
