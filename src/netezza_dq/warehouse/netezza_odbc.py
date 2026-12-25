"""Netezza 7.x 64-bit ODBC warehouse adapter (one connection per worker thread)."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any

import dagster as dg
from pydantic import PrivateAttr

from netezza_dq.network import redact_secret
from netezza_dq.sql.netezza import NetezzaDialect
from netezza_dq.warehouse.base import QueryTimeoutError


def _is_timeout_error(exc: Exception) -> bool:
    text = str(exc).lower()
    return any(tok in text for tok in ("timeout", "timed out", "hyt00", "hyt01", "query canceled"))


class _PyOdbcSession:
    def __init__(self, conn: Any, query_timeout_sec: int) -> None:
        self._conn = conn
        self._query_timeout_sec = query_timeout_sec

    def fetch_all(self, sql: str) -> tuple[list[str], list[tuple[Any, ...]]]:
        cursor = self._conn.cursor()
        try:
            self._conn.timeout = self._query_timeout_sec
            cursor.execute(sql)
            columns = [desc[0] for desc in (cursor.description or ())]
            rows = [tuple(row) for row in cursor.fetchall()]
            return columns, rows
        except Exception as exc:
            if _is_timeout_error(exc):
                raise QueryTimeoutError(redact_secret(str(exc))) from exc
            raise RuntimeError(redact_secret(str(exc))) from exc
        finally:
            cursor.close()

    def fetch_one(self, sql: str) -> tuple[Any, ...] | None:
        _, rows = self.fetch_all(sql)
        return rows[0] if rows else None


class NetezzaOdbcResource(dg.ConfigurableResource):
    """Dagster resource opening per-thread read-only Netezza ODBC connections."""

    database_name: str
    dsn: str | None = None
    connection_string: str | None = None
    driver: str = "NetezzaSQL"
    server: str | None = None
    port: int = 5480
    username: str | None = None
    password: str | None = None
    connect_timeout_sec: int = 15
    query_timeout_sec: int = 120

    _dialect: NetezzaDialect = PrivateAttr(default_factory=NetezzaDialect)

    @property
    def dialect(self) -> NetezzaDialect:
        return self._dialect

    def build_connection_string(self) -> str:
        if self.connection_string:
            return self.connection_string
        if self.dsn:
            parts = [f"DSN={self.dsn}"]
            if self.username:
                parts.append(f"UID={self.username}")
            if self.password:
                parts.append(f"PWD={self.password}")
            if self.database_name:
                parts.append(f"DATABASE={self.database_name}")
            return ";".join(parts)
        if not self.server:
            raise ValueError(
                "Netezza connection requires NETEZZA_DSN, NETEZZA_CONNECTION_STRING, "
                "or NETEZZA_SERVER."
            )
        parts = [
            f"DRIVER={{{self.driver}}}",
            f"SERVER={self.server}",
            f"PORT={self.port}",
            f"DATABASE={self.database_name}",
        ]
        if self.username:
            parts.append(f"UID={self.username}")
        if self.password:
            parts.append(f"PWD={self.password}")
        return ";".join(parts)

    @contextmanager
    def open_session(self) -> Iterator[_PyOdbcSession]:
        import pyodbc  # Lazy import so offline dev/tests work cleanly.

        conn_str = self.build_connection_string()
        conn = pyodbc.connect(conn_str, autocommit=True, timeout=self.connect_timeout_sec)
        try:
            yield _PyOdbcSession(conn, self.query_timeout_sec)
        finally:
            conn.close()
