"""Warehouse client protocols and query timeout exception."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any, Protocol

from netezza_dq.sql.dialect import SqlDialect


class QueryTimeoutError(TimeoutError):
    """Raised when a warehouse query exceeds the configured timeout."""


class WarehouseSession(Protocol):
    def fetch_all(self, sql: str) -> tuple[list[str], list[tuple[Any, ...]]]: ...

    def fetch_one(self, sql: str) -> tuple[Any, ...] | None: ...


class WarehouseClient(Protocol):
    dialect: SqlDialect
    database_name: str

    @contextmanager
    def open_session(self) -> Iterator[WarehouseSession]: ...
