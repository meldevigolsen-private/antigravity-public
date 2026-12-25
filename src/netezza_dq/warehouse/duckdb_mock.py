"""Synthetic DuckDB warehouse for offline development and automated testing."""

from __future__ import annotations

import threading
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from typing import Any

import dagster as dg
from pydantic import Field, PrivateAttr

from netezza_dq.sql.duckdb_dialect import DuckDbDialect


class _DuckDbSession:
    def __init__(self, conn: Any, failing_views: set[str]) -> None:
        self._conn = conn
        self._failing_views = {v.upper() for v in failing_views}

    def fetch_all(self, sql: str) -> tuple[list[str], list[tuple[Any, ...]]]:
        upper = sql.upper()
        for failing in self._failing_views:
            if failing in upper and "INFORMATION_SCHEMA" not in upper:
                raise RuntimeError(f"Simulated ODBC error querying view {failing}")
        result = self._conn.execute(sql)
        columns = [desc[0] for desc in (result.description or ())]
        rows = [tuple(row) for row in result.fetchall()]
        return columns, rows

    def fetch_one(self, sql: str) -> tuple[Any, ...] | None:
        _, rows = self.fetch_all(sql)
        return rows[0] if rows else None


def seed_synthetic_warehouse(conn: Any, *, include_broken_view: bool = False) -> None:
    """Create realistic banking-like schemas and views with zero real customer data."""
    now = datetime.now(UTC).replace(tzinfo=None, microsecond=0)
    fresh = now - timedelta(hours=6)
    stale = now - timedelta(hours=72)

    conn.execute("CREATE SCHEMA IF NOT EXISTS CORE;")
    conn.execute("CREATE SCHEMA IF NOT EXISTS REF;")

    # Build 30 accounts with deliberate null/zero/negative/whitespace/PII/low-cardinality cases.
    conn.execute(
        """
        CREATE OR REPLACE TABLE CORE.T_ACCOUNTS (
            ACCOUNT_ID INTEGER,
            CUSTOMER_NAME VARCHAR,
            CPR_NR VARCHAR,
            ACCOUNT_STATUS VARCHAR,
            COUNTRY_CODE VARCHAR,
            BALANCE_AMT DOUBLE,
            NOTES VARCHAR,
            UPDATED_AT TIMESTAMP
        );
        """
    )
    account_rows: list[tuple[Any, ...]] = []
    for i in range(1, 31):
        if i <= 15:
            status = "ACTIVE"
        elif i <= 27:
            status = "CLOSED"
        else:
            # Count=3 (< 10 k-anonymity floor) -> must collapse into <suppressed>
            status = "FROZEN"
        country = "GL" if i <= 20 else "DK"
        balance = 0.0 if i == 1 else (-250.5 if i == 2 else float(i * 1000))
        notes = "" if i == 1 else ("   " if i == 2 else (None if i == 3 else f"ok-{i}"))
        account_rows.append(
            (
                i,
                f"Person {i}",
                f"010190-{i:04d}",
                status,
                country,
                balance,
                notes,
                fresh,
            )
        )
    conn.executemany(
        "INSERT INTO CORE.T_ACCOUNTS VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        account_rows,
    )
    conn.execute("CREATE OR REPLACE VIEW CORE.V_ACCOUNTS AS SELECT * FROM CORE.T_ACCOUNTS;")

    # Transactions view with a duplicate TX_ID and stale freshness timestamp.
    conn.execute(
        """
        CREATE OR REPLACE TABLE CORE.T_TRANSACTIONS (
            TX_ID INTEGER,
            CURRENCY_CODE VARCHAR,
            AMOUNT DOUBLE,
            BOOKING_DATE TIMESTAMP
        );
        """
    )
    tx_rows = [
        (1, "DKK", 100.0, stale),
        (2, "DKK", 200.0, stale),
        (2, "EUR", 50.0, stale),  # deliberate duplicate PK
        (3, "USD", 75.0, stale),
    ]
    conn.executemany("INSERT INTO CORE.T_TRANSACTIONS VALUES (?, ?, ?, ?)", tx_rows)
    conn.execute("CREATE OR REPLACE VIEW CORE.V_TRANSACTIONS AS SELECT * FROM CORE.T_TRANSACTIONS;")

    # Clean reference view.
    conn.execute(
        """
        CREATE OR REPLACE TABLE REF.T_CURRENCIES (
            CURRENCY_CODE VARCHAR,
            IS_ACTIVE BOOLEAN
        );
        INSERT INTO REF.T_CURRENCIES VALUES
            ('DKK', TRUE), ('EUR', TRUE), ('USD', TRUE), ('SEK', FALSE);
        CREATE OR REPLACE VIEW REF.V_CURRENCIES AS SELECT * FROM REF.T_CURRENCIES;
        """
    )

    if include_broken_view:
        conn.execute(
            """
            CREATE OR REPLACE TABLE CORE.T_BROKEN (ID INTEGER);
            CREATE OR REPLACE VIEW CORE.V_BROKEN AS SELECT ID FROM CORE.T_BROKEN;
            """
        )


class DuckDbMockResource(dg.ConfigurableResource):
    """In-memory or file-backed DuckDB Dagster resource for dev and automated tests."""

    database_name: str = "DEV_DB"
    db_path: str | None = None
    include_broken_view: bool = False
    failing_views: list[str] = Field(default_factory=list)

    _dialect: DuckDbDialect = PrivateAttr(default_factory=DuckDbDialect)
    _conn: Any = PrivateAttr(default=None)
    _lock: threading.Lock = PrivateAttr(default_factory=threading.Lock)

    @property
    def dialect(self) -> DuckDbDialect:
        return self._dialect

    def _ensure_conn(self) -> Any:
        with self._lock:
            if self._conn is None:
                import duckdb

                target = self.db_path or ":memory:"
                conn = duckdb.connect(target)
                seed_synthetic_warehouse(conn, include_broken_view=self.include_broken_view)
                self._conn = conn
            return self._conn

    @contextmanager
    def open_session(self) -> Iterator[_DuckDbSession]:
        conn = self._ensure_conn()
        # Use a cursor for thread-safety across ThreadPoolExecutor workers.
        cursor = conn.cursor()
        try:
            yield _DuckDbSession(cursor, set(self.failing_views))
        finally:
            cursor.close()
