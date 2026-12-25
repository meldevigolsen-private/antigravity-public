"""Shared test fixtures for offline DuckDB and config testing."""

from __future__ import annotations

import pytest

from netezza_dq.config import RulesConfig, SettingsConfig
from netezza_dq.warehouse.duckdb_mock import DuckDbMockResource


@pytest.fixture
def duckdb_warehouse() -> DuckDbMockResource:
    return DuckDbMockResource(database_name="DEV_DB", include_broken_view=False)


@pytest.fixture
def duckdb_warehouse_with_failure() -> DuckDbMockResource:
    return DuckDbMockResource(
        database_name="DEV_DB",
        include_broken_view=True,
        failing_views=["V_BROKEN"],
    )


@pytest.fixture
def base_settings() -> SettingsConfig:
    return SettingsConfig.model_validate(
        {
            "environment": "dev",
            "database": "DEV_DB",
            "discovery": {
                "schema_allowlist": ["CORE", "REF"],
                "schema_denylist": [],
                "view_allowlist_patterns": ["^V_"],
                "view_denylist_patterns": [".*_TMP$"],
            },
            "execution": {
                "max_workers": 2,
                "columns_per_batch": 3,
                "distinct_columns_per_batch": 2,
            },
            "top_n": {
                "enabled": True,
                "max_distinct": 25,
                "top_k": 10,
                "min_count_k_anonymity": 10,
            },
        }
    )


@pytest.fixture
def sample_rules() -> RulesConfig:
    return RulesConfig.model_validate(
        {
            "views": {
                "CORE.V_ACCOUNTS": {
                    "freshness_column": "UPDATED_AT",
                    "freshness_max_age_hours": 24,
                    "primary_key_columns": ["ACCOUNT_ID"],
                    "row_count_min": 10,
                    "column_overrides": {
                        "NOTES": {"null_pct_max": 10.0},
                    },
                    "custom_sql_checks": [
                        {
                            "name": "negative_balance_warn",
                            "severity": "warn",
                            "sql": 'SELECT COUNT(*) FROM "CORE"."V_ACCOUNTS" WHERE "BALANCE_AMT" < 0',
                        }
                    ],
                },
                "CORE.V_TRANSACTIONS": {
                    "freshness_column": "BOOKING_DATE",
                    "freshness_max_age_hours": 24,
                    "primary_key_columns": ["TX_ID"],
                    "row_count_min": 1,
                },
            }
        }
    )
