"""Pydantic configuration models and external env/YAML loaders."""

from __future__ import annotations

import os
from pathlib import Path
from typing import Literal

import yaml
from dotenv import load_dotenv
from pydantic import BaseModel, Field, field_validator

EnvironmentName = Literal["dev", "test", "prod"]


class DiscoveryConfig(BaseModel):
    schema_allowlist: list[str] = Field(default_factory=list)
    schema_denylist: list[str] = Field(default_factory=lambda: ["ADMIN", "SYSTEM"])
    view_allowlist_patterns: list[str] = Field(default_factory=list)
    view_denylist_patterns: list[str] = Field(default_factory=lambda: [".*_TMP$", ".*_BAK$"])


class ExecutionConfig(BaseModel):
    max_workers: int = Field(default=3, ge=1, le=16)
    connect_timeout_sec: int = Field(default=15, ge=1, le=300)
    query_timeout_sec: int = Field(default=120, ge=5, le=3600)
    columns_per_batch: int = Field(default=25, ge=1, le=200)
    distinct_columns_per_batch: int = Field(default=6, ge=1, le=50)
    max_minmax_string_len: int = Field(default=1024, ge=16, le=65535)


class TopNConfig(BaseModel):
    enabled: bool = True
    max_distinct: int = Field(default=25, ge=1, le=500)
    top_k: int = Field(default=10, ge=1, le=100)
    min_count_k_anonymity: int = Field(default=10, ge=1, le=100000)
    extra_pii_denylist_patterns: list[str] = Field(default_factory=list)


class RetentionConfig(BaseModel):
    dagster_home_days: int = Field(default=30, ge=1, le=3650)
    log_files_keep: int = Field(default=14, ge=1, le=500)


class StorageConfig(BaseModel):
    local_output_dir: str = "data/parquet"
    azure_container: str = "dq-metrics"
    azure_base_prefix: str = "dq"
    azure_history_prefix: str = "history"
    azure_latest_prefix: str = "latest"
    local_baseline_path: str = "state/schema_baseline.json"

    @field_validator("azure_base_prefix", "azure_history_prefix", "azure_latest_prefix")
    @classmethod
    def _strip_slashes(cls, value: str) -> str:
        return value.strip().strip("/")


class SettingsConfig(BaseModel):
    environment: EnvironmentName = "dev"
    database: str = "DEV_DB"
    discovery: DiscoveryConfig = Field(default_factory=DiscoveryConfig)
    execution: ExecutionConfig = Field(default_factory=ExecutionConfig)
    top_n: TopNConfig = Field(default_factory=TopNConfig)
    retention: RetentionConfig = Field(default_factory=RetentionConfig)
    storage: StorageConfig = Field(default_factory=StorageConfig)


class ColumnRuleOverride(BaseModel):
    include_top_n: bool | None = None
    null_pct_max: float | None = Field(default=None, ge=0.0, le=100.0)


class CustomSqlCheck(BaseModel):
    name: str
    severity: Literal["warn", "error"] = "error"
    sql: str


class ViewRuleConfig(BaseModel):
    where_filter: str | None = None
    freshness_column: str | None = None
    freshness_max_age_hours: float | None = Field(default=None, gt=0.0)
    primary_key_columns: list[str] = Field(default_factory=list)
    row_count_min: int | None = Field(default=None, ge=0)
    row_count_max: int | None = Field(default=None, ge=0)
    column_overrides: dict[str, ColumnRuleOverride] = Field(default_factory=dict)
    custom_sql_checks: list[CustomSqlCheck] = Field(default_factory=list)

    def get_column_override(self, column_name: str) -> ColumnRuleOverride | None:
        target = column_name.upper()
        for key, override in self.column_overrides.items():
            if key.upper() == target:
                return override
        return None


class RulesDefaults(BaseModel):
    freshness_max_age_hours: float | None = Field(default=None, gt=0.0)
    null_pct_max: float | None = Field(default=None, ge=0.0, le=100.0)


class RulesConfig(BaseModel):
    defaults: RulesDefaults = Field(default_factory=RulesDefaults)
    views: dict[str, ViewRuleConfig] = Field(default_factory=dict)

    def get_view_rule(self, schema_name: str, view_name: str) -> ViewRuleConfig:
        target = f"{schema_name}.{view_name}".upper()
        for key, rule in self.views.items():
            if key.upper() == target:
                return rule
        return ViewRuleConfig()


class RuntimeSecrets(BaseModel):
    dq_env: EnvironmentName = "dev"
    dagster_home: str | None = None
    manifest_path: str = "state/discovered_views.json"
    local_output_dir: str | None = None

    netezza_dsn: str | None = None
    netezza_connection_string: str | None = None
    netezza_driver: str = "NetezzaSQL"
    netezza_server: str | None = None
    netezza_port: int = 5480
    netezza_database: str | None = None
    netezza_user: str | None = None
    netezza_password: str | None = None

    azure_storage_connection_string: str | None = None
    azure_storage_account_url: str | None = None
    azure_storage_sas_token: str | None = None
    azure_storage_container: str | None = None

    http_proxy: str | None = None
    https_proxy: str | None = None
    no_proxy: str | None = None
    azure_ca_bundle: str | None = None

    @classmethod
    def from_env(cls, env_file: str | Path | None = None) -> RuntimeSecrets:
        if env_file is not None:
            path = Path(env_file)
            if not path.is_file():
                raise FileNotFoundError(f"Environment file not found: {path}")
            load_dotenv(path, override=False)

        raw_env = (os.getenv("DQ_ENV") or "dev").strip().lower()
        if raw_env not in ("dev", "test", "prod"):
            raise ValueError(f"DQ_ENV must be one of dev/test/prod, got {raw_env!r}")

        raw_port = (os.getenv("NETEZZA_PORT") or "5480").strip()
        return cls(
            dq_env=raw_env,  # type: ignore[arg-type]
            dagster_home=_empty_to_none(os.getenv("DAGSTER_HOME")),
            manifest_path=_empty_to_none(os.getenv("DQ_MANIFEST_PATH"))
            or "state/discovered_views.json",
            local_output_dir=_empty_to_none(os.getenv("DQ_LOCAL_OUTPUT_DIR")),
            netezza_dsn=_empty_to_none(os.getenv("NETEZZA_DSN")),
            netezza_connection_string=_empty_to_none(os.getenv("NETEZZA_CONNECTION_STRING")),
            netezza_driver=_empty_to_none(os.getenv("NETEZZA_DRIVER")) or "NetezzaSQL",
            netezza_server=_empty_to_none(os.getenv("NETEZZA_SERVER")),
            netezza_port=int(raw_port),
            netezza_database=_empty_to_none(os.getenv("NETEZZA_DATABASE")),
            netezza_user=_empty_to_none(os.getenv("NETEZZA_USER")),
            netezza_password=_empty_to_none(os.getenv("NETEZZA_PASSWORD")),
            azure_storage_connection_string=_empty_to_none(
                os.getenv("AZURE_STORAGE_CONNECTION_STRING")
            ),
            azure_storage_account_url=_empty_to_none(os.getenv("AZURE_STORAGE_ACCOUNT_URL")),
            azure_storage_sas_token=_empty_to_none(os.getenv("AZURE_STORAGE_SAS_TOKEN")),
            azure_storage_container=_empty_to_none(os.getenv("AZURE_STORAGE_CONTAINER")),
            http_proxy=_empty_to_none(os.getenv("HTTP_PROXY")),
            https_proxy=_empty_to_none(os.getenv("HTTPS_PROXY")),
            no_proxy=_empty_to_none(os.getenv("NO_PROXY")),
            azure_ca_bundle=_empty_to_none(os.getenv("AZURE_CA_BUNDLE")),
        )


def _empty_to_none(value: str | None) -> str | None:
    if value is None:
        return None
    stripped = value.strip()
    return stripped if stripped else None


def load_settings(path: str | Path | None = None) -> SettingsConfig:
    if path is None:
        return SettingsConfig()
    cfg_path = Path(path)
    if not cfg_path.is_file():
        return SettingsConfig()
    raw = yaml.safe_load(cfg_path.read_text(encoding="utf-8")) or {}
    return SettingsConfig.model_validate(raw)


def load_rules(path: str | Path | None = None) -> RulesConfig:
    if path is None:
        return RulesConfig()
    cfg_path = Path(path)
    if not cfg_path.is_file():
        return RulesConfig()
    raw = yaml.safe_load(cfg_path.read_text(encoding="utf-8")) or {}
    return RulesConfig.model_validate(raw)
