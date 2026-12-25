"""Domain dataclasses for discovery, drift, profiling, checks, and run summaries."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, datetime
from typing import Literal

TypeCategory = Literal["numeric", "string", "temporal", "boolean", "other"]


def classify_type_category(data_type: str) -> TypeCategory:
    """Map Netezza / DuckDB SQL type names to coarse profiling categories."""
    upper = data_type.upper()
    if any(
        tok in upper
        for tok in (
            "INT",
            "NUMERIC",
            "DECIMAL",
            "FLOAT",
            "DOUBLE",
            "REAL",
            "NUMBER",
            "HUGEINT",
        )
    ):
        return "numeric"
    if any(tok in upper for tok in ("CHAR", "TEXT", "STRING", "VARCHAR", "NVARCHAR", "NCHAR")):
        return "string"
    if any(tok in upper for tok in ("DATE", "TIME", "TIMESTAMP")):
        return "temporal"
    if "BOOL" in upper:
        return "boolean"
    return "other"


@dataclass(frozen=True)
class ColumnInfo:
    column_order: int
    column_name: str
    data_type: str
    nullable: bool = True

    @property
    def type_category(self) -> TypeCategory:
        return classify_type_category(self.data_type)


@dataclass(frozen=True)
class DiscoveredView:
    database_name: str
    schema_name: str
    view_name: str
    owner_name: str
    schema_hash: str
    columns: list[ColumnInfo] = field(default_factory=list)

    @property
    def asset_key(self) -> str:
        return f"netezza/{self.schema_name.lower()}/{self.view_name.lower()}"

    @property
    def qualified_key(self) -> str:
        return f"{self.schema_name}.{self.view_name}"


@dataclass(frozen=True)
class DriftResult:
    asset_key: str
    status: Literal["unchanged", "changed", "new", "removed", "baseline_missing"]
    added_columns: list[str] = field(default_factory=list)
    removed_columns: list[str] = field(default_factory=list)
    changed_type_columns: list[str] = field(default_factory=list)


@dataclass
class RunContext:
    run_id: str
    run_date: date
    started_at_utc: datetime
    environment: str
    bundle_version: str


@dataclass
class ViewProfileResult:
    view: DiscoveredView
    drift: DriftResult
    table_metric: dict[str, object]
    column_metrics: list[dict[str, object]] = field(default_factory=list)
    check_results: list[dict[str, object]] = field(default_factory=list)
    top_values: list[dict[str, object]] = field(default_factory=list)


@dataclass
class RunExecutionResult:
    run_context: RunContext
    ended_at_utc: datetime
    views_discovered: int
    view_results: list[ViewProfileResult]
    removed_assets: list[dict[str, object]] = field(default_factory=list)
    extra_checks: list[dict[str, object]] = field(default_factory=list)

    @property
    def views_profiled(self) -> int:
        return len(self.view_results)

    @property
    def views_succeeded(self) -> int:
        return sum(1 for vr in self.view_results if vr.table_metric["status"] == "ok")

    @property
    def views_failed(self) -> int:
        return sum(1 for vr in self.view_results if vr.table_metric["status"] != "ok")

    @property
    def all_checks(self) -> list[dict[str, object]]:
        checks: list[dict[str, object]] = [*self.extra_checks]
        for vr in self.view_results:
            checks.extend(vr.check_results)
        return checks

    @property
    def failed_error_checks(self) -> int:
        return sum(1 for c in self.all_checks if not c["passed"] and c["severity"] == "error")

    @property
    def failed_warn_checks(self) -> int:
        return sum(1 for c in self.all_checks if not c["passed"] and c["severity"] == "warn")

    @property
    def exit_code(self) -> int:
        if self.views_failed > 0 or self.failed_error_checks > 0:
            return 2
        return 0

    @property
    def overall_status(self) -> str:
        if self.views_failed > 0 or self.failed_error_checks > 0:
            return "failed"
        if self.failed_warn_checks > 0:
            return "warning"
        return "success"
