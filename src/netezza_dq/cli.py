"""Command-line entrypoint invoked via ``python -m netezza_dq.cli``."""

from __future__ import annotations

import argparse
import os
import sys
import uuid
from datetime import UTC, datetime
from pathlib import Path

import dagster as dg
import pyarrow as pa

from netezza_dq.config import RuntimeSecrets, load_settings
from netezza_dq.dagster_app.definitions import build_definitions, build_warehouse_resource
from netezza_dq.engine.discover import discover_views
from netezza_dq.io_managers.azure_blob_parquet import AzureBlobParquetIOManager
from netezza_dq.io_managers.base import parquet_bytes_to_table, table_to_parquet_bytes
from netezza_dq.maintenance import prune_dagster_home, rotate_log_files
from netezza_dq.manifest import filter_views, save_manifest
from netezza_dq.network import apply_normalized_proxy_env, redact_secret
from netezza_dq.preflight import format_preflight_report, run_preflight


def _split_csv(value: str | None) -> list[str]:
    if not value:
        return []
    return [item.strip() for item in value.split(",") if item.strip()]


def _load_runtime(args: argparse.Namespace) -> RuntimeSecrets:
    if getattr(args, "env", None):
        os.environ["DQ_ENV"] = args.env
    secrets = RuntimeSecrets.from_env(getattr(args, "env_file", None))
    if getattr(args, "env", None):
        secrets = secrets.model_copy(update={"dq_env": args.env})
    if getattr(args, "manifest", None):
        secrets = secrets.model_copy(update={"manifest_path": args.manifest})
    apply_normalized_proxy_env(
        http_proxy=secrets.http_proxy,
        https_proxy=secrets.https_proxy,
        no_proxy=secrets.no_proxy,
    )
    return secrets


def _cmd_discover(args: argparse.Namespace) -> int:
    secrets = _load_runtime(args)
    settings = load_settings(args.settings)
    warehouse = build_warehouse_resource(
        secrets,
        settings.database,
        connect_timeout_sec=settings.execution.connect_timeout_sec,
        query_timeout_sec=settings.execution.query_timeout_sec,
    )
    views = discover_views(warehouse, settings.discovery)
    schemas_filter = _split_csv(args.schemas)
    views_filter = _split_csv(args.views)
    if schemas_filter or views_filter:
        views = filter_views(views, schemas=schemas_filter, view_names=views_filter)
    out_path = save_manifest(
        secrets.manifest_path,
        views,
        database_name=warehouse.database_name,
    )
    print(f"Discovered {len(views)} view(s) -> {out_path}")
    return 0


def _cmd_run(args: argparse.Namespace) -> int:
    secrets = _load_runtime(args)
    settings = load_settings(args.settings)
    if secrets.dagster_home:
        home_path = Path(secrets.dagster_home)
        home_path.mkdir(parents=True, exist_ok=True)
        dagster_yaml = home_path / "dagster.yaml"
        if not dagster_yaml.exists():
            dagster_yaml.write_text("", encoding="utf-8")
        os.environ["DAGSTER_HOME"] = str(home_path)

    defs = build_definitions(
        secrets=secrets,
        settings_path=args.settings,
        rules_path=args.rules,
        manifest_path=secrets.manifest_path,
        dry_run=args.dry_run,
    )
    job = defs.resolve_job_def("dq_profile_job")
    run_config = {
        "ops": {
            "netezza_dq_star_schema": {
                "config": {
                    "schema_filter": _split_csv(args.schemas),
                    "view_filter": _split_csv(args.views),
                    "dry_run": bool(args.dry_run),
                }
            }
        }
    }

    if secrets.dagster_home:
        with dg.DagsterInstance.from_config(secrets.dagster_home) as instance:
            result = job.execute_in_process(run_config=run_config, instance=instance)
    else:
        result = job.execute_in_process(run_config=run_config)

    if not result.success:
        print("Dagster run failed.", file=sys.stderr)
        return 1

    exit_code = 0
    for mat in result.asset_materializations_for_node("netezza_dq_star_schema"):
        if mat and "dq_exit_code" in mat.metadata:
            val = mat.metadata["dq_exit_code"].value
            if isinstance(val, int) and val > exit_code:
                exit_code = val
            break

    if not args.skip_prune and secrets.dagster_home:
        prune_dagster_home(secrets.dagster_home, keep_days=settings.retention.dagster_home_days)
    if args.log_dir:
        rotate_log_files(args.log_dir, keep_files=settings.retention.log_files_keep)
    return exit_code


def _cmd_smoke_azure(args: argparse.Namespace) -> int:
    secrets = _load_runtime(args)
    settings = load_settings(args.settings)
    container = secrets.azure_storage_container or settings.storage.azure_container
    prefix = args.prefix.strip("/")
    blob_path = f"{prefix}/smoke_{datetime.now(UTC).strftime('%Y%m%dT%H%M%SZ')}_{uuid.uuid4().hex[:8]}.parquet"

    io_mgr = AzureBlobParquetIOManager(
        container_name=container,
        connection_string=secrets.azure_storage_connection_string,
        account_url=secrets.azure_storage_account_url,
        sas_token=secrets.azure_storage_sas_token,
        http_proxy=secrets.http_proxy,
        https_proxy=secrets.https_proxy,
        ca_bundle_path=secrets.azure_ca_bundle,
    )
    sample = pa.table({"probe": ["ok"], "ts_utc": [datetime.now(UTC).replace(tzinfo=None)]})
    payload = table_to_parquet_bytes(sample)

    uri = io_mgr._write_bytes(blob_path, payload)
    print(f"Uploaded smoke Parquet -> {uri} ({len(payload)} bytes)")
    downloaded = io_mgr._read_bytes(blob_path)
    if downloaded is None:
        raise RuntimeError("Smoke test read-back returned empty/None.")
    roundtrip = parquet_bytes_to_table(downloaded)
    assert roundtrip.num_rows == 1 and roundtrip.column("probe")[0].as_py() == "ok"
    print("Read-back verified OK.")
    if not args.keep_blob:
        io_mgr.delete_blob(blob_path)
        print(f"Deleted smoke blob: {uri}")
    return 0


def _cmd_preflight(args: argparse.Namespace) -> int:
    secrets = _load_runtime(args)
    settings = load_settings(args.settings)
    outcomes = run_preflight(secrets, settings, skip_network=args.skip_network)
    report, code = format_preflight_report(outcomes)
    print(report)
    return code


def _cmd_prune(args: argparse.Namespace) -> int:
    secrets = _load_runtime(args)
    settings = load_settings(args.settings)
    days = args.days if args.days is not None else settings.retention.dagster_home_days
    stats = prune_dagster_home(secrets.dagster_home, keep_days=days)
    removed_logs = rotate_log_files(args.log_dir, keep_files=settings.retention.log_files_keep)
    print(
        f"Pruned DAGSTER_HOME: deleted_runs={stats['deleted_runs']} "
        f"deleted_log_dirs={stats['deleted_log_dirs']} rotated_logs={removed_logs}"
    )
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="netezza-dq",
        description="Self-contained Dagster Netezza data quality CLI.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    def add_common(p: argparse.ArgumentParser) -> None:
        p.add_argument("--env", choices=("dev", "test", "prod"), default=None)
        p.add_argument("--env-file", default=None, help="Path to external .env file")
        p.add_argument("--settings", default=None, help="Path to settings.yaml")
        p.add_argument("--manifest", default=None, help="Override discovered_views.json path")

    p_disc = sub.add_parser("discover", help="Query catalog and write discovered_views.json")
    add_common(p_disc)
    p_disc.add_argument("--schemas", default=None, help="Comma-separated schema filter")
    p_disc.add_argument("--views", default=None, help="Comma-separated view filter")
    p_disc.set_defaults(func=_cmd_discover)

    p_run = sub.add_parser("run", help="Execute DQ profiling in-process and emit Parquet tables")
    add_common(p_run)
    p_run.add_argument("--rules", default=None, help="Path to rules.yaml")
    p_run.add_argument("--schemas", default=None, help="Comma-separated schema filter")
    p_run.add_argument("--views", default=None, help="Comma-separated view filter")
    p_run.add_argument(
        "--dry-run", action="store_true", help="Write locally without updating baseline"
    )
    p_run.add_argument("--skip-prune", action="store_true", help="Skip DAGSTER_HOME pruning")
    p_run.add_argument("--log-dir", default=None, help="Optional log directory to rotate")
    p_run.set_defaults(func=_cmd_run)

    p_smoke = sub.add_parser("smoke-azure", help="Upload/verify/delete a tiny Parquet blob")
    add_common(p_smoke)
    p_smoke.add_argument("--prefix", default="test/smoke", help="Blob prefix for smoke test")
    p_smoke.add_argument("--keep-blob", action="store_true", help="Do not delete smoke blob")
    p_smoke.set_defaults(func=_cmd_smoke_azure)

    p_pre = sub.add_parser("preflight", help="Check Python, ODBC, proxy, TLS, Netezza, and Azure")
    add_common(p_pre)
    p_pre.add_argument("--skip-network", action="store_true", help="Skip live network checks")
    p_pre.set_defaults(func=_cmd_preflight)

    p_prune = sub.add_parser("prune", help="Prune old DAGSTER_HOME runs and rotate log files")
    add_common(p_prune)
    p_prune.add_argument("--days", type=int, default=None, help="Retention window in days")
    p_prune.add_argument("--log-dir", default=None, help="Log directory to rotate")
    p_prune.set_defaults(func=_cmd_prune)

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        return int(args.func(args))
    except Exception as exc:
        print(f"FATAL: {redact_secret(str(exc))}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
