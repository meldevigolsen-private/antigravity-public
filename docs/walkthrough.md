# Netezza Data Quality Platform — Implementation Walkthrough

Implemented the approved design on branch `feat/netezza-dq-platform` and opened [PR #4](https://github.com/meldevigolsen-private/antigravity-public/pull/4) targeting `main` (left open for review per `AGENTS.md`).

## Changes Made (7 Logical Commits)

1. **`cbd66ab` — Project scaffold & config templates**
   - [pyproject.toml](../pyproject.toml), `uv.lock`, [.gitignore](../.gitignore), and `config/*.example.*` templates (`settings`, `rules`, `dev`, `test`, `prod`).
   - Core production deps kept lean (`dagster`, `pyodbc`, `pyarrow`, `azure-storage-blob`, `pydantic`, `pyyaml`, `python-dotenv`); `duckdb`, `pytest`, `ruff`, and `dagster-webserver` isolated in the `dev` extra.
2. **`2dfbed4` — Core models, proxy normalization, PII guardrails & Parquet schemas**
   - [network.py](../src/netezza_dq/network.py): auto-encodes literal `@` inside proxy usernames to `%40` (without double-encoding `%40`), validates `AZURE_CA_BUNDLE` without disabling TLS, and masks proxy/ODBC/Azure secrets in logs.
   - [privacy.py](../src/netezza_dq/privacy.py): EN/DA/GL banking PII column-name denylist, cardinality/YAML override rules, and k-anonymity floor collapsing counts `< 10` into `<suppressed>`.
   - [schemas.py](../src/netezza_dq/schemas.py): canonical flat PyArrow schemas for `dim_runs`, `dim_assets`, `fact_table_metrics`, `fact_column_metrics`, `fact_check_results`, and `fact_top_values` (naive UTC `timestamp[us]` + `date32` `run_date`, including 0-row tables).
3. **`a6b2180` — SQL dialects, safety guards & warehouse adapters**
   - [quoting.py](../src/netezza_dq/sql/quoting.py): double-quote identifier escaping and read-only validation for custom SQL assertions / `where_filter`.
   - [netezza.py](../src/netezza_dq/sql/netezza.py): Netezza 7.x SQL dialect + dynamic `_V_RELATION_COLUMN` column probe supporting both single-schema (`OWNER`/`OBJECTNAME`/`OBJECTTYPE`) and multi-schema (`SCHEMA`/`NAME`/`TYPE`) layouts.
   - [netezza_odbc.py](../src/netezza_dq/warehouse/netezza_odbc.py) & [duckdb_mock.py](../src/netezza_dq/warehouse/duckdb_mock.py): per-thread ODBC connections with timeout classification, plus a thread-safe synthetic DuckDB banking warehouse for offline dev/tests.
4. **`d5ade37` — Star-schema Parquet IO managers & pushdown profiling engine**
   - [base.py](../src/netezza_dq/io_managers/base.py), [local_parquet.py](../src/netezza_dq/io_managers/local_parquet.py), [azure_blob_parquet.py](../src/netezza_dq/io_managers/azure_blob_parquet.py): writes immutable `history/<table>/year=YYYY/month=MM/run_<ts>_<id>.parquet` first and promotes `latest/<table>.parquet` only after all 6 history writes succeed.
   - [discover.py](../src/netezza_dq/engine/discover.py), [drift.py](../src/netezza_dq/engine/drift.py), [profiler.py](../src/netezza_dq/engine/profiler.py), [assembler.py](../src/netezza_dq/engine/assembler.py): catalog discovery, Parquet/local-JSON schema drift detection, batched pushdown SQL with bounded `ThreadPoolExecutor` and continue-on-error isolation.
5. **`d113372` — Dagster `AssetSpec` graph, CLI, preflight & maintenance**
   - [assets.py](../src/netezza_dq/dagster_app/assets.py) & [definitions.py](../src/netezza_dq/dagster_app/definitions.py): external `AssetSpec` per discovered view + batched `@multi_asset` emitting all 6 tables with zero DB calls at import time.
   - [cli.py](../src/netezza_dq/cli.py), [preflight.py](../src/netezza_dq/preflight.py), [maintenance.py](../src/netezza_dq/maintenance.py): `discover`, `run` (`0`/`2`/`1` exit codes), `smoke-azure`, `preflight`, `prune` (30-day `DAGSTER_HOME` SQLite cleanup + log rotation).
6. **`02d4513` — Windows build/deploy/Task Scheduler scripts & docs**
   - [build-bundle.ps1](../scripts/build-bundle.ps1): builds a relocatable standalone Python 3.12 x64 zip (no `venv`, no absolute-path shims) with a temp-dir relocatability self-test and SHA-256 sidecar.
   - [deploy.ps1](../scripts/deploy.ps1): SHA-256 verification, local extraction, preflight gate, persistent `config/` + `state/`, junction swap, and `-Rollback`.
   - [preflight.ps1](../scripts/preflight.ps1), [run.ps1](../scripts/run.ps1), [register-task.ps1](../scripts/register-task.ps1), and [README.md](../README.md).
7. **`2298d78` — Offline test suite**
   - 9 test modules under `tests/` covering proxy/CA/redaction, EN/DA/GL PII & k-anonymity, SQL quoting/read-only safety/Netezza SQL snapshots, `_V_RELATION_COLUMN` layout probing & drift, DuckDB end-to-end profiling & continue-on-error, canonical 0-row/populated Parquet & mocked Azure Blob IO, offline Dagster `AssetSpec` graph & CLI, and `DAGSTER_HOME`/log pruning.

## Issues Caught & Fixed During Verification

- **Dagster `from __future__ import annotations` & `dg.Config` resolution**: removed future annotations in `assets.py` and switched `@multi_asset` to `yield dg.Output(...)` (`Iterator[dg.Output[pa.Table]]`) for Dagster 1.13 compatibility.
- **Dagster 1.13 deprecation warnings**: switched to `context.run.run_id`, added `register_run_timestamp` on `BaseParquetIOManager` instead of reading deprecated `OutputContext.metadata`, and used `result.asset_materializations_for_node(...)` in `cli.py`.
- **SAS `;sig=` redaction gap**: extended `_SIG_PARAM_RE` in `network.py` to match semicolon-delimited connection-string signatures as well as query-string `?sig=`/`&sig=`.
- **`ACCOUNT_STATUS` false positive in PII regex**: refined `account`/`konto` rules so identifier columns (`ACCOUNT_ID`, `ACCOUNT_NR`, `ACCOUNT_NO`, `KONTO`, `KONTO_NR`) stay blocked while categorical attributes (`ACCOUNT_STATUS`) are eligible for Top-N.
- **Offline `dev` preflight on hosts without `unixodbc`**: downgraded missing `pyodbc`/ODBC drivers to `WARN` in `dev` mode (still `FAIL` in `test`/`prod`).
- **Concurrent DuckDB initialization race**: added a `threading.Lock` in `DuckDbMockResource._ensure_conn()` after parallel worker threads raced on first-time `:memory:` seeding.
- **Secret scan**: verified zero internal hostnames or usernames exist in the repository (`rg` check passed).

## Validation Results

```text
uv run ruff check src tests          -> All checks passed!
uv run ruff format --check src tests -> 40 files already formatted
uv run pytest -v                     -> 56 passed in 6.22s (0 warnings)
```

## Remaining Manual Checks (Outside Offline Dev Environment)

1. **Windows 11 test laptop**: run `preflight.ps1 -Env test` (confirms exact `_V_RELATION_COLUMN` column mapping and 64-bit Netezza ODBC driver), run targeted `discover` + `run --env test --schemas ... --views ...`, inspect local Parquet tables in Power BI Desktop, run `smoke-azure --prefix test/smoke`, and build the release bundle with `scripts\build-bundle.ps1`.
2. **Windows Server prod**: copy zip + `.sha256` from the network share via `scripts\deploy.ps1`, configure persistent `config\prod.env`, `settings.yaml`, `rules.yaml` (and `ca-bundle.pem` if TLS inspection applies), run `preflight.ps1 -Env prod` and `smoke-azure`, execute `run.ps1` once manually while checking RAM, then register the daily task with `register-task.ps1`.
