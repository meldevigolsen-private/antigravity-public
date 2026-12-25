# Netezza Data Quality Platform (Dagster + Power BI Parquet)

Self-contained **Dagster** project that dynamically discovers **100+ Netezza views** from `_V_RELATION_COLUMN`, models them as external **`AssetSpec`** definitions, computes data quality metrics via **pushdown SQL only** (no raw rows stored), and writes **Power BI-optimized flat star-schema Parquet tables**.

## Environments

| Environment | Machine | Data source | Parquet output | Notes |
| --- | --- | --- | --- | --- |
| `dev` | Offline dev / CI | DuckDB synthetic warehouse | Local filesystem | Zero Netezza/Azure access needed |
| `test` | Windows 11 x64 work laptop | Netezza 7.x (64-bit ODBC, VPN) | Local filesystem | Optional `smoke-azure --prefix test/smoke`; builds prod bundle |
| `prod` | Windows Server x64 (16 GB RAM, no admin) | Netezza 7.x (64-bit ODBC) | Azure Blob Storage | Portable Python 3.12 bundle (no `venv`), Task Scheduler `run.ps1` |

## Output Parquet Star Schema

All 6 tables are flat, Snappy-compressed, strictly typed with explicit `pyarrow.Schema` (including 0-row tables), using naive UTC `timestamp[us]` plus `date32` `run_date` for clean Power BI relationships:

- `dim_runs` — 1 row per run (`run_id`, timestamps, overall status, counts, exit code)
- `dim_assets` — 1 row per discovered view per run (`asset_key`, `schema_hash`, drift diff, `is_active`)
- `fact_table_metrics` — 1 row per profiled view (`row_count`, freshness, duplicate key count, duration, status)
- `fact_column_metrics` — 1 row per column (nulls, distinct, min/max, avg/stddev, empty/whitespace, zero/negative, Top-N status)
- `fact_check_results` — 1 row per rule check (`schema_drift`, `row_count_bounds`, `freshness_sla`, `duplicate_key`, `null_pct`, `custom_sql`)
- `fact_top_values` — guarded low-cardinality frequency buckets (`distinct_count <= 25`, EN/DA/GL PII column-name denylist, `count >= 10` k-anonymity floor collapsing rare values into `<suppressed>`)

Storage layout (identical locally and in Azure Blob):

```text
<base_prefix>/history/<table>/year=YYYY/month=MM/run_<YYYYMMDDTHHMMSSZ>_<short_run_id>.parquet
<base_prefix>/latest/<table>.parquet
```

All 6 `history/` files are written **first**; `latest/` snapshots are promoted only once every history write succeeds so Power BI never observes a torn run.

## Local Development (Offline)

```bash
uv sync --extra dev
uv run ruff check src tests
uv run ruff format --check src tests
uv run pytest -v

# Optional offline end-to-end run against synthetic DuckDB views
uv run python -m netezza_dq.cli discover --env dev --manifest state/discovered_views.json
uv run python -m netezza_dq.cli run --env dev --manifest state/discovered_views.json

# Optional Dagster UI inspection on laptop
uv run dagster dev -m netezza_dq.dagster_app.definitions
```

## Laptop Testing (Windows 11 x64)

1. Copy `config/test.env.example` → `config/local/test.env`, `config/settings.example.yaml` → `config/local/settings.yaml`, and optionally `config/rules.example.yaml` → `config/local/rules.yaml`.
2. Run preflight diagnostics (checks 64-bit Python, DLL imports, Netezza ODBC driver, proxy `%40` encoding, TLS CA bundle, `_V_RELATION_COLUMN` column mapping):
   ```powershell
   uv run python -m netezza_dq.cli preflight --env test --env-file config\local\test.env --settings config\local\settings.yaml
   ```
3. Discover views and run a targeted subset writing local Parquet:
   ```powershell
   uv run python -m netezza_dq.cli discover --env test --env-file config\local\test.env --settings config\local\settings.yaml
   uv run python -m netezza_dq.cli run --env test --env-file config\local\test.env --settings config\local\settings.yaml --rules config\local\rules.yaml --schemas CORE --views V_ACCOUNTS
   ```
4. Optional Azure Blob smoke test (uploads, reads back, verifies, and deletes a tiny blob under `test/smoke/`):
   ```powershell
   uv run python -m netezza_dq.cli smoke-azure --env test --env-file config\local\test.env --settings config\local\settings.yaml --prefix test/smoke
   ```

## Build & Deploy Self-Contained Bundle

### 1. Build on Windows 11 laptop
```powershell
.\scripts\build-bundle.ps1
```
This downloads Astral standalone Python 3.12 x64, installs locked **production-only** dependencies directly into `python\` (no `venv`, no absolute-path `.exe` shims), runs a relocatability self-test from a temp directory, and creates `dist\netezza-dq-<version>.zip` + `.sha256`. Copy both files to your network share.

### 2. Deploy on Windows Server (no admin rights)
```powershell
.\deploy.ps1 -Source "\\share\netezza-dq\releases\netezza-dq-0.1.0.zip" -Target "D:\apps\netezza-dq"
```
This verifies SHA-256, unpacks to `D:\apps\netezza-dq\releases\0.1.0\`, seeds starter configs under persistent `config\` only if absent, runs offline preflight, and flips the `current` junction atomically. To roll back:
```powershell
.\deploy.ps1 -Target "D:\apps\netezza-dq" -Rollback
```

### 3. Configure Production & Verify Connectivity
1. Populate `D:\apps\netezza-dq\config\prod.env`, `settings.yaml`, and `rules.yaml`.
2. If Fortinet performs TLS inspection, export the corporate root CA PEM file and set `AZURE_CA_BUNDLE=D:\apps\netezza-dq\config\ca-bundle.pem` (never disable TLS verification).
3. Proxy usernames containing `@` (e.g., `http://user@domain@proxy:80`) are percent-encoded automatically to `%40` and redacted in logs.
4. Run live preflight and smoke test:
   ```powershell
   D:\apps\netezza-dq\current\scripts\preflight.ps1 -Root D:\apps\netezza-dq -Env prod
   D:\apps\netezza-dq\current\python\python.exe -m netezza_dq.cli smoke-azure --env prod --env-file D:\apps\netezza-dq\config\prod.env --settings D:\apps\netezza-dq\config\settings.yaml --prefix test/smoke
   ```

### 4. Schedule via Windows Task Scheduler
```powershell
D:\apps\netezza-dq\current\scripts\register-task.ps1 -Root D:\apps\netezza-dq -TaskName "NetezzaDQ-Daily" -AtTime "05:30"
```

Exit codes returned to Task Scheduler:
- `0` — all profiled views succeeded and all error-severity checks passed (warning checks keep `0`)
- `2` — at least one view query errored/timed out OR at least one error-severity DQ check failed
- `1` — fatal error (config, discovery, or Azure upload failure)
