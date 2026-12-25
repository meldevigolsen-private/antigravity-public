# Netezza Data Quality Platform (Dagster + Power BI Parquet) — Implementation Plan

## Goal Description

Build a self-contained, production-ready **Dagster** project that discovers and profiles **100+ Netezza views** using **pushdown SQL only** (no raw rows persisted), models the discovered views as Dagster external **`AssetSpec`** definitions, and writes **Power BI-optimized flat star-schema Parquet tables** (`dim_runs`, `dim_assets`, `fact_table_metrics`, `fact_column_metrics`, `fact_check_results`, `fact_top_values`).

The architecture spans three strictly isolated environments:

- **Development (cloud/offline dev environment)**: No access to Netezza or Azure. Uses an in-process **DuckDB** synthetic warehouse implementing the same adapter interface, a local Parquet IO manager, and offline unit/integration tests (including Netezza SQL generation snapshot tests).
- **Test (Windows 11 x64 work laptop)**: Internet, Netezza (via VPN), Azure Blob, and GitHub access. Runs against real Netezza writing Parquet locally (plus an optional `--prefix test/` Azure smoke-test command), builds the relocatable Windows Server bundle with `uv`, and stages releases to the network share.
- **Production (Windows Server x64, 16 GB RAM, no admin rights)**: No general internet; only Netezza and Azure Blob Storage (potentially via Fortinet proxy). Runs a **portable, relocatable Python 3.12 bundle** copied from the network share to a local folder on the server via **Windows Task Scheduler** (single-process `execute_in_process`, persistent auto-pruned local `DAGSTER_HOME`).

---

## Locked Architecture Decisions

| Area | Decision |
| --- | --- |
| **OS & ODBC bitness** | Windows 11 x64 (test) + Windows Server x64 (prod); 64-bit Netezza ODBC 7.x driver on both |
| **Python & dependencies** | Python 3.12 x64 via Astral `python-build-standalone`; core prod deps only (`dagster`, `pyodbc`, `pyarrow`, `azure-storage-blob`, `pyyaml`, `pydantic`); dev-only extras (`duckdb`, `pytest`, `ruff`, `dagster-webserver`) excluded from prod bundle |
| **Bundling & deployment** | Built on Win11 laptop with `uv`; installed directly into portable Python (no brittle `venv` / absolute-path `.exe` shims); staged to `releases/<version>/` on network share; copied to a local folder on server with persistent `config/` + `state/` outside release folder and 1-command rollback |
| **Network & TLS diagnostics** | Proxy/TLS routing on server is TBD; include `preflight.ps1` + Python `preflight` CLI checking ODBC driver, proxy `%40` URL encoding, DNS/TCP reachability, TLS/CA cert chain, and optional Azure read/write probe |
| **Auth & secrets** | Netezza: ODBC DSN or connection string + user/password from external env file. Azure Blob: Connection String or SAS token from external env file. Zero secrets in git |
| **View discovery** | Dynamic discovery from Netezza `_V_RELATION_COLUMN` (single DB, configurable schema allowlist/denylist) into a deterministic `discovered_views.json` manifest; optional YAML overrides for rules/filters/PII |
| **Dagster modeling** | External `AssetSpec` per discovered Netezza view (loaded from manifest, zero DB calls at import time) + single batched `@multi_asset` emitting the 6 star-schema Parquet tables via unified IO manager interface |
| **Compute & scale** | Pushdown SQL only; column batching for wide views; bounded `ThreadPoolExecutor` (`max_workers=2..4`, one ODBC connection per thread); per-view query timeout; continue-on-error |
| **DQ scope** | Table basics (row count, column count, schema drift, freshness), column profiling (null count/%, distinct count, min/max, numeric avg/stddev, empty/whitespace, zero/negative), rules (duplicate keys, row bounds, freshness SLA, custom SQL assertions), and guarded automatic Top-N |
| **Top-N privacy** | Automatic only when `distinct_count <= 25`, column name does not match English/Danish/Greenlandic banking PII regex denylist, and bucket `count >= 10` (else collapsed into `<suppressed>`), plus per-column YAML overrides; stored in flat `fact_top_values` |
| **Parquet layout** | Flat, strongly typed, naive-UTC `timestamp[us]` + `run_date` (`date32`), Snappy-compressed. Immutable history files under `history/<table>/year=YYYY/month=MM/run_<ts>_<id>.parquet` written first, then `latest/<table>.parquet` overwritten |
| **Run history & scheduling** | PowerShell `.ps1` wrappers allowed on both machines; Windows Task Scheduler invokes `run.ps1`; persistent local `DAGSTER_HOME` SQLite auto-pruned to 30 days + rotating logs; exit codes `0` (pass), `2` (DQ failure or view error), `1` (fatal crash) |
| **CI** | Local `ruff` + `pytest` commands only (no GitHub Actions workflow in v1) |
| **Git workflow** | Follow `AGENTS.md`: create a feature branch, logical cohesive commits, push, and open a PR targeting `main` (leave open for review) |

---

## Architecture Overview

```mermaid
flowchart LR
    subgraph DEV["Dev Environment (Offline / No Data)"]
        D1["DuckDB Synthetic Warehouse"]
        D2["pytest + ruff + SQL Snapshots"]
        D3["Local Parquet Output"]
    end

    subgraph TEST["Test Laptop (Win11 x64)"]
        T1["GitHub Repo (uv.lock)"]
        T2["Netezza (VPN, ODBC 7.x)"]
        T3["Local Parquet + Optional Azure test/"]
        T4["build-bundle.ps1 (Relocatable Zip)"]
    end

    subgraph SHARE["Network Share (Staging Only)"]
        S1["releases/vX.Y.Z/netezza-dq-bundle.zip"]
    end

    subgraph PROD["Prod Server (Win Server x64, 16 GB RAM, No Admin)"]
        P1["deploy.ps1 -> Local App Dir"]
        P2["Task Scheduler -> run.ps1"]
        P3["Portable Python 3.12 (No venv)"]
        P4["Persistent config/, state/, DAGSTER_HOME"]
        P5["Netezza (ODBC 7.x, Pushdown SQL)"]
        P6["Azure Blob Storage (Parquet + Power BI)"]
    end

    T1 --> T4 --> S1 --> P1 --> P3
    D1 --> D3
    T2 --> T3
    P2 --> P3
    P4 --> P3
    P3 -->|"Bounded parallel (2-4)"| P5
    P3 -->|"history/ then latest/"| P6
```

### Runtime Execution Flow

```mermaid
sequenceDiagram
    participant TS as Task Scheduler
    participant PS as run.ps1
    participant CLI as netezza_dq.cli
    participant NZ as Netezza (ODBC)
    participant DG as Dagster (in-process)
    participant IO as Parquet IO Manager

    TS->>PS: Trigger scheduled run
    PS->>CLI: python.exe -m netezza_dq.cli discover
    CLI->>NZ: Probe & query _V_RELATION_COLUMN
    NZ-->>CLI: Views + column metadata
    CLI->>CLI: Apply allow/deny filters & write discovered_views.json
    PS->>CLI: python.exe -m netezza_dq.cli run
    CLI->>DG: Load Definitions (AssetSpecs from manifest) & execute_in_process
    DG->>IO: Read latest schema baseline (drift check)
    DG->>NZ: Bounded parallel pushdown SQL (batched columns, per-view timeout)
    NZ-->>DG: Aggregate metrics, rule counts, guarded Top-N
    DG->>IO: Write 6 typed PyArrow tables (history/ first, then latest/)
    CLI->>CLI: Prune DAGSTER_HOME (>30 days) & rotate logs
    CLI-->>PS: Exit code 0 (pass) | 2 (DQ/view error) | 1 (fatal)
    PS-->>TS: Return exit code
```

---

## User Review Required

> [!IMPORTANT]
> **Proxy Username Encoding (`@` Inside Username):** Fortinet proxy URLs using `user@domain` format (e.g., `http://<username>@<domain>@<proxy-host>:80`) contain a literal `@` in the userinfo portion, which breaks RFC 3986 URL parsers (`urllib`, `requests`, `azure-storage-blob`). Our `network.py` helper will detect and percent-encode any unencoded `@` inside the username into `%40` (and validate `NO_PROXY` / `HTTP_PROXY` / `HTTPS_PROXY` without ever printing credentials in logs).

> [!CAUTION]
> **SSL/TLS Certificate Verification:** Do **not** disable TLS verification (`connection_verify=False`) in production. If Fortinet performs HTTPS inspection, export the corporate root CA certificate as a PEM file and configure `AZURE_CA_BUNDLE` (pointing to that PEM file on the server). `preflight.ps1` will diagnose TLS chain failures clearly and print the exact CA error.

> [!WARNING]
> **Why We Do Not Ship a `venv` or Run Directly From the Network Share:** Standard Windows virtual environments embed absolute paths inside `pyvenv.cfg` and `Scripts\*.exe` launchers, breaking when moved from your laptop to the server. Likewise, running Dagster's SQLite `DAGSTER_HOME` directly on an SMB network share risks file-locking corruption and slow imports. Our bundle installs packages directly into a portable `python-build-standalone` directory invoked strictly via `python.exe -m ...`, and `deploy.ps1` copies releases onto a local user-writable folder on the server.

> [!IMPORTANT]
> **Things to Verify During First Laptop/Server Preflight:**
> 1. Exact columns returned by `_V_RELATION_COLUMN` on your Netezza 7.x instance (IBM 7.0.3+ supports `SCHEMA` on multi-schema systems vs `OWNER` only on single-schema systems, plus `NAME`/`OBJECTNAME` and `TYPE`/`OBJECTTYPE` aliases). Our discovery module probes `SELECT * FROM _V_RELATION_COLUMN WHERE 1=0` first and adapts automatically.
> 2. Whether the production server reaches `*.blob.core.windows.net` directly or through the corporate proxy, and whether a custom Fortinet root CA PEM bundle is needed.
> 3. Exact local disk drive/path available to your non-admin user on the server (e.g., `C:\Users\<svc_or_user>\apps\netezza-dq` or `D:\apps\netezza-dq`).
> 4. Whether `pyarrow` / `pyodbc` C++ runtime DLLs load cleanly without admin installation (`python-build-standalone` bundles `vcruntime140*.dll`, and `preflight` explicitly imports and exercises both).

---

## Proposed Changes

### Repository Layout

```text
antigravity-public/
├── AGENTS.md                           # (existing — git workflow rules)
├── .gitignore                          # [NEW] ignore .env, secrets, dist/, data/, state/, logs/
├── pyproject.toml                      # [NEW] uv/PEP 621 config, prod deps vs [dev] extras, ruff/pytest config
├── uv.lock                             # [NEW] locked dependency graph (generated via uv lock)
├── README.md                           # [NEW] setup, dev/test/prod runbook, Power BI connection guide
├── config/
│   ├── settings.example.yaml           # [NEW] discovery patterns, concurrency, Top-N PII policy, Power BI prefixes
│   ├── rules.example.yaml              # [NEW] optional per-view/per-column overrides, thresholds, custom SQL checks
│   ├── dev.env.example                 # [NEW] dev environment template
│   ├── test.env.example                # [NEW] laptop test template (Netezza + local Parquet + optional Azure test/)
│   └── prod.env.example                # [NEW] server prod template (Netezza + Azure Blob + proxy/CA placeholders)
├── scripts/
│   ├── build-bundle.ps1                # [NEW] Win11 laptop: build relocatable portable Python 3.12 zip + checksum
│   ├── deploy.ps1                      # [NEW] Server: unpack release from share -> local releases/<ver>, swap current/, rollback
│   ├── preflight.ps1                   # [NEW] Diagnostic wrapper checking OS, 64-bit ODBC, DLLs, proxy, TLS, Netezza, Azure
│   ├── run.ps1                         # [NEW] Task Scheduler entrypoint (discover -> run -> prune -> rotate logs -> exit code)
│   └── register-task.ps1               # [NEW] Helper to register/inspect non-admin Scheduled Task for current user
├── src/
│   └── netezza_dq/
│       ├── __init__.py                 # [NEW] package version constant
│       ├── config.py                   # [NEW] Pydantic models for settings, rules, env secrets, and CLI flags
│       ├── network.py                  # [NEW] Proxy URL %40 encoder, NO_PROXY builder, CA bundle validation, redaction
│       ├── privacy.py                  # [NEW] Top-N PII regex denylist (EN/DA/GL), k-anonymity bucketing (<suppressed>)
│       ├── schemas.py                  # [NEW] Canonical PyArrow schemas + DDL constants for all 6 star-schema tables
│       ├── models.py                   # [NEW] Dataclasses for DiscoveredView, ColumnInfo, RunResult, Metric rows
│       ├── manifest.py                 # [NEW] Read/write/validate discovered_views.json + dev fixture manifest
│       ├── sql/
│       │   ├── __init__.py             # [NEW]
│       │   ├── quoting.py              # [NEW] Safe double-quote identifier escaping + read-only custom SQL validator
│       │   ├── dialect.py              # [NEW] SqlDialect protocol + query builders (profile, distinct, dupes, freshness, top-n)
│       │   ├── netezza.py              # [NEW] Netezza 7.x SQL dialect + dynamic _V_RELATION_COLUMN probe/parser
│       │   └── duckdb_dialect.py       # [NEW] DuckDB dialect (used strictly in dev/tests; zero prod import required)
│       ├── warehouse/
│       │   ├── __init__.py             # [NEW]
│       │   ├── base.py                 # [NEW] WarehouseClient protocol + Dagster Resource interfaces
│       │   ├── netezza_odbc.py         # [NEW] pyodbc resource (per-thread connection, timeout, DSN or conn str)
│       │   └── duckdb_mock.py          # [NEW] Synthetic banking-like fixture views (dev/tests only, lazy import)
│       ├── io_managers/
│       │   ├── __init__.py             # [NEW]
│       │   ├── base.py                 # [NEW] BaseParquetIOManager (schema enforcement, history-first/latest-last layout)
│       │   ├── local_parquet.py        # [NEW] LocalParquetIOManager (dev/test; atomic temp-file rename)
│       │   └── azure_blob_parquet.py   # [NEW] AzureBlobParquetIOManager (prod; connection string/SAS, proxies, CA bundle)
│       ├── engine/
│       │   ├── __init__.py             # [NEW]
│       │   ├── discover.py             # [NEW] Catalog discovery, allowlist/denylist filtering, manifest generation
│       │   ├── drift.py                # [NEW] Schema drift detector comparing discovered columns to previous baseline
│       │   ├── profiler.py             # [NEW] Bounded ThreadPoolExecutor orchestrator, column batching, partial failures
│       │   └── assembler.py            # [NEW] Converts RunResult into 6 strictly-typed PyArrow tables
│       ├── dagster_app/
│       │   ├── __init__.py             # [NEW]
│       │   ├── assets.py               # [NEW] External AssetSpecs from manifest + batched @multi_asset for 6 tables
│       │   ├── jobs.py                 # [NEW] dq_profile_job + DqRunConfig
│       │   └── definitions.py          # [NEW] Env-aware Definitions factory (dev | test | prod)
│       ├── maintenance.py              # [NEW] DAGSTER_HOME SQLite pruning (30-day retention) + log rotation
│       ├── preflight.py                # [NEW] Diagnostic probes (ODBC, DLLs, proxy, TLS, Netezza, Azure test blob)
│       └── cli.py                      # [NEW] python -m netezza_dq.cli (discover|run|smoke-azure|preflight|prune)
└── tests/
    ├── conftest.py                     # [NEW] Synthetic DuckDB warehouse + temp dirs + sample configs
    ├── test_config_and_network.py      # [NEW] Proxy %40 normalization, redaction, env loading, CA validation
    ├── test_privacy.py                 # [NEW] EN/DA/GL PII regexes, YAML overrides, k-anonymity <suppressed>
    ├── test_quoting_and_netezza_sql.py # [NEW] Identifier escaping, SQL safety guard, Netezza SQL snapshot tests
    ├── test_discover_and_drift.py      # [NEW] _V_RELATION_COLUMN column-alias probing, filters, schema drift diffs
    ├── test_profiler_duckdb.py         # [NEW] End-to-end profiling on synthetic views (nulls, dupes, Top-N, errors)
    ├── test_schemas_and_io.py          # [NEW] PyArrow schema consistency, 0-row tables, history-first/latest-last, mocked Azure Blob
    ├── test_dagster_definitions.py     # [NEW] AssetSpec graph loading offline, execute_in_process, exit codes
    └── test_maintenance.py             # [NEW] DAGSTER_HOME SQLite pruning + rotating logs
```

---

### Component 1: Project Configuration, Packaging & Security Guardrails

#### [NEW] `pyproject.toml` & `.gitignore`
- `requires-python = ">=3.12,<3.13"`
- Core dependencies (shipped in prod bundle — lean for 16 GB RAM):
  - `dagster>=1.9,<2`
  - `pyodbc>=5.1,<6`
  - `pyarrow>=17,<20`
  - `azure-storage-blob>=12.23,<13`
  - `pydantic>=2.9,<3`
  - `pyyaml>=6.0,<7`
  - `python-dotenv>=1.0,<2`
- `[project.optional-dependencies]` `dev`:
  - `duckdb>=1.1,<2`
  - `pytest>=8.3`
  - `ruff>=0.7`
  - `dagster-webserver>=1.9,<2` (laptop UI exploration only)
- `.gitignore`: `.env`, `*.local.env`, `config/local/`, `dist/`, `data/`, `state/`, `logs/`, `discovered_views.json`, `.dagster_home/`, `*.parquet`, `*.zip`, `.venv/`.

#### [NEW] `src/netezza_dq/network.py`
Normalizes proxy URLs safely before passing them to `azure-storage-blob` (`BlobServiceClient(..., proxies=..., connection_verify=...)`) and `os.environ`.

```python
from urllib.parse import quote, urlsplit, urlunsplit

def normalize_proxy_url(raw_url: str | None) -> str | None:
    """Percent-encode literal '@' inside userinfo (e.g. user@domain@proxy:80)."""
    if not raw_url or not raw_url.strip():
        return None
    url = raw_url.strip()
    scheme, rest = url.split("://", 1) if "://" in url else ("http", url)
    # Split off path/query before splitting authority on the *last* '@'
    authority, sep, tail = rest.partition("/")
    if authority.count("@") >= 2:
        userinfo, hostport = authority.rsplit("@", 1)
        if ":" in userinfo:
            user, password = userinfo.split(":", 1)
            encoded_userinfo = f"{quote(user, safe='%')}:{quote(password, safe='%')}"
        else:
            encoded_userinfo = quote(userinfo, safe="%")
        authority = f"{encoded_userinfo}@{hostport}"
    parsed = urlsplit(f"{scheme}://{authority}{sep}{tail}")
    return urlunsplit(parsed)
```
Also provides `redact_secret(text)` (masks proxy userinfo, `AccountKey=...`, `SharedAccessSignature=...`, `sig=...`, `PWD=...` in logs/errors) and `build_azure_transport_kwargs(env_config)` returning `{"proxies": ..., "connection_verify": ca_bundle_path_or_true}`.

#### [NEW] `src/netezza_dq/config.py`
Pydantic v2 models for:
- `SettingsConfig` (`settings.yaml`): `environment` (`dev` | `test` | `prod`), `database`, `discovery` (schema allowlist/denylist, view regex allowlist/denylist), `execution` (`max_workers=3`, `query_timeout_sec=120`, `columns_per_batch=25`, `connect_timeout_sec=15`), `top_n` (`enabled=True`, `max_distinct=25`, `top_k=10`, `min_count_k_anonymity=10`, `pii_denylist_patterns`), `retention` (`dagster_home_days=30`, `log_files_keep=14`), `storage` (`local_output_dir`, `azure_container`, `azure_base_prefix="dq"`, `azure_history_prefix="history"`, `azure_latest_prefix="latest"`).
- `RulesConfig` (`rules.yaml`, optional): per-view `where_filter`, `freshness_column`, `freshness_max_age_hours`, `primary_key_columns`, `row_count_min`, `row_count_max`, `column_overrides` (`include_top_n: bool`, `null_pct_max`), and `custom_sql_checks` (`name`, `severity`, `sql` returning single integer `fail_count`).
- `RuntimeSecrets` (loaded from external env file outside repo): `NETEZZA_DSN` or `NETEZZA_CONNECTION_STRING` / `NETEZZA_DRIVER` / `NETEZZA_SERVER` / `NETEZZA_PORT` / `NETEZZA_DATABASE`, `NETEZZA_USER`, `NETEZZA_PASSWORD`, `AZURE_STORAGE_CONNECTION_STRING` or (`AZURE_STORAGE_ACCOUNT_URL` + `AZURE_STORAGE_SAS_TOKEN`), `HTTPS_PROXY`, `HTTP_PROXY`, `NO_PROXY`, `AZURE_CA_BUNDLE`, `DAGSTER_HOME`.

---

### Component 2: Star-Schema Parquet Design (Power BI Optimized)

#### [NEW] `src/netezza_dq/schemas.py`
All 6 tables are **flat** (zero nested structs/lists/maps), strongly typed with explicit `pyarrow.Schema`, Snappy-compressed, with **naive UTC `timestamp[us]`** plus a `date32` `run_date` column for clean Power BI relationships and incremental refresh. Every table is written even when it has 0 rows so Power BI folder-combine queries never break.

| Table | Granularity | Key Columns |
| --- | --- | --- |
| `dim_runs` | 1 row per run | `run_id`, `run_date`, `started_at_utc`, `ended_at_utc`, `duration_sec`, `environment`, `bundle_version`, `overall_status` (`success`/`warning`/`failed`), `views_discovered`, `views_profiled`, `views_succeeded`, `views_failed`, `checks_total`, `checks_failed`, `exit_code`, `error_summary` |
| `dim_assets` | 1 row per discovered view per run | `run_id`, `run_date`, `asset_key`, `database_name`, `schema_name`, `view_name`, `owner_name`, `column_count`, `schema_hash`, `schema_drift_status` (`unchanged`/`changed`/`new`/`removed`/`baseline_missing`), `added_columns`, `removed_columns`, `changed_type_columns`, `is_active` |
| `fact_table_metrics` | 1 row per profiled view per run | `run_id`, `run_date`, `profiled_at_utc`, `asset_key`, `schema_name`, `view_name`, `status` (`ok`/`timeout`/`error`), `duration_ms`, `row_count`, `column_count`, `freshness_column`, `freshness_max_ts`, `freshness_age_hours`, `duplicate_key_rows`, `where_filter_applied`, `error_type`, `error_message` |
| `fact_column_metrics` | 1 row per column per view per run | `run_id`, `run_date`, `asset_key`, `schema_name`, `view_name`, `column_order`, `column_name`, `data_type`, `type_category` (`numeric`/`string`/`temporal`/`boolean`/`other`), `nullable_flag`, `total_rows`, `null_count`, `null_pct`, `distinct_count`, `min_value`, `max_value`, `numeric_avg`, `numeric_stddev`, `empty_string_count`, `whitespace_only_count`, `zero_count`, `negative_count`, `top_n_eligible`, `top_n_skip_reason` |
| `fact_check_results` | 1 row per rule evaluation per run | `run_id`, `run_date`, `asset_key`, `schema_name`, `view_name`, `column_name` (nullable), `check_name`, `check_type` (`row_count_bounds`/`freshness_sla`/`duplicate_key`/`null_pct`/`schema_drift`/`custom_sql`), `severity` (`warn`/`error`), `passed` (`bool`), `observed_value`, `threshold_value`, `fail_count`, `details` |
| `fact_top_values` | 1 row per value bucket (guarded columns only) | `run_id`, `run_date`, `asset_key`, `schema_name`, `view_name`, `column_name`, `value_rank`, `value_text` (or `<suppressed>`), `value_count`, `value_pct`, `is_suppressed` (`bool`) |

**Storage layout (identical between local disk and Azure Blob):**
- `<base_prefix>/history/<table>/year=YYYY/month=MM/run_<YYYYMMDDTHHMMSSZ>_<short_run_id>.parquet` (immutable, written **first**)
- `<base_prefix>/latest/<table>.parquet` (overwritten **last** after all 6 history blobs succeed)

In Power BI:
- Current dashboard state → point at `<base_prefix>/latest/*.parquet`.
- Trend/history dashboard → point at `<base_prefix>/history/<table>/` and filter/combine by `run_date` (Power BI relates `dim_runs[run_id]` and `dim_assets[asset_key, run_id]` cleanly).

---

### Component 3: Top-N Privacy Guardrails

#### [NEW] `src/netezza_dq/privacy.py`
Default PII column-name denylist (case-insensitive regexes, extensible via `settings.yaml`, covering English, Danish, and Greenlandic banking terms):
- Identifiers: `cpr`, `ssn`, `tin`, `cvr`, `pnr`, `passport`, `pasnr`, `driver`, `customer.?id`, `kunde.?nr`, `kunde.?id`, `klient`, `client.?id`, `user.?id`, `employee`, `medarbejder`
- Contact & personal: `name`, `navn`, `fornavn`, `efternavn`, `ateq`, `email`, `e.?mail`, `mail`, `phone`, `telefon`, `tlf`, `mobil`, `addr`, `adresse`, `address`, `street`, `vej`, `zip`, `postnr`, `birth`, `fodsel`, `foedsel`, `dob`
- Financial & sensitive: `account`, `konto`, `iban`, `bic`, `swift`, `reg.?nr`, `card`, `kort`, `pan`, `cvv`, `pin`, `secret`, `password`, `token`, `salary`, `loen`, `løn`

Decision rules for each column:
1. If YAML sets `include_top_n: false` → skip (`top_n_skip_reason = "yaml_disabled"`).
2. If YAML sets `include_top_n: true` → allow (explicit human opt-in overrides regex only).
3. Else if column name matches any denylist regex → skip (`top_n_skip_reason = "pii_pattern"`).
4. Else if `distinct_count is None` or `distinct_count == 0` → skip (`top_n_skip_reason = "no_non_null_values"`).
5. Else if `distinct_count > max_distinct` (default `25`) → skip (`top_n_skip_reason = "high_cardinality"`).
6. For eligible columns, query top `top_k` (default `10`) values ordered by `COUNT(*) DESC`. Every bucket with `count < min_count_k_anonymity` (default `10`) is summed into a single `<suppressed>` row (`is_suppressed = True`). Values are truncated to 255 characters.

---

### Component 4: SQL Dialects, Discovery & Safe Query Generation

#### [NEW] `src/netezza_dq/sql/quoting.py`
- `quote_ident(name, dialect)` validates identifiers are non-empty and free of NUL characters, escaping embedded `"` as `""`.
- `validate_custom_sql(sql)` rejects multi-statement (`;`) and mutating DDL/DML keywords (`INSERT`, `UPDATE`, `DELETE`, `DROP`, `ALTER`, `CREATE`, `TRUNCATE`, `GRANT`, `REVOKE`, `EXEC`) before execution; requires `SELECT` or `WITH` start.

#### [NEW] `src/netezza_dq/sql/dialect.py` & `netezza.py` & `duckdb_dialect.py`
- **Dynamic `_V_RELATION_COLUMN` probe** (in `netezza.py`):
  1. Executes `SELECT * FROM _V_RELATION_COLUMN WHERE 1=0`.
  2. Inspects `cursor.description` (lowercased) to map:
     - schema/owner: `schema` → else `owner`
     - view name: `name` → else `objectname`
     - relation type: `type` → else `objecttype`
     - column name: `attname`
     - column ordinal: `attnum`
     - type string: `format_type` → else joins `_V_DATATYPE` / falls back to `atttypid`
     - not-null flag: `attnotnull` (optional)
  3. Filters `UPPER(type_col) = 'VIEW'` and excludes system views (`_V_%`, `_T_%`, `_VT_%`).
- **Pushdown SQL batching** (in `dialect.py`):
  - Query 1 per view: `COUNT(*)` (+ optional `WHERE <filter>`).
  - Query 2..K per view (batched `columns_per_batch=25` to protect Netezza SQL parser & SPU memory): per-column `null_count`, `MIN`/`MAX` (cast safely for temporal/numeric/string, avoiding huge/LOB types), `numeric_avg`/`numeric_stddev` (`CAST(col AS DOUBLE)`), `empty_string_count`, `whitespace_only_count`, `zero_count`, `negative_count`.
  - Distinct counts: run in smaller batches (e.g., 5–10 columns per query) because `COUNT(DISTINCT ...)` is memory-intensive on Netezza SPUs!
  - Rule queries: duplicate key count (`SELECT COUNT(*) FROM (SELECT k1, k2 FROM v WHERE ... GROUP BY k1, k2 HAVING COUNT(*) > 1) d`), freshness max timestamp, custom SQL assertion returning single integer `fail_count`.
  - Top-N query (only for eligible columns): `SELECT CAST(col AS VARCHAR(255)) AS val, COUNT(*) AS cnt FROM v WHERE col IS NOT NULL ... GROUP BY 1 ORDER BY cnt DESC LIMIT <top_k>` (plus total non-null count already known from batch 1 to compute `value_pct`).

#### [NEW] `src/netezza_dq/warehouse/netezza_odbc.py` & `duckdb_mock.py`
- `NetezzaOdbcResource(dg.ConfigurableResource)`:
  - Builds connection string from DSN or driver/server/port/database + user/password (never logs `PWD`).
  - Opens a **dedicated connection per worker thread** inside `ThreadPoolExecutor` (`autocommit=True` for read-only metadata/queries, `timeout=connect_timeout_sec`).
  - Sets `conn.timeout = query_timeout_sec` on cursor execution (catches ODBC query timeout cleanly and classifies as `status="timeout"`).
- `DuckDbMockResource(dg.ConfigurableResource)` (dev/test only, lazy `import duckdb`):
  - Seeds realistic synthetic banking views (e.g., `CORE.V_ACCOUNTS`, `CORE.V_TRANSACTIONS`, `REF.V_CURRENCIES`, `REF.V_BRANCHES`, plus an intentionally broken view to test `continue-on-error`, a low-cardinality non-PII status column for Top-N, a small-bucket column to verify `<suppressed>`, and a `CPR`/`NAVN` column to verify PII blocking).

---

### Component 5: IO Managers (Local & Azure Blob)

#### [NEW] `src/netezza_dq/io_managers/`
- `BaseParquetIOManager(dg.ConfigurableIOManager)`:
  - Validates/casts every `pa.Table` against `schemas.PYARROW_SCHEMAS[table_name]`.
  - Enforces **history-first, latest-last** write ordering.
  - Exposes `load_latest_baseline(table_name) -> pa.Table | None` so `drift.py` can compare current columns against the previous run's `fact_column_metrics` / `dim_assets` cleanly (returns `None` on first run → `baseline_missing`).
- `LocalParquetIOManager`:
  - Writes via temp file + `os.replace()` for atomic local replacement.
- `AzureBlobParquetIOManager`:
  - Uses `azure.storage.blob.BlobServiceClient` directly (no heavy `dagster-azure` dependency bloat).
  - Supports either `connection_string` or `account_url` + `sas_token`.
  - Passes normalized `proxies` dict and `connection_verify` (CA PEM path or `True`) from `network.py`.
  - Retries transient HTTP 429/5xx/network hiccups with exponential backoff via Azure SDK `RetryPolicy`.
  - Supports `base_prefix` override (so laptop smoke tests safely write under `test/` without touching prod `dq/`).

---

### Component 6: Engine, Dagster `AssetSpec` Graph & CLI

#### [NEW] `src/netezza_dq/engine/discover.py`, `drift.py`, `profiler.py`, `assembler.py`
- `discover.py`: Queries `_V_RELATION_COLUMN`, applies schema/view allowlist & denylist, computes deterministic `schema_hash` (SHA-256 of ordered `(column_name, data_type, nullable)` tuples), writes `discovered_views.json` atomically.
- `drift.py`: Compares current manifest views/columns against previous baseline (`latest/dim_assets.parquet` + `latest/fact_column_metrics.parquet`, with local state cache fallback), classifying each view as `unchanged` / `changed` / `new` / `removed` / `baseline_missing` with exact column diffs.
- `profiler.py`: Runs `ThreadPoolExecutor(max_workers=settings.execution.max_workers)`. Each view is isolated in `try/except`: timeouts and ODBC errors record `status="timeout"|"error"` with redacted `error_message` without aborting remaining views. Applies `DqRunConfig` filters (`view_filter`, `schema_filter`) for fast laptop tests.
- `assembler.py`: Builds all 6 canonical `pa.Table` objects (guaranteed schema match, sorted deterministically).

#### [NEW] `src/netezza_dq/dagster_app/assets.py`, `jobs.py`, `definitions.py`
- Reads `discovered_views.json` at `Definitions` load time (**zero DB calls at import time**; falls back to empty list if missing, or bundled synthetic manifest in `dev` mode).
- Creates one external **`dg.AssetSpec`** per discovered Netezza view:
  ```python
  dg.AssetSpec(
      key=dg.AssetKey(["netezza", view.schema_name.lower(), view.view_name.lower()]),
      group_name=f"netezza_{view.schema_name.lower()}",
      description=f"External Netezza view {view.database_name}.{view.schema_name}.{view.view_name}",
      metadata={
          "database": view.database_name,
          "schema": view.schema_name,
          "view": view.view_name,
          "column_count": len(view.columns),
          "schema_hash": view.schema_hash,
      },
      kinds={"netezza", "view"},
  )
  ```
- Creates one batched **`@dg.multi_asset`** depending on all external view specs, with 6 `AssetOut`s (`dim_runs`, `dim_assets`, `fact_table_metrics`, `fact_column_metrics`, `fact_check_results`, `fact_top_values`) bound to `io_manager_key="parquet_io_manager"`.
- `definitions.py` exposes `build_definitions(env, settings_path, rules_path, manifest_path)` wiring:
  - `dev` → `DuckDbMockResource` + `LocalParquetIOManager`
  - `test` → `NetezzaOdbcResource` + `LocalParquetIOManager`
  - `prod` → `NetezzaOdbcResource` + `AzureBlobParquetIOManager`

#### [NEW] `src/netezza_dq/cli.py`, `preflight.py`, `maintenance.py`
Subcommands invoked via `python.exe -m netezza_dq.cli`:
- `discover [--schemas S1,S2] [--views V1,V2]` — refreshes `discovered_views.json` from Netezza (or DuckDB in `dev`).
- `run [--env dev|test|prod] [--schemas ...] [--views ...] [--dry-run]` — runs `dq_profile_job.execute_in_process(...)` using persistent local `DAGSTER_HOME`. Writes exit code:
  - `0`: all profiled views succeeded and all error-severity checks passed
  - `2`: at least one view query failed/timed out OR at least one error-severity DQ check failed (warning-only keeps `0`)
  - `1`: fatal crash (config error, unreachable Azure upload, unreadable manifest)
- `smoke-azure [--prefix test/smoke]` — uploads, reads back, verifies checksum, and deletes a tiny synthetic Parquet blob through the configured proxy/CA/auth.
- `preflight [--env test|prod]` — checks Python version & 64-bit pointer size, imports `pyodbc`/`pyarrow`/`dagster`/`azure.storage.blob`, lists installed 64-bit ODBC drivers, checks proxy `%40` parsing & redaction, checks DNS/TCP connectivity to Azure host (or proxy), checks TLS handshake with optional `AZURE_CA_BUNDLE`, tests `SELECT 1` on Netezza if configured.
- `prune [--days 30]` — deletes Dagster SQLite runs/event records and log files older than `retention.dagster_home_days` (runs automatically at the end of `run`).

---

### Component 7: Self-Contained Windows Build, Deploy & Task Scheduler Scripts

#### [NEW] `scripts/build-bundle.ps1` (run on Windows 11 laptop)
1. Reads project version from `src/netezza_dq/__init__.py`.
2. Downloads/installs Astral portable **Python 3.12 x64** (`python-build-standalone`) into `build/<ver>/python` via `uv python install 3.12 --install-dir build/_py` and copies the standalone runtime.
3. Runs `uv export --frozen --no-dev --no-editable -o build/requirements-lock.txt` and installs wheels directly into `build/<ver>/python` via `uv pip install --python build/<ver>/python/python.exe --no-compile -r build/requirements-lock.txt` (then installs our built wheel with `--no-deps`). **No `venv`, no `pyvenv.cfg`, no absolute paths.**
4. Copies `config/*.example.yaml`, `config/*.env.example`, `scripts/deploy.ps1`, `scripts/preflight.ps1`, `scripts/run.ps1`, `scripts/register-task.ps1`, and `manifest` schema metadata into `build/<ver>/`.
5. **Relocatability self-test**: moves `build/<ver>` to a random temp directory, runs `python.exe -m netezza_dq.cli --help` + imports `pyodbc`, `pyarrow`, `dagster`, `azure.storage.blob` to prove zero laptop-path leaks.
6. Produces `dist/netezza-dq-<ver>.zip` + `dist/netezza-dq-<ver>.zip.sha256` ready to copy to the network share.

#### [NEW] `scripts/deploy.ps1` (run on Windows Server, no admin rights)
Target layout on local server disk (e.g. `D:\apps\netezza-dq` or `%LOCALAPPDATA%\netezza-dq`):
```text
<local_root>/
├── config/          # PERSISTENT (never overwritten on upgrade!): settings.yaml, rules.yaml, prod.env, ca-bundle.pem
├── state/           # PERSISTENT: discovered_views.json, baseline cache, logs/, dagster_home/
├── releases/
│   ├── 0.1.0/       # previous release (kept for rollback)
│   └── 0.2.0/       # active release
└── current -> releases/0.2.0  # junction (user-writable, no admin needed via mklink /J or New-Item Junction)
```
- Verifies `.zip.sha256` checksum before unpacking from the network share.
- Extracts to `releases/<ver>/`, runs `preflight.ps1` against the new release (aborting before switching `current` if imports/ODBC fail!).
- Swaps `current` junction atomically (preserving previous version); supports `-Rollback` flag to flip back in seconds.
- Prunes old releases beyond `KeepReleases` (default `3`).

#### [NEW] `scripts/run.ps1` & `scripts/register-task.ps1`
- `run.ps1`: sets `DAGSTER_HOME=<local_root>\state\dagster_home`, `PYTHONNOUSERSITE=1`, `PYTHONDONTWRITEBYTECODE=1`, redirects stdout/stderr to rotating timestamped log in `<local_root>\state\logs\`, executes `discover` then `run --env prod`, runs `prune`, propagates exact exit code (`0` / `2` / `1`) back to Windows Task Scheduler.
- `register-task.ps1`: registers a user-level Scheduled Task (no admin rights required) running `powershell.exe -NoProfile -ExecutionPolicy Bypass -File <local_root>\current\scripts\run.ps1` at the chosen daily schedule.

---

## Verification Plan

### Automated Tests (Offline — Cloud Dev Environment)

Once approved and implemented on a new feature branch, run:

```bash
uv sync --extra dev
uv run ruff check src tests
uv run ruff format --check src tests
uv run pytest -v
```

Coverage verified offline:
1. **`test_config_and_network.py`**: `%40` encoding of single/multiple `@` in proxy URLs (with and without password), secret redaction across Netezza/Azure/proxy strings, CA bundle validation rejecting invalid paths.
2. **`test_privacy.py`**: EN/DA/GL PII column patterns blocked automatically; YAML `include_top_n` overrides; k-anonymity floor collapsing buckets `< 10` into `<suppressed>` with exact `value_pct` sums.
3. **`test_quoting_and_netezza_sql.py`**: Identifier escaping (`"` → `""`), DDL/DML/multi-statement custom SQL rejection, snapshot checks of exact generated Netezza 7.x SQL (`_V_RELATION_COLUMN`, column batching, `CAST(... AS DOUBLE)`, `LIMIT`).
4. **`test_discover_and_drift.py`**: Simulated `_V_RELATION_COLUMN` column layouts (NPS 7.0 single-schema `OWNER`/`OBJECTNAME`/`OBJECTTYPE` vs multi-schema `SCHEMA`/`NAME`/`TYPE`), allow/deny regex filtering, `new`/`changed`/`removed`/`unchanged`/`baseline_missing` diffs.
5. **`test_profiler_duckdb.py`**: Full profiling over synthetic DuckDB banking views verifying exact row counts, nulls, distinct counts, numeric stats, empty/whitespace, zero/negative, duplicate keys, freshness SLA, custom SQL checks, Top-N suppression, and isolated continue-on-error on a broken view.
6. **`test_schemas_and_io.py`**: Strict `pa.Schema` equality across all 6 tables (including 0-row tables), naive UTC timestamps + `date32` `run_date`, atomic local writes, history-first/latest-last call ordering against a mocked `BlobServiceClient` verifying `proxies` and `connection_verify` pass-through.
7. **`test_dagster_definitions.py`**: `Definitions` load offline with zero DB calls, external `AssetSpec` count & lineage edges, `execute_in_process` materializing all 6 Parquet tables, exit code `0` vs `2` vs `1`.
8. **`test_maintenance.py`**: `DAGSTER_HOME` pruning removes records older than retention threshold while preserving recent ones; log rotation keeps newest `N` files.

### Manual Verification (Your Test Laptop & Production Server)

#### 1. Windows 11 Work Laptop (Test)
1. Clone repo, install `uv`, run `uv sync --extra dev && uv run pytest`.
2. Copy `config/test.env.example` → `config/local/test.env` and fill in Netezza credentials (plus optional Azure SAS/connection string & proxy for smoke test).
3. Run `.\scripts\preflight.ps1 -Env test` to verify 64-bit Netezza ODBC driver name, `_V_RELATION_COLUMN` exact column mapping, and Netezza `SELECT 1`.
4. Run `discover` then targeted `run --env test --schemas <S> --views <V1,V2>` writing local Parquet files.
5. Open generated local Parquet files in **Power BI Desktop** (verify flat columns, date/timestamp handling, relationships on `run_id` and `asset_key`, zero errors on 0-row tables).
6. Run `smoke-azure --prefix test/smoke` to validate proxy `%40` encoding, TLS/CA cert chain, and Azure upload/download/delete.
7. Optional: start `dagster-webserver` locally on the laptop to inspect the external `AssetSpec` lineage graph visually.
8. Run `.\scripts\build-bundle.ps1`, copy `dist/netezza-dq-<ver>.zip` + `.sha256` to the network share.

#### 2. Windows Server (Production)
1. Copy release zip + checksum from network share using `.\scripts\deploy.ps1 -Source <share_path>\netezza-dq-<ver>.zip -Target <local_root>`.
2. Populate persistent `<local_root>\config\prod.env`, `settings.yaml`, `rules.yaml` (and `ca-bundle.pem` if Fortinet TLS inspection requires it).
3. Run `<local_root>\current\scripts\preflight.ps1 -Env prod` — verify 64-bit ODBC, DLL imports, Netezza connectivity, proxy/TLS chain, and Azure connectivity.
4. Run `smoke-azure --prefix test/smoke` once from the server to confirm end-to-end Azure Blob write/read through the server's network path.
5. Trigger `<local_root>\current\scripts\run.ps1` once manually; verify exit code, rotating log output, Azure Blob `history/` and `latest/` Parquet files, and RAM usage during execution on 16 GB.
6. Register the scheduled task with `.\scripts\register-task.ps1`, trigger it once from Task Scheduler, and connect Power BI Desktop to the production Azure Blob `latest/` and `history/` folders.
