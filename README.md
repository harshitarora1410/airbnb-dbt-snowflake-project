# Airbnb AWS S3 -> Snowflake & dbt Pipeline

An end-to-end data engineering project that ingests Airbnb datasets (`hosts`, `listings`, and `bookings`) from AWS S3 into Snowflake and transforms them using **dbt Core** (`dbt-snowflake`) following a **Medallion Architecture** (Bronze, Silver, and Gold / One Big Table).

---

## Architecture Overview

```text
AWS S3 (CSV files)
   │  COPY INTO
   ▼
Snowflake Raw Staging (AIRBNB.AIRBNB_SNOW_SCHEMA)
   ├── HOSTS
   ├── LISTINGS
   └── BOOKINGS
   │
   ▼  dbt transformations (aws_dbt_snowflake_project)
   ├── Bronze (incremental tables, +schema: bronze)
   │     ├── bronze_hosts
   │     ├── bronze_listings
   │     └── bronze_bookings
   ├── Silver (incremental tables with unique_key merges & macros, +schema: silver)
   │     ├── silver_hosts
   │     ├── silver_listings
   │     └── silver_bookings
   └── Gold (analytics-ready One Big Table, +schema: gold)
         └── obt
```

---

## Repository Structure

```text
DBT_snowflake/
├── .python-version                        # Python 3.12
├── pyproject.toml                         # Project metadata & dependencies (dbt-core, dbt-snowflake)
├── uv.lock                                # Locked dependency versions for uv
└── aws_dbt_snowflake_project/             # dbt project root
    ├── dbt_project.yml                    # dbt config & model schema materializations
    ├── automation/
    │   ├── snowflake_utils.py             # Reusable dbt profile / Snowflake connection helper
    │   ├── pipeline.py                    # Python runner for CDC capture + gated dbt commands
    │   └── ingestion/metadata_ingestion.py # Metadata-driven ingestion config reader
    ├── macros/
    │   ├── cdc_helpers.sql                # CDC row hash, watermark filter, deduplication helpers
    │   ├── multiply.sql                   # Multiplies two columns with rounding
    │   └── tag.sql                        # Categorizes price_per_night (low / medium / high)
    ├── models/
    │   ├── sources/sources.yml            # CDC Snowflake source definitions (AIRBNB.AIRBNB_SNOW_SCHEMA)
    │   ├── bronze/                        # Incremental raw-copy models
    │   ├── silver/                        # Cleaned & enriched incremental models
    │   └── gold/obt.sql                   # Joined One Big Table (bookings + listings + hosts)
    ├── seeds/
    ├── snapshots/
    └── tests/
```

> **Note:** `aws_dbt_snowflake_project/profiles.yml` and `snowflake resources/*.sql` are excluded from version control via `.gitignore` so credentials are never pushed to GitHub. Follow the setup steps below to create them locally.

---

## Prerequisites

- **Python**: `>=3.11, <3.13` (recommended: `3.12`, as specified in `.python-version`)
- **Package Manager**: [`uv`](https://docs.astral.sh/uv/) (recommended) or `pip`
- **Snowflake Account**: With privileges to create databases, schemas, tables, file formats, and stages (e.g., `ACCOUNTADMIN` or an equivalent role) and an active warehouse (e.g., `COMPUTE_WH`)
- **AWS S3** *(optional, if loading CSVs from S3)*: An S3 bucket containing `hosts.csv`, `listings.csv`, and `bookings.csv` and IAM credentials or a storage integration with read access

---

## 1. Installation

Clone the repository and install the Python dependencies:

```bash
git clone <your-repo-url>
cd DBT_snowflake
```

### Using `uv` (Recommended)

```bash
# Install uv if you don't have it yet
# Windows (PowerShell): irm https://astral.sh/uv/install.ps1 | iex
# macOS/Linux:          curl -LsSf https://astral.sh/uv/install.sh | sh

# Create .venv and install exact locked dependencies
uv sync
```

Activate the virtual environment:

- **Windows (PowerShell):**
  ```powershell
  .\.venv\Scripts\Activate.ps1
  ```
- **macOS / Linux:**
  ```bash
  source .venv/bin/activate
  ```

### Using `pip`

```bash
python -m venv .venv
# Activate the virtual environment, then install dependencies:
pip install "dbt-core>=1.12.7" "dbt-snowflake>=1.12.5"
```

---

## 2. Snowflake Database & Source Table Setup

Create the database, schema, and raw source tables in Snowflake that `aws_dbt_snowflake_project/models/sources/sources.yml` expects (`AIRBNB.AIRBNB_SNOW_SCHEMA`):

```sql
CREATE DATABASE IF NOT EXISTS AIRBNB;
CREATE SCHEMA IF NOT EXISTS AIRBNB.AIRBNB_SNOW_SCHEMA;

USE DATABASE AIRBNB;
USE SCHEMA AIRBNB_SNOW_SCHEMA;

CREATE OR REPLACE TABLE HOSTS (
    host_id NUMBER,
    host_name STRING,
    host_since DATE,
    is_superhost BOOLEAN,
    response_rate NUMBER,
    created_at TIMESTAMP,
    PRIMARY KEY (host_id)
);

CREATE OR REPLACE TABLE LISTINGS (
    listing_id NUMBER,
    host_id NUMBER,
    property_type STRING,
    room_type STRING,
    city STRING,
    country STRING,
    accommodates NUMBER,
    bedrooms NUMBER,
    bathrooms NUMBER,
    price_per_night NUMBER,
    created_at TIMESTAMP,
    PRIMARY KEY (listing_id)
);

CREATE OR REPLACE TABLE BOOKINGS (
    booking_id STRING,
    listing_id NUMBER,
    booking_date TIMESTAMP,
    nights_booked NUMBER,
    booking_amount NUMBER,
    cleaning_fee NUMBER,
    service_fee NUMBER,
    booking_status STRING,
    created_at TIMESTAMP,
    PRIMARY KEY (booking_id)
);
```

### Load Data from AWS S3 into Snowflake

Create a CSV file format and external stage pointing to your S3 bucket, then load each table with `COPY INTO`:

```sql
CREATE FILE FORMAT IF NOT EXISTS csv_format
  TYPE = 'CSV'
  FIELD_DELIMITER = ','
  SKIP_HEADER = 1
  ERROR_ON_COLUMN_COUNT_MISMATCH = FALSE;

CREATE OR REPLACE STAGE snowstage
  FILE_FORMAT = csv_format
  URL = 's3://<your-s3-bucket>/source/';

COPY INTO HOSTS
  FROM @snowstage
  FILES = ('hosts.csv')
  CREDENTIALS = (aws_key_id = '<your_aws_access_key_id>', aws_secret_key = '<your_aws_secret_access_key>');

COPY INTO LISTINGS
  FROM @snowstage
  FILES = ('listings.csv')
  CREDENTIALS = (aws_key_id = '<your_aws_access_key_id>', aws_secret_key = '<your_aws_secret_access_key>');

COPY INTO BOOKINGS
  FROM @snowstage
  FILES = ('bookings.csv')
  CREDENTIALS = (aws_key_id = '<your_aws_access_key_id>', aws_secret_key = '<your_aws_secret_access_key>');
```

---

## 3. Configure dbt Profile

`dbt_project.yml` uses the profile name `aws_dbt_snowflake_project`. Create `aws_dbt_snowflake_project/profiles.yml` (or place it in `~/.dbt/profiles.yml`) with your Snowflake credentials:

```yaml
aws_dbt_snowflake_project:
  target: dev
  outputs:
    dev:
      type: snowflake
      account: <your_snowflake_account>     # e.g. xy12345.us-east-1 or ORG-ACCOUNT
      user: <your_snowflake_user>
      password: <your_snowflake_password>
      role: ACCOUNTADMIN
      warehouse: COMPUTE_WH
      database: AIRBNB
      schema: AIRBNB_SNOW_SCHEMA
      threads: 1
```

> **Security Warning:** Never commit `profiles.yml` containing real passwords or keys to Git. `aws_dbt_snowflake_project/.gitignore` already ignores `profiles.yml`.

## Prerequisites & Expected Structure

- Install dependencies first (`uv sync` recommended). The launcher does not create or modify virtual environments.
- Expected layout:
  - `run_pipeline.bat` (repo root)
  - `.venv\Scripts\python.exe` (or `venv`/`.env`)
  - `aws_dbt_snowflake_project\dbt_project.yml`
  - `aws_dbt_snowflake_project\profiles.yml` (local, gitignored)
  - `aws_dbt_snowflake_project\automation\pipeline.py`

## Troubleshooting

- **Missing virtual environment / Python**: create it with `uv sync` (or ensure `.venv`, `venv`, or `.env` exists).
- **dbt not installed**: run `uv sync` in the repo root using the project environment.
- **Missing profiles.yml**: create `aws_dbt_snowflake_project\profiles.yml` locally (see section 3); it is intentionally gitignored.
- **Snowflake auth/connection errors**: verify account/user/role/warehouse/database/schema in `profiles.yml` and network/access; rerun `run_pipeline.bat` and inspect the kept-open terminal output. Secrets are not printed by the pipeline.

---

## 4. Run the Pipeline

### Option A: Single-Click Launcher (Windows)

Double-click `run_pipeline.bat` from the repository root in Windows Explorer.

The launcher:
- resolves the project root from its own location
- uses `.venv\Scripts\python.exe` (or `venv`/`.env` if present) directly (no manual activation)
- verifies Python/dbt/dbt_project.yml before running
- runs `aws_dbt_snowflake_project\automation\pipeline.py`
- keeps the terminal open and returns a non-zero exit code on failure

You can also run it from a terminal:

```powershell
.\run_pipeline.bat
# optional:
.\run_pipeline.bat --skip-cdc-capture
.\run_pipeline.bat --skip-reconciliation
.\run_pipeline.bat --target dev
```

### Option B: Run the Pipeline Script Directly

From the repository root (no `cd` into the dbt project required):

```bash
.venv\Scripts\python.exe aws_dbt_snowflake_project\automation\pipeline.py
```

`automation/pipeline.py` resolves the dbt project root dynamically, loads Snowflake credentials via `automation/snowflake_utils.py` (`DBT_PROFILES_DIR`, project `profiles.yml`, or `~/.dbt/profiles.yml` with password or key-pair auth), writes timestamped logs to `logs/pipeline_<UTC_TIMESTAMP>.log`, and runs:

1. **Snowflake CDC capture** (fail-closed — downstream dbt does not run if CDC fails):
   - Checks `SYSTEM$STREAM_HAS_DATA` for `HOSTS_STREAM`, `LISTINGS_STREAM`, and `BOOKINGS_STREAM`.
   - Captures before counts from `HOSTS_CDC`, `LISTINGS_CDC`, and `BOOKINGS_CDC`.
   - Calls `CALL AIRBNB.AIRBNB_SNOW_SCHEMA.SP_CAPTURE_AIRBNB_CDC()` only when pending changes exist.
   - Captures after counts, logs deltas, and re-checks `SYSTEM$STREAM_HAS_DATA`.
2. **Gated dbt transformations** (no `--full-refresh`):
   - `dbt debug`
   - `dbt compile`
   - `dbt run --select bronze`
   - `dbt run --select silver`
   - `dbt test --select silver`
   - `dbt run --select gold`
   - `dbt test --select gold`
   - `dbt test --select obt`
3. **Final OBT reconciliation** (read-only):
   - Logs total/active/deleted row counts across raw, `*_CDC`, Bronze, Silver, and Gold OBT.
   - Fails if duplicate primary keys exist in any Bronze, Silver, or Gold OBT model.

If CDC capture succeeds and a downstream dbt stage fails, durable `*_CDC` records remain intact so rerunning `pipeline.py` (or `--skip-cdc-capture`) retries safely without losing CDC events.

### Option C: Run dbt Commands Manually

```bash
cd aws_dbt_snowflake_project
dbt debug
dbt compile
dbt run
dbt test
```

---

## 5. Data Models Summary

| Layer | Model | Materialization | Description |
| :--- | :--- | :--- | :--- |
| **Bronze** | `bronze_hosts`, `bronze_listings`, `bronze_bookings` | Incremental (`created_at`) | Ingests new records from `AIRBNB.AIRBNB_SNOW_SCHEMA` into `<target_schema>_bronze`. |
| **Silver** | `silver_hosts` | Incremental (`unique_key: host_id`) | Formats `host_name` and categorizes `response_rate` into `host_responce_rate_review`. |
| **Silver** | `silver_listings` | Incremental (`unique_key: listing_id`) | Standardizes listing attributes and tags `price_per_night` (`low`, `medium`, `high`) via `tag` macro. |
| **Silver** | `silver_bookings` | Incremental (`unique_key: booking_id`) | Computes `total_amount` (`nights_booked * booking_amount`) via `multiply` macro. |
| **Gold** | `obt` | Table | Left-joins `silver_bookings`, `silver_listings`, and `silver_hosts` into a single analytics table in `<target_schema>_gold`. |

---

## 6. GitHub Actions CI/CD

Two independent workflows live under `.github/workflows/`:

| Workflow | File | Triggers | Purpose |
| :--- | :--- | :--- | :--- |
| **CI Validation** | `.github/workflows/ci.yml` | `push` / `pull_request` to `main`, `workflow_dispatch` | Validates Python syntax, runs `pytest`, parses dbt with an isolated dummy profile (no secrets), validates selectors & YAML syntax. Never touches live Snowflake. |
| **Airbnb Data Pipeline** | `.github/workflows/data_pipeline.yml` | `workflow_dispatch` (manual; `schedule` & `repository_dispatch` stubs disabled by default) | Runs all 19 visible stages on `ubuntu-latest` via `pipeline.py --stage <name>`, writes `GITHUB_STEP_SUMMARY`, cleans up temp creds, and uploads sanitized logs/artifacts. |

### Required GitHub Secrets & Variables

Configure these in **Repository → Settings → Secrets and variables → Actions**:

**Secrets (sensitive):**
- `SNOWFLAKE_ACCOUNT` — Snowflake account identifier (e.g., `ORG-ACCOUNT` or `xy12345.us-east-1`).
- `SNOWFLAKE_USER` — Dedicated service user (recommended over a personal login).
- `SNOWFLAKE_PRIVATE_KEY` — PEM-encoded PKCS#8 RSA private key contents.
- `SNOWFLAKE_PRIVATE_KEY_PASSPHRASE` *(optional)* — Passphrase if the private key is encrypted.

**Variables (non-sensitive):**
- `SNOWFLAKE_DATABASE` — e.g., `AIRBNB`
- `SNOWFLAKE_SCHEMA` — e.g., `AIRBNB_SNOW_SCHEMA`
- `SNOWFLAKE_WAREHOUSE` — e.g., `COMPUTE_WH`
- `SNOWFLAKE_ROLE` — Least-privilege execution role (recommended: `AIRBNB_PIPELINE_ROLE` instead of `ACCOUNTADMIN`).
- `DBT_TARGET` — e.g., `dev`

See `aws_dbt_snowflake_project/profiles.yml.example` for the matching local RSA key-pair template.

### Running the Remote Pipeline Manually

1. Open **Actions → Airbnb Data Pipeline → Run workflow**.
2. Optional inputs:
   - `target`: dbt target name (default: `dev`).
   - `skip_cdc_capture`: set `true` when retrying downstream dbt after CDC capture already succeeded.
   - `expected_file`: optional Snowpipe file name to verify via `INFORMATION_SCHEMA.COPY_HISTORY` before CDC.

### Concurrency & Known Operational Notes

- **Concurrency:** `data_pipeline.yml` sets `concurrency: { group: airbnb-data-pipeline, cancel-in-progress: false }` to prevent overlapping GitHub Actions runs. Note that this does **not** lock against simultaneous local runs (`run_pipeline.bat` / `run_pipeline.sh`). For cross-environment protection, avoid running locally while a remote workflow is active (or introduce a shared Snowflake advisory lock table in a future change).
- **Least-privilege Snowflake access:** Create a dedicated service user with RSA key-pair auth and grant only required privileges (usage on warehouse/database/schemas, read on streams & raw tables, execute on `SP_CAPTURE_AIRBNB_CDC`, read/write on `*_CDC`, Bronze, Silver, and Gold schemas) rather than `ACCOUNTADMIN`.
- **Current `HOSTS` / `LISTINGS` state:** `raw_hosts` (`200`) and `raw_listings` (`500`) exist in raw tables, while `HOSTS_CDC`/`BRONZE_HOSTS`/`SILVER_HOSTS` and `LISTINGS_CDC`/`BRONZE_LISTINGS`/`SILVER_LISTINGS` are currently empty (streams healthy, `stale=false`, 0 pending rows). This causes the expected `WARN=1` relationship warning during `dbt test --select silver` and is preserved without bypassing tests or running unapproved backfills.

### Future Event-Driven Integration

The workflow includes a commented-out `repository_dispatch` stub (`types: [snowpipe_file_loaded]`) for the future architecture:

```text
AWS S3 upload -> Snowpipe -> EventBridge -> AWS Lambda -> GitHub Actions (repository_dispatch)
  -> check-snowpipe (COPY_HISTORY) -> CDC -> Bronze -> Silver -> Gold OBT -> Reconciliation
```

Passing `client_payload.file_name` enables Stage 7 (`check-snowpipe`) to verify the expected file reached `LOADED` status before CDC capture runs.
