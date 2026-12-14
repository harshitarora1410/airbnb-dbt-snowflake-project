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
├── src/dbt_snowflake/                     # Python package placeholder
└── aws_dbt_snowflake_project/             # dbt project root
    ├── dbt_project.yml                    # dbt config & model schema materializations
    ├── automation/
    │   └── pipeline.py                    # Python runner for dbt debug -> compile -> run
    ├── macros/
    │   ├── multiply.sql                   # Multiplies two columns with rounding
    │   ├── tag.sql                        # Categorizes price_per_night (low / medium / high)
    │   └── trimmer.sql                    # String trim & uppercase helper
    ├── models/
    │   ├── sources/sources.yml            # Raw Snowflake source definitions (AIRBNB.AIRBNB_SNOW_SCHEMA)
    │   ├── bronze/                        # Incremental raw-copy models
    │   ├── silver/                        # Cleaned & enriched incremental models
    │   └── gold/obt.sql                   # Joined One Big Table (bookings + listings + hosts)
    ├── analyses/                          # Ad-hoc Jinja/SQL exploration scripts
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

---

## 4. Run the Pipeline

### Option A: Automated Python Runner (Windows)

`aws_dbt_snowflake_project/automation/pipeline.py` runs `dbt debug`, `dbt compile`, and `dbt run` sequentially using `dbt.exe` inside your virtual environment:

```powershell
uv run python aws_dbt_snowflake_project/automation/pipeline.py
```

*(Note: `pipeline.py` looks for `dbt.exe` next to `sys.executable`. On macOS/Linux, use Option B or update `"dbt.exe"` to `"dbt"` in `pipeline.py`.)*

### Option B: Run dbt Commands Manually

Change into the dbt project directory and run dbt commands directly:

```bash
cd aws_dbt_snowflake_project

# 1. Verify Snowflake connection and profile configuration
dbt debug

# 2. Compile Jinja models and verify SQL generation
dbt compile

# 3. Build Bronze, Silver, and Gold models in Snowflake
dbt run

# 4. Run dbt tests (once tests are added under tests/ or schema YAML files)
dbt test
```

If using `uv` without manually activating `.venv`, prefix commands with `uv run`:

```bash
uv run --directory aws_dbt_snowflake_project dbt debug
uv run --directory aws_dbt_snowflake_project dbt run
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
