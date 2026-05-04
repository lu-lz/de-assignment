# Senior DE Assignment — Transactions Pipeline

Ingestion pipeline that fetches banking transactions from a Supabase REST API,
detects data-quality defects and duplicates, and lands the results in Delta
tables on Databricks.

## Stack

- **Python 3.12**
- **Databricks Free Edition**
- **dbt-databricks** for transformations

## Layout

```
.
├── ingestion/
│   ├── config.py                  # env configuration
│   ├── source.py                  # API + CSV transaction sources
│   ├── validation.py              # JSON-schema validation, extra rules, dedup
│   ├── databricks.py              # Delta DDL + MERGE + watermark helpers
│   ├── task1_ingest.py            # Task 1 entry point
│   ├── task2_export_daily_summary # Task 2 entry point
│   └── task3_incremental.py       # Task 3 entry point (watermark + lookback)
├── dbt_project/
│   ├── dbt_project.yml      # project config + per-layer materializations
│   ├── profiles.yml         # Databricks connection (env-driven)
│   ├── macros/
│   │   └── generate_schema_name.sql   # dev=personal sandbox, prod=+schema
│   └── models/
│       ├── staging/         # stg_transactions
│       └── marts/           # daily_account_summary
├── outputs/
│   ├── quarantine_sample.csv          # Task 1 output
│   ├── daily_summary_output.csv       # Task 2 output
│   ├── watermark_run1.json            # Task 3 output (first run)
│   └── watermark_run2.json            # Task 3 output (incremental run)
├── transactions.csv             # CSV fallback (provided)
├── transactions_schema.json     # JSON Schema (provided)
└── requirements.txt
```

## Setup

### 1. One-time Databricks setup

1. Sign up at [https://community.cloud.databricks.com](https://community.cloud.databricks.com).
2. In the workspace, open **SQL Warehouses** → start the default warehouse.
3. Click into the warehouse → **Connection details** tab. Copy:
  - Server hostname (e.g. `dbc-xxxxxxxx-yyyy.cloud.databricks.com`)
  - HTTP path (e.g. `/sql/1.0/warehouses/abc123def456`)
  - Top-right **Create a personal access tokens** → **API scope: sql**
   generate a personal access token

### 2. Local environment

```bash
python3.12 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

cp .env.example .env
# fill in DBX_HOST, DBX_HTTP_PATH, DBX_TOKEN, DBT_DEV_SCHEMA, SUPABASE_BASE_URL, SUPABASE_KEY
```

Then load the env vars into your shell

```bash
set -a; source .env; set +a
```

The default catalog raw schema is `workspace.raw`; override via `DBX_CATALOG` /
`DBX_SCHEMA` if you would like to land data in another place.

### 3. One-time schema setup for dbt

dbt's `dev` target writes to a personal sandbox schema (`DBT_DEV_SCHEMA`).
Pre-create it once in the Databricks SQL editor

```sql
CREATE SCHEMA IF NOT EXISTS workspace.dbt_xxx;   -- match DBT_DEV_SCHEMA
```

## Run

Sanity check: `bash -c 'echo $DBT_DEV_SCHEMA'` should print your schema
name. If it prints an empty line, the export didn't take.

### Task 1 — raw ingestion

```bash
# Default: fetch from the live Supabase API.
python -m ingestion.task1_ingest

# Offline fallback (skip the API; read transactions.csv instead).
python -m ingestion.task1_ingest --source csv

# Validate without writing to Databricks.
python -m ingestion.task1_ingest --dry-run --source csv
```

### Task 2 — dbt mart

```bash
# Enter dbt project
cd dbt_project

# Build stg_transactions (view) and daily_account_summary (table).
dbt run  --target=prod

# Run all schema + singular tests (19 in total).
dbt test --target=prod

# Exit dbt project
cd ..
# Pull the mart out to outputs/daily_summary_output.csv (deliverable).
python -m ingestion.task2_export_daily_summary
```

Note: if target is not specified, dbt run/test in default `dev` target that materialized tables into the schema specified by your  `$DBT_DEV_SCHEMA`.

### Task 3 — incremental ingestion with watermark

```bash
# First run: no watermark exists, ingest everything.
python -m ingestion.task3_incremental --output outputs/watermark_run1.json

# Second run: only fetches records on or after (watermark − lookback).
python -m ingestion.task3_incremental --output outputs/watermark_run2.json

# Tunable lookback window (default 24h):
python -m ingestion.task3_incremental --lookback-hours 6 --output outputs/watermark.json

# Validate without writing or advancing the watermark.
python -m ingestion.task3_incremental --source csv --dry-run
```

## Data quality handling

### Ingestion layers

Before ingest data to raw table, perform the following validation rules.


| Validation rule                                                                       | Validation package |
| ------------------------------------------------------------------------------------- | ------------------ |
| amount must be strictly greater than zero (> 0), not >= 0                             | jsonschema         |
| merchant_name must contain at least one non-whitespace character                      | jsonschema         |
| transaction_date must be a valid calendar date (e.g. Nov 31 does not exist)           | datetime           |
| transaction_date must use strict ISO 8601 format with T separator and Z suffix        | jsonschema         |
| All enum values (status, transaction_type, merchant_category) are case-sensitive      | jsonschema         |
| country_code must be an assigned ISO 3166-1 alpha-2 code - format alone is not enough | pycountry          |
| Duplicates share the same natural key across all fields except transaction_id         | hashlib            |


### Transformation layers

Created a few data tests in dbt to check if the values are expected.

## Watermark strategy (Task 3)

**Watermark store:** A single-row Delta table `raw.ingestion_watermark`
holds the max `transaction_date`.

**Edge cases:**

- **First run** (no watermark row): fetch everything. The table is auto-created idempotently; emptiness is the signal.
- **No new records past the watermark**: if the number of fetched rows are 0, the ingestion stops. 
- **Late arrival**: default 24h lookback window and can be modified by giving different values as an input. Some factors can impact the lookback window for example how the source system works.

## What I'd improve given more time

- **Deduplication:** What if the next batch has same value of the natural key? then the downstream transformation would not be accurate. I would fix it by adding deduplication transformation on natural key in table stg_transactions.
- **API ingestion:** In production I would review the ingestion strategy. If the amount of data is small and frequency is not high, directly insert into data warehouse if fine. From performance perspective, databricks is columnar storage and is designed for OLTP. copy/load operation from file storage is optimized for such data warehouses. I would store the API data to files and then load to data warehouse for both performance, reliability and tracebility perspectives. It can help in the case that data is fetched but insert failed in the middle. Then no need to fetch data from API again just need to reload from files.
- **sum amount across currencies in `daily_account_summary`:** 
`total_debit_amount`  `total_credit_amount` is not calculated correctly. I would fix it by joining a exchange rate table on currency and date to convert the amount to usd and then sum.
- **unit tests:** I would add unit tests for example the validation functions.
- **task3:** Currently Databricks SQL session is opened for the entire run including the API fetch which can be slow and the validation/dedup work. I would fix it by open sessions for fetching watermark and ingest data separately.

