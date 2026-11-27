# Stage 4: Cloud Data Warehouse (Snowflake)

## Overview
This stage ingests the curated **Silver** (`/processed_logs`) and **Gold** (`/aggregated_logs`) Parquet datasets from Hadoop HDFS into **Snowflake** (`LOG_ANALYTICS_DB.RAW`). It utilizes an internal named stage (`@HDFS_PARQUET_STAGE`) and Snowflake's native `COPY INTO` bulk-loading mechanism with partition extraction (`event_date`) from HDFS directory paths.

---

## Architecture & Data Flow

```text
Hadoop HDFS (/processed_logs, /aggregated_logs)
       │
       ▼  (docker exec hdfs dfs -get & docker cp)
Local Temporary Staging (./tmp_hdfs_parquet)
       │
       ▼  (Snowflake PUT command)
Snowflake Internal Stage (@HDFS_PARQUET_STAGE)
       │
       ▼  (COPY INTO + Metadata Partition Extraction)
Snowflake RAW Layer (LOG_ANALYTICS_DB.RAW)
       ├── PROCESSED_LOGS   (500,000 rows — Silver Layer)
       └── AGGREGATED_LOGS  (36 rows      — Gold Layer)
```

---

## Warehouse Configuration

| Component | Identifier / Value | Notes |
| :--- | :--- | :--- |
| **Account Identifier** | `tu18973.eu-central-2.aws` | AWS Europe (Zurich) |
| **Virtual Warehouse** | `COMPUTE_WH` | Size: `X-Small`, `AUTO_SUSPEND = 60s`, `AUTO_RESUME = TRUE` |
| **Database** | `LOG_ANALYTICS_DB` | Central analytics warehouse |
| **Schemas** | `RAW`, `STAGING`, `MARTS` | `RAW` holds ingested data; `STAGING` & `MARTS` are managed by dbt |
| **File Format** | `PARQUET_FORMAT` | `TYPE = PARQUET`, `COMPRESSION = SNAPPY` |
| **Internal Stage** | `HDFS_PARQUET_STAGE` | Bound to `PARQUET_FORMAT` |
| **Service User** | `DATAFORGE_USER` | `TYPE = LEGACY_SERVICE` for automated Python & dbt pipelines |

---

## Target Schema Contract (`LOG_ANALYTICS_DB.RAW`)

### 1. `RAW.PROCESSED_LOGS` (Silver Layer)
Stores enriched, event-level application log records (`500,000` rows loaded).

| Column | Data Type | Description |
| :--- | :--- | :--- |
| `EVENT_TS` | `TIMESTAMP_NTZ` | Event timestamp in UTC |
| `EVENT_DATE` | `DATE` | Partition date extracted from Parquet/HDFS path |
| `EVENT_HOUR` | `NUMBER(2, 0)` | Hour of the event (`0`–`23`) |
| `SERVICE` | `VARCHAR(100)` | Microservice name (e.g., `web-app`, `orders-service`) |
| `ENDPOINT` | `VARCHAR(255)` | API route or endpoint path |
| `STATUS_CODE` | `NUMBER(4, 0)` | HTTP response status code |
| `STATUS_CLASS` | `VARCHAR(20)` | HTTP status group (`2xx`, `4xx`, `5xx`) |
| `IS_ERROR` | `BOOLEAN` | Flag indicating whether status code $\ge 400$ |
| `RESPONSE_TIME_MS` | `FLOAT` | Request latency in milliseconds |
| `LATENCY_TIER` | `VARCHAR(20)` | Categorized latency bucket (`fast`, `normal`, `slow`) |
| `ERROR_TYPE` | `VARCHAR(100)` | Error category if applicable |
| `PLATFORM` | `VARCHAR(100)` | Client platform or device info |
| `USER_ID` | `VARCHAR(100)` | Identifier of the requesting user |
| `LOADED_AT` | `TIMESTAMP_NTZ` | Warehouse ingestion timestamp (`CURRENT_TIMESTAMP()`) |

### 2. `RAW.AGGREGATED_LOGS` (Gold Layer)
Stores daily service- and endpoint-level KPI summaries (`36` rows loaded).

| Column | Data Type | Description |
| :--- | :--- | :--- |
| `EVENT_DATE` | `DATE` | Aggregation date |
| `SERVICE` | `VARCHAR(100)` | Microservice name |
| `ENDPOINT` | `VARCHAR(255)` | API route or endpoint path |
| `TOTAL_REQUESTS` | `NUMBER(18, 0)` | Total number of requests |
| `ERROR_REQUESTS` | `NUMBER(18, 0)` | Count of failed requests |
| `ERROR_RATE_PCT` | `FLOAT` | Percentage of failed requests |
| `AVG_RESPONSE_TIME_MS` | `FLOAT` | Mean response latency in milliseconds |
| `MAX_RESPONSE_TIME_MS` | `FLOAT` | Peak response latency in milliseconds |
| `LOADED_AT` | `TIMESTAMP_NTZ` | Warehouse ingestion timestamp (`CURRENT_TIMESTAMP()`) |

---

## Setup & Execution Guide

### Prerequisites
- Running Hadoop HDFS containers (`namenode` and `datanode`) containing `/processed_logs` and `/aggregated_logs`.
- Python 3.10+ with `snowflake-connector-python` installed:
  ```powershell
  python -m pip install snowflake-connector-python
  ```

### Step 1: Provision Warehouse Objects
Execute `sql/snowflake_setup.sql` inside a Snowflake SQL Worksheet under the `ACCOUNTADMIN` role to create `COMPUTE_WH`, `LOG_ANALYTICS_DB`, schemas (`RAW`, `STAGING`, `MARTS`), `PARQUET_FORMAT`, `HDFS_PARQUET_STAGE`, raw tables, and `DATAFORGE_USER`.

### Step 2: Load Parquet Data from HDFS
Run the ingestion script from the project root directory:
```powershell
python scripts/load_to_snowflake.py
```
When prompted, enter the service credentials (`DATAFORGE_USER`) or configure them via environment variables (`SNOWFLAKE_ACCOUNT`, `SNOWFLAKE_USER`, `SNOWFLAKE_PASSWORD`).

### Step 3: Verify Loaded Data
Run the following validation queries in Snowflake:
```sql
SELECT COUNT(*) AS TOTAL_PROCESSED FROM LOG_ANALYTICS_DB.RAW.PROCESSED_LOGS;
SELECT COUNT(*) AS TOTAL_AGGREGATED FROM LOG_ANALYTICS_DB.RAW.AGGREGATED_LOGS;
SELECT * FROM LOG_ANALYTICS_DB.RAW.AGGREGATED_LOGS LIMIT 10;
```

---

## Handoff to Stage 5 (dbt Transformations)
Downstream dbt models connect to `LOG_ANALYTICS_DB` using `DATAFORGE_USER`, read from the `RAW` schema (`PROCESSED_LOGS` and `AGGREGATED_LOGS`), and materialize analytical models into `STAGING` and `MARTS`.