# LogStream ETL — End-to-End Log Analytics Platform

A capstone project: an end-to-end Data Engineering platform for ingesting, processing, modeling, orchestrating, and visualizing server logs—from real-time streaming to executive BI dashboards. Built under the **Digital Egypt Pioneers Initiative (DEPI)** by **DataForge-DEPI**.

**Live application:** https://logstream-etl.streamlit.app/

[![LogStream ETL Infographic](docs/images/logstream_infographic.png)](docs/images/logstream_infographic.png)

---

## Team

- **Team name:** DataForge-DEPI

**Members**

- **Ahmed Galal** - Team Leader (HDFS, Snowflake, Airflow, DevOps)
- **Ahmed Ali Shawki** - Streaming ingestion (Kafka)
- **Mohamed Mahmoud Desouky** - PySpark cleaning and quarantine
- **Hossam Elsayed Saber** - dbt staging, marts and tests
- **Yousif Ibraheam Mohamed** - Dashboards and analytics (Streamlit, Power BI)

---

## Pipeline Architecture

```text
[Kafka Producer] ──▶ [Apache Kafka] ──▶ [Batch Consumer] ──▶ [Hadoop HDFS (/raw_logs)]
                                                                       │
                                                                       ▼
[Streamlit & Power BI] ◀── [dbt Models] ◀── [Snowflake DWH] ◀── [PySpark + Snowflake Load]
                                       ▲                        ├─ /processed_logs
                                       │                        ├─ /aggregated_logs
                              [Apache Airflow]                  └─ /quarantine_logs
```

**What Airflow orchestrates:** the `log_analytics_etl_pipeline` DAG prepares its dbt profile, checks Snowflake RAW, then runs and tests dbt models. It finishes by recording that the marts are ready for BI. The earlier stages — Kafka streaming, HDFS ingestion, PySpark processing, and the Snowflake load — run **outside the DAG** and are executed manually as described in the Quick Start below.

---

## Project Stages & Documentation

| Stage | Component / Tool | Documentation |
|---|---|---|
| **1. Streaming Ingestion** | Apache Kafka & Zookeeper | [README_kafka.md](./README_kafka.md) |
| **2. Distributed Data Lake** | Hadoop HDFS (`namenode` & `datanode`) | [README_hdfs.md](./README_hdfs.md) |
| **3. Batch Processing & Cleaning** | Apache Spark (PySpark) | [README_spark.md](./README_spark.md) |
| **4. Cloud Data Warehouse** | Snowflake (`RAW`, `STAGING`, `MARTS`) | [README_snowflake.md](./README_snowflake.md) |
| **5. Analytics Engineering** | dbt (Data Build Tool) | [README_dbt.md](./README_dbt.md) |
| **6. Workflow Orchestration** | Apache Airflow (Docker) | [README_airflow.md](./README_airflow.md) |
| **7. BI & Visualization** | Streamlit & Power BI Desktop | [README_dashboards.md](./README_dashboards.md) |

---

## Requirements

Only items that are visible in the project's commands and files are listed here.

* **Docker with Docker Compose** — the infrastructure (Kafka, Hadoop, Spark, Airflow) runs from the `docker-compose.*.yml` files, and the HDFS and Spark steps use `docker exec`.
* **Python with `pip`** — the Quick Start installs these packages for you:
  * `kafka-python` (Kafka producer and consumer scripts)
  * `snowflake-connector-python` (Snowflake load script)
  * `dashboard/requirements.txt` (Streamlit dashboard)
  * `dbt-core` and `dbt-snowflake` are needed only if you run dbt locally outside Airflow (see [README_dbt.md](./README_dbt.md)).
* **A Snowflake account** where you can run `sql/snowflake_setup.sql` after setting your own passwords (see the note in Step 5).
* **Power BI Desktop** — only to open `dashboard/log_analytics.pbix`.

> Minimum Python, Java, or hardware versions are not documented here.
[12/15/2026 7:53 PM] Instinct: ### Environment variables

Copy `.env.example` to `.env` and fill in your own values. The variable names are:

```text
SNOWFLAKE_ACCOUNT
SNOWFLAKE_USER
SNOWFLAKE_PASSWORD
SNOWFLAKE_ROLE
SNOWFLAKE_WAREHOUSE
SNOWFLAKE_DATABASE
```

Never commit your `.env` file or real credentials to Git.

---

## Repository Map

| Path | Contents |
|---|---|
| `scripts/` | Pipeline scripts: `kafka_producer.py`, `kafka_consumer_hdfs.py`, `spark_batch_processor.py`, `load_to_snowflake.py` |
| `sql/` | Snowflake provisioning script (`snowflake_setup.sql`) |
| `dbt_project/` | dbt project: staging views, marts tables, and data quality tests |
| `airflow/` | Airflow project files for the `log_analytics_etl_pipeline` DAG |
| `dashboard/` | Streamlit app (`app.py`, `requirements.txt`) and the Power BI file (`log_analytics.pbix`) |
| `.streamlit/` | Streamlit secrets template (`secrets.toml.example`) |
| `docs/screenshots/` | Screenshots used in this README |
| `docker-compose.*.yml` | Compose files for Kafka, Hadoop, Spark, and Airflow |
| `.env.example` | Template of environment variable names for Snowflake access |
| `README_*.md` | Per-stage documentation |

---

## Quick Start & Execution Guide

### 1. Clone the Repository
```bash
git clone https://github.com/DataForge-DEPI/logstream-etl.git
cd logstream-etl
```

### 2. Start Streaming & Big Data Infrastructure
```bash
docker compose -f docker-compose.kafka.yml up -d
docker compose -f docker-compose.hadoop.yml up -d
docker compose -f docker-compose.spark.yml up -d
```

### 3. Initialize HDFS & Stream 500,000 Server Log Events
```bash
docker exec -it namenode hdfs dfs -mkdir -p /raw_logs /processed_logs /aggregated_logs /quarantine_logs
docker exec -it namenode hdfs dfs -chmod -R 777 /raw_logs /processed_logs /aggregated_logs /quarantine_logs
python -m pip install kafka-python
python scripts/kafka_producer.py --rate 0 --count 500000
python scripts/kafka_consumer_hdfs.py
```

> **Local demo only:** `chmod -R 777` makes these HDFS directories writable by everyone. It is acceptable for a local demo cluster. Do not use it on a shared or production cluster; grant only the permissions each user or service needs.

### 4. Run PySpark Batch Processing & Quality Quarantine
```bash
docker exec -it spark-processor spark-submit --master local[*] /opt/spark/work-dir/scripts/spark_batch_processor.py
```

### 5. Configure Snowflake Data Warehouse & Security

> **Before you run this step:** `sql/snowflake_setup.sql` contains placeholders, not passwords. Replace `<YOUR_PASSWORD_HERE>` with your own password for each user before executing it. Keep real credentials only in your local `.env` and `.streamlit/secrets.toml`, which must never be committed.

1. Run `sql/snowflake_setup.sql` in a **Snowflake Worksheet** to provision `COMPUTE_WH`, `LOG_ANALYTICS_DB`, schemas (`RAW`, `STAGING`, `MARTS`), the least-privilege ETL role (LOGSTREAM_ETL), and the read-only BI role (`DASHBOARD_READER` / `DASHBOARD_USER`). Set your own password for `DATAFORGE_USER` and `DASHBOARD_USER` first.
2. Load the processed Parquet datasets from HDFS into Snowflake.

> **Important:** `scripts/load_to_snowflake.py` requires **Docker to be running and the `namenode` container to be up**. Start the Hadoop stack (Step 2) before running it.

```bash
cp .env.example .env
# Update .env with your Snowflake credentials
python -m pip install snowflake-connector-python python-dotenv
python scripts/load_to_snowflake.py
```
[12/15/2026 7:53 PM] Instinct: ### 6. Orchestrate Transformations & Data Quality Tests with Apache Airflow

Airflow covers only the Snowflake-and-after part of the pipeline. Steps 2–5 above (Kafka, HDFS, Spark, and the Snowflake load) are **not** part of the DAG and must be completed first.

1. Start the containerized Airflow stack:
```bash
docker compose -f docker-compose.airflow.yml up -d --build
```
2. Open `http://localhost:8500` and sign in with the admin account configured for your local Airflow stack. Do not keep default credentials on any instance that is reachable beyond your own machine. Unpause **`log_analytics_etl_pipeline`** and click **Trigger DAG**. The DAG prepares its dbt profile, checks Snowflake RAW, then runs and tests dbt models:
   - `prepare_dbt_profile` → Generates isolated dbt credentials inside the container
   - `verify_snowflake_raw_data` → Validates non-empty source tables in `LOG_ANALYTICS_DB.RAW`
   - `dbt_connection_check` → Verifies Snowflake connectivity (`dbt debug`)
   - `dbt_run_models` → Builds `STAGING` views and `MARTS` dimensional/fact tables
   - `dbt_test_quality` → Executes the 38 dbt tests — 20 on `STAGING` and 18 on `MARTS` (`dbt test`)
   - `notify_bi_dashboards_ready` → Records that the marts are ready for BI consumption

### 7. Launch Interactive BI Dashboards
* **Streamlit Web App:**
```bash
cp .streamlit/secrets.toml.example .streamlit/secrets.toml
# Configure DASHBOARD_USER read-only credentials in .streamlit/secrets.toml
pip install -r dashboard/requirements.txt
streamlit run dashboard/app.py
```
* **Power BI Desktop:** Open `dashboard/log_analytics.pbix` and connect using the `DASHBOARD_USER` read-only role.

---

## Data Architecture Layers

> Row counts below come from a **reference run** of the pipeline. They are not guaranteed for every run and may differ with the generated data and your configuration.

### Hadoop HDFS Data Lake
| HDFS Path | Layer | Description |
|---|---|---|
| `hdfs://namenode:8020/raw_logs` | **Bronze** | Raw JSON log batches ingested from Apache Kafka. |
| `hdfs://namenode:8020/processed_logs` | **Silver** | Cleansed, enriched Parquet logs partitioned by `event_date` (500,000 events in the reference run). |
| `hdfs://namenode:8020/aggregated_logs` | **Gold** | Pre-aggregated daily service & endpoint KPIs (36 summary rows in the reference run). |
| `hdfs://namenode:8020/quarantine_logs` | **Quarantine** | Malformed or invalid log records tagged with `dq_failure_reason`. |

### Snowflake Cloud Data Warehouse (`LOG_ANALYTICS_DB`)
| Schema / Object | Layer | Description |
|---|---|---|
| `RAW.PROCESSED_LOGS` & `RAW.AGGREGATED_LOGS` | **Raw** | Landing tables loaded from HDFS Parquet outputs. |
| `STAGING.STG_PROCESSED_LOGS` & `STG_AGGREGATED_LOGS` | **Staging** | Standardized dbt views with latency tiers and HTTP status classifications. |
| `MARTS.DIM_SERVICES` | **Marts** | Service and endpoint dimension table with surrogate keys. |
| `MARTS.FCT_LOG_EVENTS` | **Marts** | Granular fact table capturing request timestamps, status codes, and latency. |
| `MARTS.MART_DAILY_SERVICE_KPIS` | **Marts** | Executive KPI mart (`total_requests`, `error_requests`, `error_rate_pct`, `avg_response_time_ms`, `max_response_time_ms`, `unique_users`, `dbt_updated_at`). |

### dbt Data Quality Tests
The dbt project defines **38 tests**: 20 on the `STAGING` models and 18 on the `MARTS` models. The screenshot `docs/screenshots/stage5_dbt/dbt_test.jpg` documents all 38 passing in a previous run; the tests were not re-run when this README was updated.

---

## Visual Walkthrough

### Apache Airflow Orchestration (`log_analytics_etl_pipeline`)
![Airflow DAG Graph](docs/screenshots/stage6_airflow/airflow_dag_success.png)
[12/15/2026 7:53 PM] Instinct: ### dbt Transformations & Snowflake Marts
| dbt Run Execution | dbt Quality Tests (38 tests, previous run) |
|---|---|
| ![dbt run](docs/screenshots/stage5_dbt/dbt_run.jpg) | ![dbt test](docs/screenshots/stage5_dbt/dbt_test.jpg) |

| Snowflake Staging Views | Snowflake Marts Tables |
|---|---|
| ![Snowflake Staging](docs/screenshots/stage5_dbt/snowflake_staging_views.png) | ![Snowflake Marts](docs/screenshots/stage5_dbt/snowflake_marts_tables.png) |

### BI Dashboards (Streamlit & Power BI)
![BI Dashboards](docs/screenshots/stage7_dashboards/bi_dashboard_overview.png)

---

## Monitoring & Web Interfaces
* **Hadoop HDFS NameNode:** `http://localhost:9870`
* **Apache Spark UI:** `http://localhost:4040`
* **Apache Airflow Web UI:** `http://localhost:8500`
* **Streamlit Analytics App:** `http://localhost:8501`
* **Snowflake Web UI:** `https://app.snowflake.com/<region>/<account>`
