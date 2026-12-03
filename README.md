# LogStream ETL — End-to-End Log Analytics Platform

An enterprise-grade, end-to-end Data Engineering platform for ingesting, processing, modeling, orchestrating, and visualizing server logs—from real-time streaming to executive BI dashboards. Built as a capstone project under the **Digital Egypt Pioneers Initiative (DEPI)** by **DataForge-DEPI**.

---

## Pipeline Architecture

```text
[Kafka Producer] ──▶ [Apache Kafka] ──▶ [Batch Consumer] ──▶ [Hadoop HDFS (/raw_logs)]
                                                                       │
                                                                       ▼
[Streamlit & Power BI] ◀── [dbt Models] ◀── [Snowflake DWH] ◀── [PySpark Processing]
                                       ▲                        ├─ /processed_logs
                                       │                        ├─ /aggregated_logs
                              [Apache Airflow]                  └─ /quarantine_logs
```

---

## Project Stages & Documentation

| Stage | Component / Tool | Status | Documentation |
|---|---|---|---|
| **1. Streaming Ingestion** | Apache Kafka & Zookeeper | ✅ Completed | [README_kafka.md](./README_kafka.md) |
| **2. Distributed Data Lake** | Hadoop HDFS (`namenode` & `datanode`) | ✅ Completed | [README_hdfs.md](./README_hdfs.md) |
| **3. Batch Processing & Cleaning** | Apache Spark (PySpark) | ✅ Completed | [README_spark.md](./README_spark.md) |
| **4. Cloud Data Warehouse** | Snowflake (`RAW`, `STAGING`, `MARTS`) | ✅ Completed | [README_snowflake.md](./README_snowflake.md) |
| **5. Analytics Engineering** | dbt (Data Build Tool) | ✅ Completed | [README_dbt.md](./README_dbt.md) |
| **6. Workflow Orchestration** | Apache Airflow (Docker) | ✅ Completed | [README_airflow.md](./README_airflow.md) |
| **7. BI & Visualization** | Streamlit & Power BI Desktop | ✅ Completed | [README_dashboards.md](./README_dashboards.md) |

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

### 4. Run PySpark Batch Processing & Quality Quarantine
```bash
docker exec -it spark-processor spark-submit --master local[*] /opt/spark/work-dir/scripts/spark_batch_processor.py
```

### 5. Configure Snowflake Data Warehouse & Security
1. Run `sql/snowflake_setup.sql` in a **Snowflake Worksheet** to provision `COMPUTE_WH`, `LOG_ANALYTICS_DB`, schemas (`RAW`, `STAGING`, `MARTS`), and the read-only BI role (`DASHBOARD_READER` / `DASHBOARD_USER`).
2. Load the processed Parquet datasets from HDFS into Snowflake:
```bash
cp .env.example .env
# Update .env with your Snowflake credentials
python -m pip install snowflake-connector-python
python scripts/load_to_snowflake.py
```

### 6. Orchestrate Transformations & Data Quality Tests with Apache Airflow
1. Start the containerized Airflow stack:
```bash
docker compose -f docker-compose.airflow.yml up -d --build
```
2. Open `http://localhost:8085` (credentials: `admin` / `admin`), unpause **`log_analytics_etl_pipeline`**, and click **Trigger DAG** to automatically run:
   - `prepare_dbt_profile` → Generates isolated dbt credentials inside the container
   - `verify_snowflake_raw_data` → Validates non-empty source tables in `LOG_ANALYTICS_DB.RAW`
   - `dbt_connection_check` → Verifies Snowflake connectivity (`dbt debug`)
   - `dbt_run_models` → Builds `STAGING` views and `MARTS` dimensional/fact tables
   - `dbt_test_quality` → Executes 18+ automated schema and data integrity tests (`dbt test`)
   - `notify_bi_dashboards_ready` → Certifies marts readiness for BI consumption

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

### Hadoop HDFS Data Lake
| HDFS Path | Layer | Description |
|---|---|---|
| `hdfs://namenode:8020/raw_logs` | **Bronze** | Raw JSON log batches ingested from Apache Kafka. |
| `hdfs://namenode:8020/processed_logs` | **Silver** | Cleansed, enriched Parquet logs partitioned by `event_date` (500,000 rows). |
| `hdfs://namenode:8020/aggregated_logs` | **Gold** | Pre-aggregated daily service & endpoint KPIs (36 summary rows). |
| `hdfs://namenode:8020/quarantine_logs` | **Quarantine** | Malformed or invalid log records tagged with `dq_failure_reason`. |

### Snowflake Cloud Data Warehouse (`LOG_ANALYTICS_DB`)
| Schema / Object | Layer | Description |
|---|---|---|
| `RAW.PROCESSED_LOGS` & `RAW.AGGREGATED_LOGS` | **Raw** | Landing tables loaded from HDFS Parquet outputs. |
| `STAGING.STG_PROCESSED_LOGS` & `STG_AGGREGATED_LOGS` | **Staging** | Standardized dbt views with latency tiers and HTTP status classifications. |
| `MARTS.DIM_SERVICES` | **Marts** | Service and endpoint dimension table with surrogate keys. |
| `MARTS.FCT_LOG_EVENTS` | **Marts** | Granular fact table capturing request timestamps, status codes, and latency. |
| `MARTS.MART_DAILY_SERVICE_KPIS` | **Marts** | Executive KPI mart (`total_requests`, `error_rate_pct`, `avg_response_time_ms`, `max_response_time_ms`). |

---

## Visual Walkthrough

### Apache Airflow Orchestration (`log_analytics_etl_pipeline`)
![Airflow DAG Graph](docs/screenshots/stage6_airflow/airflow_dag_success.png)

### dbt Transformations & Snowflake Marts
| dbt Run Execution | dbt Quality Tests |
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
* **Apache Spark Master UI:** `http://localhost:4040`
* **Apache Airflow Web UI:** `http://localhost:8085`
* **Streamlit Analytics App:** `http://localhost:8501`
* **Snowflake Web UI:** `https://app.snowflake.com/<region>/<account>`