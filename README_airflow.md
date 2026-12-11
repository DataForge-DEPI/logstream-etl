# Stage 6 — Workflow Orchestration with Apache Airflow

This module automates the end-to-end ELT transformation and data quality pipeline using **Apache Airflow** running in Docker.

---

## Architecture & DAG Overview

- **DAG ID:** `log_analytics_etl_pipeline`
- **DAG File:** `airflow/dags/log_analytics_pipeline.py`
- **Docker Compose:** `docker-compose.airflow.yml`
- **Custom Image:** `airflow/Dockerfile` (includes `dbt-snowflake` and `snowflake-connector-python`)
- **Web UI:** `http://localhost:8500`

### Pipeline Tasks (6-Step Execution Flow)
1. **`prepare_dbt_profile`**: Dynamically generates an isolated `profiles.yml` inside the container from environment variables (`.env`).
2. **`verify_snowflake_raw_data`**: Queries Snowflake `LOG_ANALYTICS_DB.RAW` to confirm source tables (`PROCESSED_LOGS` and `AGGREGATED_LOGS`) are populated before running transformations.
3. **`dbt_connection_check`**: Executes `dbt debug` to validate Snowflake warehouse, role, and network connectivity.
4. **`dbt_run_models`**: Executes `dbt run` to materialize `STAGING` views and `MARTS` dimensional/fact tables (`DIM_SERVICES`, `FCT_LOG_EVENTS`, `MART_DAILY_SERVICE_KPIS`).
5. **`dbt_test_quality`**: Runs `dbt test` to enforce schema constraints (`unique`, `not_null`, `relationships`, `accepted_values`).
6. **`notify_bi_dashboards_ready`**: Logs execution metrics and certifies that updated marts are ready for Streamlit and Power BI.

---

## Quick Start

1. Ensure `.env` is configured with your Snowflake credentials (see `.env.example`).
2. Build and start the Airflow services:
   ```bash
   docker compose -f docker-compose.airflow.yml up -d --build
   ```
3. Open `http://localhost:8500` (`admin` / `admin`), unpause **`log_analytics_etl_pipeline`**, and click **Trigger DAG**.

---

## Execution Result

![Airflow DAG Graph](docs/screenshots/stage6_airflow/airflow_dag_success.png)
