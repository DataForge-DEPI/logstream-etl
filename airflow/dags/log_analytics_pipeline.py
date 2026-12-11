from datetime import datetime, timedelta
import os
from pathlib import Path
import snowflake.connector
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator


DBT_PROJECT_DIR = "/opt/airflow/dbt_project"
DBT_PROFILES_DIR = "/home/airflow/.dbt"


def setup_dbt_profile(**context):
    """Generate profiles.yml inside the container using environment variables."""
    profiles_path = Path(DBT_PROFILES_DIR)
    profiles_path.mkdir(parents=True, exist_ok=True)

    profile_content = f"""logstream_etl:
  target: dev
  outputs:
    dev:
      type: snowflake
      account: "{os.environ['SNOWFLAKE_ACCOUNT']}"
      user: "{os.environ['SNOWFLAKE_USER']}"
      password: "{os.environ['SNOWFLAKE_PASSWORD']}"
      role: "{os.environ.get('SNOWFLAKE_ROLE', 'LOGSTREAM_ETL')}"
      database: "{os.environ.get('SNOWFLAKE_DATABASE', 'LOG_ANALYTICS_DB')}"
      warehouse: "{os.environ.get('SNOWFLAKE_WAREHOUSE', 'COMPUTE_WH')}"
      schema: STAGING
      threads: 4
"""
    (profiles_path / "profiles.yml").write_text(profile_content, encoding="utf-8")
    print(f"Generated dbt profiles.yml at {profiles_path / 'profiles.yml'}")


def verify_snowflake_raw_data(**context):
    """Check that Snowflake RAW layer contains records before transforming."""
    conn = snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        user=os.environ["SNOWFLAKE_USER"],
        password=os.environ["SNOWFLAKE_PASSWORD"],
        role=os.environ.get("SNOWFLAKE_ROLE", "LOGSTREAM_ETL"),
        warehouse=os.environ.get("SNOWFLAKE_WAREHOUSE", "COMPUTE_WH"),
        database=os.environ.get("SNOWFLAKE_DATABASE", "LOG_ANALYTICS_DB"),
        schema="RAW",
    )
    try:
        with conn.cursor() as cur:
            cur.execute("SHOW TABLES IN SCHEMA LOG_ANALYTICS_DB.RAW")
            tables = [row[1] for row in cur.fetchall()]
            if not tables:
                raise ValueError("No tables found in LOG_ANALYTICS_DB.RAW.")

            for table in tables:
                cur.execute(f"SELECT COUNT(*) FROM LOG_ANALYTICS_DB.RAW.{table}")
                count = cur.fetchone()[0]
                print(f"Verified LOG_ANALYTICS_DB.RAW.{table}: {count:,} rows")
                if count == 0:
                    raise ValueError(f"Table LOG_ANALYTICS_DB.RAW.{table} is empty.")
    finally:
        conn.close()


def notify_pipeline_ready(**context):
    """Confirm dbt marts and quality tests succeeded for BI consumption."""
    print(f"[SUCCESS] Run {context['run_id']} finished. MARTS are ready for Streamlit & Power BI.")


default_args = {
    "owner": "ahmed_galal",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="log_analytics_etl_pipeline",
    default_args=default_args,
    description="Orchestrates Snowflake validation, dbt transformations, and quality tests",
    schedule="0 2 * * *",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    tags=["dataforge", "airflow", "snowflake", "dbt"],
) as dag:

    prepare_profile = PythonOperator(
        task_id="prepare_dbt_profile",
        python_callable=setup_dbt_profile,
    )

    check_raw_data = PythonOperator(
        task_id="verify_snowflake_raw_data",
        python_callable=verify_snowflake_raw_data,
    )

    dbt_debug = BashOperator(
        task_id="dbt_connection_check",
        bash_command=f"cd {DBT_PROJECT_DIR} && dbt debug --profiles-dir {DBT_PROFILES_DIR} | tee /dev/stderr | grep -q 'OK connection ok'",
    )

    dbt_run = BashOperator(
        task_id="dbt_run_models",
        bash_command=f"cd {DBT_PROJECT_DIR} && dbt run --profiles-dir {DBT_PROFILES_DIR}",
    )

    dbt_test = BashOperator(
        task_id="dbt_test_quality",
        bash_command=f"cd {DBT_PROJECT_DIR} && dbt test --profiles-dir {DBT_PROFILES_DIR}",
    )

    complete_pipeline = PythonOperator(
        task_id="notify_bi_dashboards_ready",
        python_callable=notify_pipeline_ready,
    )

    prepare_profile >> check_raw_data >> dbt_debug >> dbt_run >> dbt_test >> complete_pipeline
