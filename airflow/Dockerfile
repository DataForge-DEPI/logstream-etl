FROM apache/airflow:2.10.3-python3.11

USER airflow

RUN pip install --no-cache-dir \
    dbt-snowflake==1.8.4 \
    snowflake-connector-python==3.12.3
