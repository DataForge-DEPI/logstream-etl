import getpass
import os
import shutil
import subprocess
from pathlib import Path
import snowflake.connector
from dotenv import load_dotenv

load_dotenv()


LOCAL_STAGE_DIR = Path("./tmp_hdfs_parquet")
HDFS_PATHS = {
    "processed_logs": "/processed_logs",
    "aggregated_logs": "/aggregated_logs",
}


def fetch_parquet_from_hdfs() -> None:
    if LOCAL_STAGE_DIR.exists():
        shutil.rmtree(LOCAL_STAGE_DIR)
    LOCAL_STAGE_DIR.mkdir(parents=True, exist_ok=True)

    for name, hdfs_path in HDFS_PATHS.items():
        local_target = LOCAL_STAGE_DIR / name
        cmd = ["docker", "exec", "namenode", "hdfs", "dfs", "-get", hdfs_path, f"/tmp/{name}"]
        subprocess.run(["docker", "exec", "namenode", "rm", "-rf", f"/tmp/{name}"], check=True)
        subprocess.run(cmd, check=True)
        subprocess.run(["docker", "cp", f"namenode:/tmp/{name}", str(local_target)], check=True)
        subprocess.run(["docker", "exec", "namenode", "rm", "-rf", f"/tmp/{name}"], check=True)


def prompt_non_empty(prompt_text: str, secret: bool = False) -> str:
    while True:
        value = getpass.getpass(prompt_text) if secret else input(prompt_text)
        value = value.strip()
        if value:
            return value
        print("Input cannot be empty. Please try again.")


def get_snowflake_connection():
    account = os.getenv("SNOWFLAKE_ACCOUNT", "")
    user = os.getenv("SNOWFLAKE_USER") or prompt_non_empty("Enter Snowflake Email/User: ")
    password = os.getenv("SNOWFLAKE_PASSWORD") or prompt_non_empty("Enter Snowflake Password: ", secret=True)

    return snowflake.connector.connect(
        account=account,
        user=user,
        password=password,
        warehouse=os.getenv("SNOWFLAKE_WAREHOUSE", "COMPUTE_WH"),
        database=os.getenv("SNOWFLAKE_DATABASE", "LOG_ANALYTICS_DB"),
        schema=os.getenv("SNOWFLAKE_SCHEMA", "RAW"),
        role=os.getenv("SNOWFLAKE_ROLE", "LOGSTREAM_ETL"),
    )


def upload_and_copy(conn) -> None:
    cur = conn.cursor()
    try:
        cur.execute("USE WAREHOUSE COMPUTE_WH")
        cur.execute("USE DATABASE LOG_ANALYTICS_DB")
        cur.execute("USE SCHEMA RAW")
        cur.execute("REMOVE @HDFS_PARQUET_STAGE")

        for folder_name in HDFS_PATHS:
            folder_path = LOCAL_STAGE_DIR / folder_name
            parquet_files = list(folder_path.rglob("*.parquet"))
            if not parquet_files:
                raise FileNotFoundError(f"No parquet files found under {folder_path}")

            for pq_file in parquet_files:
                rel_parent = pq_file.parent.relative_to(LOCAL_STAGE_DIR).as_posix()
                file_uri = f"file://{pq_file.resolve().as_posix()}"
                cur.execute(f"PUT '{file_uri}' '@HDFS_PARQUET_STAGE/{rel_parent}' AUTO_COMPRESS=FALSE OVERWRITE=TRUE")

        cur.execute("TRUNCATE TABLE LOG_ANALYTICS_DB.RAW.PROCESSED_LOGS")
        cur.execute("""
            COPY INTO LOG_ANALYTICS_DB.RAW.PROCESSED_LOGS (
                EVENT_TS, EVENT_DATE, EVENT_HOUR, SERVICE, ENDPOINT,
                STATUS_CODE, STATUS_CLASS, IS_ERROR, RESPONSE_TIME_MS,
                LATENCY_TIER, ERROR_TYPE, PLATFORM, USER_ID
            )
            FROM (
                SELECT
                    $1:event_ts::TIMESTAMP_NTZ,
                    COALESCE(
                        $1:event_date::DATE,
                        TRY_TO_DATE(REGEXP_SUBSTR(METADATA$FILENAME, 'event_date=([^/]+)', 1, 1, 'e'))
                    ),
                    $1:event_hour::NUMBER(2, 0),
                    $1:service::VARCHAR,
                    $1:endpoint::VARCHAR,
                    $1:status_code::NUMBER(4, 0),
                    $1:status_class::VARCHAR,
                    $1:is_error::BOOLEAN,
                    $1:response_time_ms::FLOAT,
                    $1:latency_tier::VARCHAR,
                    $1:error_type::VARCHAR,
                    COALESCE($1:platform::VARCHAR, $1:device_info::VARCHAR),
                    $1:user_id::VARCHAR
                FROM @HDFS_PARQUET_STAGE/processed_logs
            )
            FILE_FORMAT = (FORMAT_NAME = 'PARQUET_FORMAT')
            PATTERN = '.*\\.parquet'
        """)

        cur.execute("TRUNCATE TABLE LOG_ANALYTICS_DB.RAW.AGGREGATED_LOGS")
        cur.execute("""
            COPY INTO LOG_ANALYTICS_DB.RAW.AGGREGATED_LOGS (
                EVENT_DATE, SERVICE, ENDPOINT, TOTAL_REQUESTS,
                ERROR_REQUESTS, ERROR_RATE_PCT, AVG_RESPONSE_TIME_MS, MAX_RESPONSE_TIME_MS
            )
            FROM (
                SELECT
                    COALESCE(
                        $1:event_date::DATE,
                        TRY_TO_DATE(REGEXP_SUBSTR(METADATA$FILENAME, 'event_date=([^/]+)', 1, 1, 'e'))
                    ),
                    $1:service::VARCHAR,
                    $1:endpoint::VARCHAR,
                    $1:total_requests::NUMBER(18, 0),
                    $1:error_requests::NUMBER(18, 0),
                    $1:error_rate_pct::FLOAT,
                    $1:avg_response_time_ms::FLOAT,
                    $1:max_response_time_ms::FLOAT
                FROM @HDFS_PARQUET_STAGE/aggregated_logs
            )
            FILE_FORMAT = (FORMAT_NAME = 'PARQUET_FORMAT')
            PATTERN = '.*\\.parquet'
        """)

        cur.execute("SELECT COUNT(*) FROM LOG_ANALYTICS_DB.RAW.PROCESSED_LOGS")
        processed_count = cur.fetchone()[0]
        cur.execute("SELECT COUNT(*) FROM LOG_ANALYTICS_DB.RAW.AGGREGATED_LOGS")
        aggregated_count = cur.fetchone()[0]

        print(f"Loaded PROCESSED_LOGS rows: {processed_count}")
        print(f"Loaded AGGREGATED_LOGS rows: {aggregated_count}")
    finally:
        cur.close()


def main() -> None:
    fetch_parquet_from_hdfs()
    conn = get_snowflake_connection()
    try:
        upload_and_copy(conn)
    finally:
        conn.close()
        if LOCAL_STAGE_DIR.exists():
            shutil.rmtree(LOCAL_STAGE_DIR)


if __name__ == "__main__":
    main()
