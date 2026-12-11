import os
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DateType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)


def get_spark_session(app_name: str = "LogStream-ETL-JSON-Snowflake") -> SparkSession:
    return (
        SparkSession.builder
        .appName(app_name)
        .getOrCreate()
    )


RAW_LOG_SCHEMA = StructType([
    StructField("timestamp", StringType(), True),
    StructField("service", StringType(), True),
    StructField("endpoint", StringType(), True),
    StructField("status_code", IntegerType(), True),
    StructField("response_time_ms", IntegerType(), True),
    StructField("error_type", StringType(), True),
    StructField("device_info", StringType(), True),
    StructField("user_id", IntegerType(), True),
])


def read_bronze_json(spark: SparkSession, input_path: str, multiline: bool = False):
    return (
        spark.read
        .option("mode", "PERMISSIVE")
        .option("multiLine", str(multiline).lower())
        .schema(RAW_LOG_SCHEMA)
        .json(input_path)
        .withColumn("ingested_at", F.current_timestamp())
        .withColumn("source_file", F.input_file_name())
    )


def transform_and_clean(df_bronze):
    normalized = (
        df_bronze
        .withColumn("service", F.lower(F.trim(F.col("service"))))
        .withColumn("endpoint", F.trim(F.col("endpoint")))
        .withColumn("device_info", F.trim(F.col("device_info")))
        .withColumn(
            "error_type_clean",
            F.when(
                F.col("error_type").isNull()
                | (F.trim(F.col("error_type")) == "")
                | (F.lower(F.trim(F.col("error_type"))).isin("none", "null")),
                F.lit(None).cast(StringType()),
            ).otherwise(F.trim(F.col("error_type")))
        )
        .withColumn(
            "event_ts",
            F.coalesce(
                F.to_timestamp(F.col("timestamp"), "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX"),
                F.to_timestamp(F.col("timestamp"), "yyyy-MM-dd'T'HH:mm:ssXXX"),
                F.to_timestamp(F.col("timestamp")),
            )
        )
        .withColumn("event_date", F.col("event_ts").cast(DateType()))
        .withColumn("event_hour", F.hour(F.col("event_ts")).cast(IntegerType()))
        .withColumn("status_code", F.col("status_code").cast(IntegerType()))
        .withColumn("response_time_ms", F.col("response_time_ms").cast(IntegerType()))
        .withColumn("user_id", F.col("user_id").cast(IntegerType()))
        .withColumn("is_error", (F.col("status_code") >= 400).cast(BooleanType()))
        .withColumn(
            "status_class",
            F.when(F.col("status_code").between(200, 299), F.lit("2xx_Success"))
             .when(F.col("status_code").between(300, 399), F.lit("3xx_Redirect"))
             .when(F.col("status_code").between(400, 499), F.lit("4xx_Client_Error"))
             .when(F.col("status_code").between(500, 599), F.lit("5xx_Server_Error"))
             .otherwise(F.lit("Other"))
        )
        .withColumn(
            "latency_tier",
            F.when(F.col("response_time_ms") < 200, F.lit("fast_lt_200ms"))
             .when(F.col("response_time_ms") < 1000, F.lit("normal_200_999ms"))
             .otherwise(F.lit("slow_gte_1000ms"))
        )
        .withColumn(
            "platform",
            F.when(F.lower(F.col("device_info")).contains("iphone"), F.lit("iOS"))
             .when(F.lower(F.col("device_info")).contains("android"), F.lit("Android"))
             .when(F.lower(F.col("device_info")).contains("macintosh"), F.lit("macOS"))
             .when(F.lower(F.col("device_info")).contains("windows"), F.lit("Windows"))
             .otherwise(F.lit("Other"))
        )
    )

    dq_condition = (
        F.col("event_ts").isNotNull()
        & F.col("service").isNotNull() & (F.col("service") != "")
        & F.col("endpoint").isNotNull() & (F.col("endpoint") != "")
        & F.col("status_code").isNotNull() & F.col("status_code").between(100, 599)
        & F.col("response_time_ms").isNotNull() & (F.col("response_time_ms") >= 0)
        & F.col("user_id").isNotNull() & (F.col("user_id") > 0)
    )

    df_quarantine = (
        normalized
        .filter(~dq_condition)
        .withColumn(
            "dq_failure_reason",
            F.concat_ws(
                " | ",
                F.when(F.col("event_ts").isNull(), F.lit("INVALID_TIMESTAMP")),
                F.when(F.col("service").isNull() | (F.col("service") == ""), F.lit("MISSING_SERVICE")),
                F.when(F.col("endpoint").isNull() | (F.col("endpoint") == ""), F.lit("MISSING_ENDPOINT")),
                F.when(F.col("status_code").isNull() | ~F.col("status_code").between(100, 599), F.lit("INVALID_STATUS_CODE")),
                F.when(F.col("response_time_ms").isNull() | (F.col("response_time_ms") < 0), F.lit("INVALID_LATENCY")),
                F.when(F.col("user_id").isNull() | (F.col("user_id") <= 0), F.lit("INVALID_USER_ID")),
            )
        )
    )

    dedup_window = (
        Window
        .partitionBy("event_ts", "service", "endpoint", "user_id", "response_time_ms")
        .orderBy(F.col("ingested_at").desc(), F.monotonically_increasing_id().asc())
    )

    df_clean = (
        normalized
        .filter(dq_condition)
        .withColumn("row_num", F.row_number().over(dedup_window))
        .filter(F.col("row_num") == 1)
        .drop("row_num")
        .select(
            F.col("event_ts").cast(TimestampType()),
            F.col("event_date").cast(DateType()),
            F.col("event_hour").cast(IntegerType()),
            F.col("service").cast(StringType()),
            F.col("endpoint").cast(StringType()),
            F.col("status_code").cast(IntegerType()),
            F.col("status_class").cast(StringType()),
            F.col("is_error").cast(BooleanType()),
            F.col("error_type_clean").cast(StringType()).alias("error_type"),
            F.col("response_time_ms").cast(IntegerType()),
            F.col("latency_tier").cast(StringType()),
            F.col("platform").cast(StringType()),
            F.col("device_info").cast(StringType()),
            F.col("user_id").cast(IntegerType()),
            F.col("ingested_at").cast(TimestampType()),
        )
    )

    return df_clean, df_quarantine


def build_metrics(df_clean):
    return (
        df_clean
        .groupBy("event_date", "service", "endpoint")
        .agg(
            F.count("*").alias("total_requests"),
            F.sum(F.when(F.col("is_error"), 1).otherwise(0)).alias("error_requests"),
            F.round(
                (F.sum(F.when(F.col("is_error"), 1).otherwise(0)) / F.count("*")) * 100.0,
                2,
            ).cast(DoubleType()).alias("error_rate_pct"),
            F.round(F.avg("response_time_ms"), 2).cast(DoubleType()).alias("avg_latency_ms"),
            F.expr("percentile_approx(response_time_ms, 0.50)").cast(DoubleType()).alias("p50_latency_ms"),
            F.expr("percentile_approx(response_time_ms, 0.95)").cast(DoubleType()).alias("p95_latency_ms"),
            F.expr("percentile_approx(response_time_ms, 0.99)").cast(DoubleType()).alias("p99_latency_ms"),
            F.approx_count_distinct("user_id").alias("approx_unique_users"),
        )
        .orderBy("event_date", F.desc("total_requests"))
    )


def write_to_snowflake(df, table_name: str):
    sf_url = os.getenv("SNOWFLAKE_URL", "").strip()
    sf_user = os.getenv("SNOWFLAKE_USER", "").strip()
    sf_password = os.getenv("SNOWFLAKE_PASSWORD", "").strip()
    sf_db = os.getenv("SNOWFLAKE_DB", "LOGSTREAM_DB").strip()
    sf_schema = os.getenv("SNOWFLAKE_SCHEMA", "PUBLIC").strip()
    sf_warehouse = os.getenv("SNOWFLAKE_WAREHOUSE", "COMPUTE_WH").strip()
    sf_role = os.getenv("SNOWFLAKE_ROLE", "").strip()

    if not all([sf_url, sf_user, sf_password]):
        print(f"[INFO] Skipping Snowflake write for {table_name}: set SNOWFLAKE_URL, SNOWFLAKE_USER, SNOWFLAKE_PASSWORD.")
        return

    options = {
        "sfURL": sf_url,
        "sfUser": sf_user,
        "sfPassword": sf_password,
        "sfDatabase": sf_db,
        "sfSchema": sf_schema,
        "sfWarehouse": sf_warehouse,
        "dbtable": table_name,
    }
    if sf_role:
        options["sfRole"] = sf_role

    (
        df.write
        .format("net.snowflake.spark.snowflake")
        .options(**options)
        .mode("overwrite")
        .save()
    )
    print(f"[SUCCESS] Loaded {table_name} into Snowflake ({sf_db}.{sf_schema}).")


def run_pipeline():
    spark = get_spark_session()

    input_path = os.getenv("RAW_JSON_PATH", "hdfs://namenode:8020/raw_logs/*.json")
    multiline = os.getenv("JSON_MULTILINE", "false").lower() == "true"

    clean_parquet_path = os.getenv("CLEAN_PARQUET_PATH", "hdfs://namenode:8020/processed_logs")
    metrics_parquet_path = os.getenv("METRICS_PARQUET_PATH", "hdfs://namenode:8020/aggregated_logs")
    quarantine_parquet_path = os.getenv("QUARANTINE_PARQUET_PATH", "hdfs://namenode:8020/quarantine_logs")

    df_bronze = read_bronze_json(spark, input_path, multiline=multiline).cache()
    df_clean, df_quarantine = transform_and_clean(df_bronze)
    df_clean = df_clean.cache()
    df_quarantine = df_quarantine.cache()

    print("Bronze rows:", df_bronze.count())
    print("Clean rows:", df_clean.count())
    print("Quarantine rows:", df_quarantine.count())
    df_clean.printSchema()

    if df_quarantine.count() > 0:
        df_quarantine.coalesce(1).write.mode("overwrite").parquet(quarantine_parquet_path)

    df_clean.coalesce(4).write.mode("overwrite").partitionBy("event_date").parquet(clean_parquet_path)

    df_metrics = build_metrics(df_clean)
    df_metrics.coalesce(1).write.mode("overwrite").parquet(metrics_parquet_path)
    df_metrics.show(20, truncate=False)

    #write_to_snowflake(df_clean, os.getenv("SNOWFLAKE_CLEAN_TABLE", "CLEAN_SERVER_LOGS"))
    #write_to_snowflake(df_metrics, os.getenv("SNOWFLAKE_METRICS_TABLE", "SERVICE_ENDPOINT_METRICS"))

    df_bronze.unpersist()
    df_clean.unpersist()
    df_quarantine.unpersist()
    spark.stop()


if __name__ == "__main__":
    run_pipeline()
