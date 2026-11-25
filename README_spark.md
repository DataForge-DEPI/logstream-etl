# Stage 3: Batch Processing & Transformation (Apache Spark)

This module reads raw JSON server logs stored in Hadoop HDFS, enforces data quality rules, removes duplicates, computes service-level latency and error metrics, and writes partitioned Parquet datasets back to HDFS (with optional direct loading into Snowflake).

## Architecture & Data Flow

1. **Bronze Ingestion (`read_bronze_json`)**: Reads raw `.json` files from `hdfs://namenode:8020/raw_logs/*.json` using an explicit 8-column schema (`timestamp`, `service`, `endpoint`, `status_code`, `response_time_ms`, `error_type`, `device_info`, `user_id`) and appends ingestion metadata (`ingested_at`, `source_file`).
2. **Cleaning & Enrichment (`transform_and_clean`)**:
   - Normalizes string fields (`service`, `endpoint`, `device_info`) and standardizes null/empty `error_type` values.
   - Parses ISO timestamps into `event_ts`, `event_date`, and `event_hour`.
   - Derives `status_class` (`2xx_Success` to `5xx_Server_Error`), `is_error`, `latency_tier` (`fast_lt_200ms`, `normal_200_999ms`, `slow_gte_1000ms`), and `platform` (`iOS`, `Android`, `macOS`, `Windows`, `Other`).
   - Isolates malformed records into `/quarantine_logs` with a descriptive `dq_failure_reason`.
   - Deduplicates valid records using a window partition over `(event_ts, service, endpoint, user_id, response_time_ms)`.
3. **Aggregation (`build_metrics`)**: Computes daily service/endpoint KPIs including `total_requests`, `error_requests`, `error_rate_pct`, `avg_latency_ms`, `p50_latency_ms`, `p95_latency_ms`, `p99_latency_ms`, and `approx_unique_users`.
4. **Storage (`HDFS` & `Snowflake`)**:
   - Writes cleaned logs to `hdfs://namenode:8020/processed_logs` in Snappy Parquet format, partitioned by `event_date` and coalesced to avoid small-file overhead.
   - Writes aggregated metrics to `hdfs://namenode:8020/aggregated_logs`.
   - Optionally loads both datasets into Snowflake (`CLEAN_SERVER_LOGS` and `SERVICE_ENDPOINT_METRICS`) when Snowflake credentials are configured.

## Output Schemas

### Processed Logs (`hdfs://namenode:8020/processed_logs`)
| Column | Type | Description |
| :--- | :--- | :--- |
| `event_ts` | `timestamp` | Parsed event timestamp |
| `event_date` | `date` | Partition key (`YYYY-MM-DD`) |
| `event_hour` | `integer` | Hour of the event (`0-23`) |
| `service` | `string` | Normalized microservice name |
| `endpoint` | `string` | API endpoint path |
| `status_code` | `integer` | HTTP response status code |
| `status_class` | `string` | HTTP status category (`2xx`–`5xx`) |
| `is_error` | `boolean` | `true` when `status_code >= 400` |
| `error_type` | `string` | Standardized error label (nullable) |
| `response_time_ms` | `integer` | Request duration in milliseconds |
| `latency_tier` | `string` | Latency bucket (`fast`, `normal`, `slow`) |
| `platform` | `string` | Client OS extracted from `device_info` |
| `device_info` | `string` | Raw user-agent / device string |
| `user_id` | `integer` | Unique user identifier |
| `ingested_at` | `timestamp` | Batch ingestion timestamp |

### Aggregated Metrics (`hdfs://namenode:8020/aggregated_logs`)
| Column | Type | Description |
| :--- | :--- | :--- |
| `event_date` | `date` | Aggregation date |
| `service` | `string` | Microservice name |
| `endpoint` | `string` | API endpoint path |
| `total_requests` | `long` | Total valid requests |
| `error_requests` | `long` | Count of `4xx`/`5xx` requests |
| `error_rate_pct` | `double` | Percentage of failed requests |
| `avg_latency_ms` | `double` | Mean response time (ms) |
| `p50_latency_ms` | `double` | Median latency (50th percentile) |
| `p95_latency_ms` | `double` | 95th percentile latency |
| `p99_latency_ms` | `double` | 99th percentile latency |
| `approx_unique_users` | `long` | Approximate distinct `user_id` count |

## How to Run

1. **Ensure Hadoop HDFS is running on `pipeline-net`:**
   ```bash
   docker compose -f docker-compose.hadoop.yml up -d
   ```

2. **Start the Spark container:**
   ```bash
   docker compose -f docker-compose.spark.yml up -d
   ```

3. **Submit the batch processing job:**
   ```bash
   docker exec -it spark-processor /opt/spark/bin/spark-submit --master local[*] /opt/spark/work-dir/scripts/spark_batch_processor.py
   ```

4. **Verify HDFS outputs:**
   ```bash
   docker exec -it namenode hdfs dfs -ls -R /processed_logs /aggregated_logs
   ```

## Environment Variables

| Variable | Default | Description |
| :--- | :--- | :--- |
| `RAW_JSON_PATH` | `hdfs://namenode:8020/raw_logs/*.json` | Input HDFS path for raw logs |
| `CLEAN_PARQUET_PATH` | `hdfs://namenode:8020/processed_logs` | Output HDFS path for cleaned Parquet |
| `METRICS_PARQUET_PATH` | `hdfs://namenode:8020/aggregated_logs` | Output HDFS path for aggregated metrics |
| `QUARANTINE_PARQUET_PATH` | `hdfs://namenode:8020/quarantine_logs` | Output HDFS path for rejected records |
| `SNOWFLAKE_URL` | *(optional)* | Snowflake account URL |
| `SNOWFLAKE_USER` | *(optional)* | Snowflake username |
| `SNOWFLAKE_PASSWORD` | *(optional)* | Snowflake password |
| `SNOWFLAKE_DB` | `LOGSTREAM_DB` | Target Snowflake database |
| `SNOWFLAKE_SCHEMA` | `PUBLIC` | Target Snowflake schema |
| `SNOWFLAKE_WAREHOUSE` | `COMPUTE_WH` | Target Snowflake warehouse |