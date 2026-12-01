{{ config(materialized='table') }}

select
    event_ts,
    event_date,
    event_hour,
    service,
    endpoint,
    status_code,
    status_class,
    is_error,
    response_time_ms,
    latency_tier,
    error_type,
    platform,
    user_id,
    loaded_at
from {{ ref('stg_processed_logs') }}
