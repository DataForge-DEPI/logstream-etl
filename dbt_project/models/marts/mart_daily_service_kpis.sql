{{ config(materialized='table') }}

select
    event_date,
    service,
    endpoint,
    count(*) as total_requests,
    count_if(is_error) as error_requests,
    round(100.0 * count_if(is_error) / nullif(count(*), 0), 2) as error_rate_pct,
    round(avg(response_time_ms), 2) as avg_response_time_ms,
    round(max(response_time_ms), 2) as max_response_time_ms,
    count(distinct user_id) as unique_users,
    current_timestamp()::timestamp_ntz as dbt_updated_at
from {{ ref('stg_processed_logs') }}
group by event_date, service, endpoint
