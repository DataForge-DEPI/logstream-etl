with source_logs as (
    select * from {{ source('raw', 'aggregated_logs') }}
)

select
    cast(event_date as date) as event_date,
    nullif(lower(trim(cast(service as varchar))), '') as service,
    nullif(trim(cast(endpoint as varchar)), '') as endpoint,
    cast(total_requests as number(18, 0)) as total_requests,
    cast(error_requests as number(18, 0)) as error_requests,
    cast(error_rate_pct as float) as error_rate_pct,
    cast(avg_response_time_ms as float) as avg_response_time_ms,
    cast(max_response_time_ms as float) as max_response_time_ms,
    cast(loaded_at as timestamp_ntz) as loaded_at
from source_logs
