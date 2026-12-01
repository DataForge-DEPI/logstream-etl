with source_logs as (
    select * from {{ source('raw', 'processed_logs') }}
)

select
    cast(event_ts as timestamp_ntz) as event_ts,
    cast(event_date as date) as event_date,
    cast(event_hour as number(2, 0)) as event_hour,
    nullif(lower(trim(cast(service as varchar))), '') as service,
    nullif(trim(cast(endpoint as varchar)), '') as endpoint,
    cast(status_code as number(4, 0)) as status_code,
    case
        when cast(status_code as number(4, 0)) between 200 and 299 then '2xx'
        when cast(status_code as number(4, 0)) between 300 and 399 then '3xx'
        when cast(status_code as number(4, 0)) between 400 and 499 then '4xx'
        when cast(status_code as number(4, 0)) between 500 and 599 then '5xx'
        else 'Other'
    end as status_class,
    coalesce(cast(is_error as boolean), cast(status_code as number(4, 0)) >= 400) as is_error,
    cast(response_time_ms as float) as response_time_ms,
    case
        when cast(response_time_ms as float) < 200 then 'fast'
        when cast(response_time_ms as float) < 1000 then 'normal'
        else 'slow'
    end as latency_tier,
    nullif(trim(cast(error_type as varchar)), '') as error_type,
    coalesce(nullif(trim(cast(platform as varchar)), ''), 'unknown') as platform,
    nullif(trim(cast(user_id as varchar)), '') as user_id,
    cast(loaded_at as timestamp_ntz) as loaded_at
from source_logs
