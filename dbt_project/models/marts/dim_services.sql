{{ config(materialized='table') }}

select
    row_number() over (order by service, endpoint) as service_key,
    service,
    endpoint
from (
    select distinct service, endpoint
    from {{ ref('stg_processed_logs') }}
    where service is not null and endpoint is not null
)
