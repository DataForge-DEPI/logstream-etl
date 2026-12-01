# LogStream ETL — Stage 5: dbt Analytics Engineering

## What this delivery contains

This dbt project reads the two Stage 4 tables in `LOG_ANALYTICS_DB.RAW`, standardizes them in `STAGING`, and creates analytics models in `MARTS` for downstream Airflow and BI use.

- `stg_processed_logs` and `stg_aggregated_logs`: views in `STAGING`.
- `dim_services`, `fct_log_events`, and `mart_daily_service_kpis`: tables in `MARTS`.
- YAML source definitions, column descriptions, and data quality tests are included.

The `macros/generate_schema_name.sql` macro ensures dbt uses the requested schema names exactly (`STAGING`, `MARTS`). dbt's default behavior appends a custom schema to the profile schema, which would otherwise produce a different name.

## Requirements

- Python 3.10 or newer.
- `dbt-core` and `dbt-snowflake` installed in the active Python environment.
- Access to the Snowflake account and Stage 4 tables described above.

Install dependencies:

```powershell
python -m pip install dbt-core dbt-snowflake
```

## Configure Snowflake credentials safely

1. Copy `dbt_project/profiles.yml.example` to the dbt user config directory as `profiles.yml` (usually `$HOME\.dbt\profiles.yml`).
2. Set credentials in the shell. Do not put the password in Git or in this delivery archive.

```powershell
$env:SNOWFLAKE_USER = "<your Snowflake user>"
$env:SNOWFLAKE_PASSWORD = Read-Host "Snowflake password"
$env:SNOWFLAKE_ROLE = "<role granted to your account>"
```

The role in the example is a configurable placeholder setting. Use only the role approved for your own connection. The password must remain local and should be rotated if it has already been shared in an unsafe place.

## Run from the project directory

```powershell
Set-Location .\dbt_project
dbt debug
dbt run
dbt test
```

`dbt debug` checks the project and connection. `dbt run` builds the views and tables. `dbt test` runs the declared quality checks. A successful run against Snowflake is not asserted by this source package; capture terminal output and verify the resulting relations in Snowflake after running it with valid credentials.

## Models

| Model | Materialization | Schema | Purpose |
|---|---|---|---|
| `stg_processed_logs` | View | `STAGING` | Casts raw fields, normalizes service and endpoint text, derives status class from HTTP status code, classifies latency as fast (<200 ms), normal (200–999 ms), or slow (>=1000 ms), derives a fallback error flag, and fills missing platform with `unknown`. |
| `stg_aggregated_logs` | View | `STAGING` | Types and normalizes the daily aggregate source. |
| `dim_services` | Table | `MARTS` | Unique service and endpoint pairs with a generated key. |
| `fct_log_events` | Table | `MARTS` | Event-level fact rows with request, status, latency, and user attributes. |
| `mart_daily_service_kpis` | Table | `MARTS` | Daily request counts, error rates, response time metrics, and distinct users by service and endpoint. |

## Handoff notes

`mart_daily_service_kpis` is computed from event-level logs so its counts and response-time metrics share one source of truth. `stg_aggregated_logs` is retained as a documented and tested view of the Stage 4 Gold input. The run commands above are the intended sequence for local execution; record the actual dbt version and successful outputs when you run them.


