# Stage 7 — Business Intelligence & Interactive Dashboards

This module delivers the analytics presentation layer connected directly to Snowflake `LOG_ANALYTICS_DB.MARTS` via a dedicated least-privilege read-only role (`DASHBOARD_READER` / `DASHBOARD_USER`).

---

## Dashboard Components

| Tool | File / Path | Description |
|---|---|---|
| **Streamlit Web App** | `dashboard/app.py` | Interactive Python web application for real-time filtering, KPI tracking, and latency/error analysis. |
| **Power BI Desktop** | `dashboard/log_analytics.pbix` | Executive BI report connected to Snowflake marts for multi-page operational analytics. |
| **Dependencies** | `dashboard/requirements.txt` | Python packages required to run the Streamlit dashboard (`streamlit`, `snowflake-connector-python`, `pandas`, `plotly`). |

---

## Key Analytics & KPIs Visualized

- **Traffic Overview:** Total requests (`500,000+` events), active services, and endpoint distribution over time.
- **Reliability & Errors:** Overall error rate (`error_rate_pct`), HTTP status breakdown (`2xx`, `4xx`, `5xx`), and top failing endpoints.
- **Latency Performance:** Average and maximum response times (`avg_response_time_ms`, `max_response_time_ms`) and latency tier classifications.

---

## Quick Start & Setup

### 1. Streamlit Web Application
```bash
cp .streamlit/secrets.toml.example .streamlit/secrets.toml
# Configure DASHBOARD_USER read-only credentials in .streamlit/secrets.toml
pip install -r dashboard/requirements.txt
streamlit run dashboard/app.py
```
Access the dashboard at `http://localhost:8501`.

### 2. Power BI Desktop Report
1. Open `dashboard/log_analytics.pbix` in **Power BI Desktop**.
2. Refresh data sources and authenticate using the `DASHBOARD_USER` read-only account.

---

## Dashboard Preview

![BI Dashboards Overview](docs/screenshots/stage7_dashboards/bi_dashboard_overview.png)