"""LogStream ETL - Streamlit analytics dashboard (Snowflake: LOG_ANALYTICS_DB.MARTS).

Usage:
    pip install -r dashboard/requirements.txt
    streamlit run dashboard/app.py

Configuration (st.secrets first, then environment variables):

    # .streamlit/secrets.toml  (keep this file in .gitignore)
    [snowflake]
    account   = "<your_account_identifier>"
    user      = "<your_service_user>"
    password  = "<your_password>"
    warehouse = "COMPUTE_WH"          # optional
    role      = "<read_only_role>"    # optional but recommended

    # or environment variables
    SNOWFLAKE_ACCOUNT, SNOWFLAKE_USER, SNOWFLAKE_PASSWORD,
    SNOWFLAKE_WAREHOUSE, SNOWFLAKE_ROLE

Security note: the real protection is a dedicated Snowflake role that has
SELECT-only privileges on LOG_ANALYTICS_DB.MARTS. The SQL guard below is
only defense in depth.
"""

from __future__ import annotations

import os
import re
from typing import Any, Sequence

import pandas as pd
import plotly.express as px
import snowflake.connector
import streamlit as st
from snowflake.connector.errors import Error as SnowflakeError

st.set_page_config(
    page_title="LogStream Analytics",
    page_icon="📊",
    layout="wide",
    initial_sidebar_state="expanded",
)

KPI_TABLE = "LOG_ANALYTICS_DB.MARTS.MART_DAILY_SERVICE_KPIS"
FCT_TABLE = "LOG_ANALYTICS_DB.MARTS.FCT_LOG_EVENTS"

IDENTIFIER_PATTERN = re.compile(r"^[A-Za-z0-9_.-]+$")
_READ_ONLY = re.compile(r"^\s*\(?\s*(SELECT|WITH)\b", re.IGNORECASE)
_FORBIDDEN = re.compile(
    r"\b(INSERT|UPDATE|DELETE|DROP|TRUNCATE|ALTER|CREATE|MERGE|COPY|GRANT)\b",
    re.IGNORECASE,
)


class DashboardError(Exception):
    """User-facing configuration or validation error (never cached)."""


# ---------------------------------------------------------------------------
# Configuration & connection
# ---------------------------------------------------------------------------
def _get_config(key: str, default: str | None = None) -> str | None:
    """Read a setting from st.secrets['snowflake'] first, then SNOWFLAKE_<KEY>."""
    try:
        value = st.secrets.get("snowflake", {}).get(key.lower())
        if value is not None and str(value).strip():
            return str(value).strip()
    except Exception:
        # st.secrets raises when no secrets.toml exists; fall back to env vars.
        pass
    env_value = os.getenv(f"SNOWFLAKE_{key.upper()}")
    return env_value.strip() if env_value and env_value.strip() else default


def _require_identifier(name: str, value: str | None) -> str:
    if not value or not IDENTIFIER_PATTERN.match(value):
        raise DashboardError(f"Invalid or missing Snowflake {name} setting.")
    return value


def _is_read_only_select(sql: str) -> bool:
    """Defense in depth: allow only SELECT / WITH statements without DML or DDL keywords."""
    return bool(_READ_ONLY.match(sql)) and not _FORBIDDEN.search(sql)


@st.cache_resource(
    show_spinner="Connecting to Snowflake...",
    validate=lambda conn: not conn.is_closed(),
)
def get_conn() -> snowflake.connector.SnowflakeConnection:
    """Shared Snowflake connection; transparently recreated if the session closes."""
    user = _get_config("USER")
    password = _get_config("PASSWORD")
    if not user or not password:
        raise DashboardError(
            "Missing Snowflake credentials. Set them in .streamlit/secrets.toml "
            "([snowflake] section) or via SNOWFLAKE_USER / SNOWFLAKE_PASSWORD."
        )

    conn_kwargs: dict[str, Any] = {
        "account": _require_identifier("ACCOUNT", _get_config("ACCOUNT")),
        "user": user,
        "password": password,
        "warehouse": _require_identifier("WAREHOUSE", _get_config("WAREHOUSE", "COMPUTE_WH")),
        "database": "LOG_ANALYTICS_DB",
        "schema": "MARTS",
        "login_timeout": 15,
        "network_timeout": 30,
        "client_session_keep_alive": True,
        "session_parameters": {
            "QUERY_TAG": "logstream_streamlit_dashboard",
            "STATEMENT_TIMEOUT_IN_SECONDS": 60,
        },
    }
    role = _get_config("ROLE")
    if role:
        conn_kwargs["role"] = _require_identifier("ROLE", role)

    try:
        return snowflake.connector.connect(**conn_kwargs)
    except SnowflakeError as exc:
        # Do not leak connection metadata to the UI.
        raise DashboardError(
            f"Unable to connect to Snowflake ({type(exc).__name__}). "
            "Verify credentials, role and network access."
        ) from exc


# ---------------------------------------------------------------------------
# Query layer
# ---------------------------------------------------------------------------
def _coerce_numeric(df: pd.DataFrame) -> pd.DataFrame:
    """Snowflake returns NUMBER columns as Decimal (object dtype); convert them to numeric."""
    for col in df.columns:
        if df[col].dtype == object:
            try:
                df[col] = pd.to_numeric(df[col])
            except (ValueError, TypeError):
                pass  # text or date column
    return df


@st.cache_data(ttl=300, show_spinner=False)
def _fetch(sql: str, params: tuple[Any, ...]) -> pd.DataFrame:
    """Cached query execution. Raises on failure, so errors are never cached."""
    if not _is_read_only_select(sql):
        raise DashboardError("Blocked non-read-only SQL statement.")
    cur = get_conn().cursor()
    try:
        cur.execute(sql, params)
        cols = [c[0] for c in cur.description]
        df = pd.DataFrame(cur.fetchall(), columns=cols)
    finally:
        cur.close()
    return _coerce_numeric(df)


def query(sql: str, params: tuple[Any, ...] = ()) -> pd.DataFrame:
    """Run a parameterized read-only query; show a clean error and stop on failure."""
    try:
        return _fetch(sql, params)
    except DashboardError as exc:
        st.error(str(exc))
        st.stop()
    except SnowflakeError as exc:
        st.error(f"Query failed ({type(exc).__name__}). Check warehouse status and permissions.")
        st.stop()


def build_in_clause(
    column: str, selected: Sequence[str], universe: Sequence[str]
) -> tuple[str, tuple[str, ...]]:
    """Parameterized IN clause; skipped entirely when everything is selected."""
    if not selected or len(selected) == len(universe):
        return "", ()
    placeholders = ", ".join(["%s"] * len(selected))
    return f" AND {column} IN ({placeholders})", tuple(selected)


# ---------------------------------------------------------------------------
# Header & sidebar filters
# ---------------------------------------------------------------------------
st.title("📊 LogStream — Server Logs Analytics")
st.caption("Operational observability powered by Snowflake MARTS (`LOG_ANALYTICS_DB.MARTS`)")

st.sidebar.header("Filters")

bounds = query(f"SELECT MIN(EVENT_DATE) AS D0, MAX(EVENT_DATE) AS D1 FROM {KPI_TABLE}")
d0, d1 = bounds.loc[0, "D0"], bounds.loc[0, "D1"]
if pd.isna(d0) or pd.isna(d1):
    st.warning("MART_DAILY_SERVICE_KPIS is currently empty. Run the ETL pipeline first.")
    st.stop()

picked = st.sidebar.date_input("Date Range", value=(d0, d1), min_value=d0, max_value=d1)
start_date, end_date = (
    (picked[0], picked[1]) if isinstance(picked, (list, tuple)) and len(picked) == 2 else (d0, d1)
)

all_services = query(f"SELECT DISTINCT SERVICE FROM {KPI_TABLE} ORDER BY 1")["SERVICE"].dropna().tolist()
selected_services = st.sidebar.multiselect("Services", options=all_services, default=all_services)

all_platforms = (
    query(f"SELECT DISTINCT PLATFORM FROM {FCT_TABLE} WHERE PLATFORM IS NOT NULL ORDER BY 1")["PLATFORM"]
    .dropna()
    .tolist()
)
selected_platforms = st.sidebar.multiselect(
    "Platforms",
    options=all_platforms,
    default=all_platforms,
    help="Applies to the event-level charts only. The KPI cards come from the daily mart, "
    "which has no platform dimension.",
)

min_requests = st.sidebar.number_input(
    "Min requests for error-rate ranking",
    min_value=1,
    value=50,
    step=10,
    help="Hides low-traffic endpoints whose error rate is statistically noisy.",
)

if st.sidebar.button("Refresh Data Cache", width="stretch"):
    st.cache_data.clear()
    st.rerun()

st.sidebar.divider()
st.sidebar.caption(f"Available range: {d0} to {d1}")
st.sidebar.caption("Query cache TTL: 5 min")

if not selected_services or not selected_platforms:
    st.info("Select at least one Service and one Platform from the sidebar.")
    st.stop()

# When every option is selected, skip the IN filter entirely so rows with a
# NULL service or platform are counted too. A `SERVICE IN (...)` list never
# matches NULL, which silently under-counted the KPI cards.
svc_clause, svc_params = (
    ("", ())
    if set(selected_services) >= set(all_services)
    else build_in_clause("SERVICE", selected_services, all_services)
)
plat_clause, plat_params = (
    ("", ())
    if set(selected_platforms) >= set(all_platforms)
    else build_in_clause("PLATFORM", selected_platforms, all_platforms)
)

kpi_where = f"WHERE EVENT_DATE BETWEEN %s AND %s{svc_clause}"
kpi_params = (start_date, end_date, *svc_params)

fct_where = f"WHERE EVENT_DATE BETWEEN %s AND %s{svc_clause}{plat_clause}"
fct_params = (start_date, end_date, *svc_params, *plat_params)

# ---------------------------------------------------------------------------
# Executive KPI cards (weighted by request volume)
# ---------------------------------------------------------------------------
kpi_row = query(
    f"""
    SELECT
        SUM(TOTAL_REQUESTS) AS TOTAL,
        SUM(ERROR_REQUESTS) AS ERRORS,
        100.0 * SUM(ERROR_REQUESTS) / NULLIF(SUM(TOTAL_REQUESTS), 0) AS ERR_PCT,
        SUM(AVG_RESPONSE_TIME_MS * TOTAL_REQUESTS) / NULLIF(SUM(TOTAL_REQUESTS), 0) AS AVG_MS,
        MAX(MAX_RESPONSE_TIME_MS) AS MAX_MS
    FROM {KPI_TABLE}
    {kpi_where}
    """,
    kpi_params,
).iloc[0]

total_requests = int(kpi_row["TOTAL"]) if pd.notna(kpi_row["TOTAL"]) else 0
if total_requests == 0:
    st.info("No log records match the selected date range and filters.")
    st.stop()

err_pct = float(kpi_row["ERR_PCT"]) if pd.notna(kpi_row["ERR_PCT"]) else 0.0
avg_ms = float(kpi_row["AVG_MS"]) if pd.notna(kpi_row["AVG_MS"]) else 0.0
max_ms = float(kpi_row["MAX_MS"]) if pd.notna(kpi_row["MAX_MS"]) else 0.0

c1, c2, c3, c4 = st.columns(4)
c1.metric("Total Requests", f"{total_requests:,}")
c2.metric("Overall Error Rate", f"{err_pct:.2f}%")
c3.metric("Weighted Avg Latency", f"{avg_ms:.0f} ms")
c4.metric("Peak Latency", f"{max_ms:.0f} ms")

if len(selected_platforms) < len(all_platforms):
    st.caption(
        "ℹ️ KPI cards and the service/endpoint section use the daily mart, which has no "
        "platform dimension, so they ignore the Platform filter."
    )

st.divider()

# ---------------------------------------------------------------------------
# Latency tiers & HTTP status classes
# ---------------------------------------------------------------------------
left, right = st.columns(2)

lat_df = query(
    f"SELECT LATENCY_TIER, COUNT(*) AS N FROM {FCT_TABLE} {fct_where} GROUP BY 1",
    fct_params,
)
left.subheader("Latency Tier Distribution")
if lat_df.empty:
    left.info("No data for the selected filters.")
else:
    lat_df["LATENCY_TIER"] = pd.Categorical(
        lat_df["LATENCY_TIER"], categories=["fast", "normal", "slow"], ordered=True
    )
    fig_lat = px.bar(
        lat_df.sort_values("LATENCY_TIER"),
        x="LATENCY_TIER",
        y="N",
        text_auto=True,
        color="LATENCY_TIER",
        color_discrete_map={"fast": "#2ecc71", "normal": "#3498db", "slow": "#e74c3c"},
        labels={"LATENCY_TIER": "Latency Tier", "N": "Requests"},
    )
    fig_lat.update_layout(showlegend=False, margin=dict(t=20, b=20))
    left.plotly_chart(fig_lat, width="stretch")

sc_df = query(
    f"SELECT STATUS_CLASS, COUNT(*) AS N FROM {FCT_TABLE} {fct_where} GROUP BY 1 ORDER BY 1",
    fct_params,
)
right.subheader("HTTP Status Class Breakdown")
if sc_df.empty:
    right.info("No data for the selected filters.")
else:
    fig_sc = px.pie(
        sc_df,
        names="STATUS_CLASS",
        values="N",
        hole=0.45,
        labels={"STATUS_CLASS": "Status Class", "N": "Requests"},
    )
    fig_sc.update_layout(margin=dict(t=20, b=20))
    right.plotly_chart(fig_sc, width="stretch")

# ---------------------------------------------------------------------------
# Services & endpoints
# ---------------------------------------------------------------------------
st.subheader("Services & Endpoints: Traffic vs. Error Rate")
se_df = query(
    f"""
    SELECT
        SERVICE,
        ENDPOINT,
        SUM(TOTAL_REQUESTS) AS TOTAL_REQUESTS,
        SUM(ERROR_REQUESTS) AS ERROR_REQUESTS,
        100.0 * SUM(ERROR_REQUESTS) / NULLIF(SUM(TOTAL_REQUESTS), 0) AS ERROR_RATE_PCT
    FROM {KPI_TABLE}
    {kpi_where}
    GROUP BY SERVICE, ENDPOINT
    """,
    kpi_params,
)

by_service = se_df.groupby("SERVICE", as_index=False)[["TOTAL_REQUESTS", "ERROR_REQUESTS"]].sum()
totals = by_service["TOTAL_REQUESTS"].astype(float)
by_service["ERROR_RATE_PCT"] = (
    100.0 * by_service["ERROR_REQUESTS"].astype(float) / totals.where(totals > 0)
).fillna(0.0)

col_a, col_b = st.columns(2)
col_a.plotly_chart(
    px.bar(
        by_service.sort_values("TOTAL_REQUESTS"),
        x="TOTAL_REQUESTS",
        y="SERVICE",
        orientation="h",
        text_auto=True,
        title="Total Requests by Service",
        labels={"TOTAL_REQUESTS": "Requests", "SERVICE": "Service"},
    ),
    width="stretch",
)
col_b.plotly_chart(
    px.bar(
        by_service.sort_values("ERROR_RATE_PCT"),
        x="ERROR_RATE_PCT",
        y="SERVICE",
        orientation="h",
        text_auto=".2f",
        title="Error Rate by Service (%)",
        labels={"ERROR_RATE_PCT": "Error Rate (%)", "SERVICE": "Service"},
    ),
    width="stretch",
)

top_endpoints = se_df.sort_values("TOTAL_REQUESTS", ascending=False).head(10)
worst_endpoints = (
    se_df[se_df["TOTAL_REQUESTS"] >= min_requests]
    .sort_values("ERROR_RATE_PCT", ascending=False)
    .head(10)
)

t1, t2 = st.columns(2)
t1.markdown("**Top 10 Most Requested Endpoints**")
t1.dataframe(top_endpoints, hide_index=True, width="stretch")
t2.markdown(f"**Top 10 Highest Error-Rate Endpoints** (≥ {int(min_requests):,} requests)")
t2.dataframe(worst_endpoints, hide_index=True, width="stretch")

# ---------------------------------------------------------------------------
# Error types
# ---------------------------------------------------------------------------
st.subheader("Error Types Distribution")
et_df = query(
    f"""
    SELECT ERROR_TYPE, COUNT(*) AS N
    FROM {FCT_TABLE}
    {fct_where} AND ERROR_TYPE IS NOT NULL
    GROUP BY 1
    ORDER BY 2 DESC
    """,
    fct_params,
)
if et_df.empty:
    st.info("No application error types recorded for the selected filters.")
else:
    st.plotly_chart(
        px.bar(
            et_df,
            x="ERROR_TYPE",
            y="N",
            text_auto=True,
            labels={"ERROR_TYPE": "Error Type", "N": "Occurrences"},
        ),
        width="stretch",
    )

# ---------------------------------------------------------------------------
# Hourly traffic by platform
# ---------------------------------------------------------------------------
st.subheader("Traffic Volume by Hour & Platform")
hp_df = query(
    f"""
    SELECT EVENT_HOUR, PLATFORM, COUNT(*) AS N
    FROM {FCT_TABLE}
    {fct_where}
    GROUP BY 1, 2
    ORDER BY 1
    """,
    fct_params,
)
if hp_df.empty:
    st.info("No traffic data for the selected filters.")
else:
    h1, h2 = st.columns(2)
    h1.plotly_chart(
        px.bar(
            hp_df,
            x="EVENT_HOUR",
            y="N",
            color="PLATFORM",
            barmode="stack",
            title="Hourly Requests by Platform",
            labels={"EVENT_HOUR": "Hour of Day (0-23)", "N": "Requests", "PLATFORM": "Platform"},
        ),
        width="stretch",
    )
    plat_df = hp_df.groupby("PLATFORM", as_index=False)["N"].sum()
    h2.plotly_chart(
        px.pie(
            plat_df,
            names="PLATFORM",
            values="N",
            hole=0.45,
            title="Platform Share",
            labels={"PLATFORM": "Platform", "N": "Requests"},
        ),
        width="stretch",
    )
