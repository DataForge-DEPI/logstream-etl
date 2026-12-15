"""LogStream ETL - Streamlit analytics dashboard (Snowflake: LOG_ANALYTICS_DB.MARTS).

Usage:
    pip install -r dashboard/requirements.txt
    streamlit run dashboard/app.py

Configuration (st.secrets first, then environment variables):

    # .streamlit/secrets.toml (keep this file in .gitignore)
    [snowflake]
    account = "<your_account_identifier>"
    user = "<your_service_user>"
    password = "<your_password>"
    warehouse = "COMPUTE_WH"          # optional
    role = "<read_only_role>"         # optional but recommended

    # or environment variables
    SNOWFLAKE_ACCOUNT, SNOWFLAKE_USER, SNOWFLAKE_PASSWORD,
    SNOWFLAKE_WAREHOUSE, SNOWFLAKE_ROLE

Security note: the real protection is a dedicated Snowflake role that has
SELECT-only privileges on LOG_ANALYTICS_DB.MARTS. The SQL guard below is
only defense in depth.
"""

from __future__ import annotations

import html as _html
import os
import re
from typing import Any, Sequence

import pandas as pd
import plotly.graph_objects as go
import snowflake.connector
import streamlit as st
from plotly.subplots import make_subplots
from snowflake.connector.errors import Error as SnowflakeError

# ---------------------------------------------------------------------------
# Palette (Deep Teal, same family as the project deck)
# ---------------------------------------------------------------------------
INK = "#E9EFF5"
INK_2 = "#A9B7C4"
MUTED = "#6E8092"
ACCENT = "#2DD4BF"
ACCENT_DIM = "rgba(45,212,191,0.20)"
DANGER = "#F0715E"
WARN = "#E0B457"
SLATE = "#6C8CA6"
SAND = "#B08968"
PANEL = "#101720"

STATUS_COLORS = {
    "2xx": ACCENT,
    "3xx": SLATE,
    "4xx": WARN,
    "5xx": DANGER,
}
TIER_COLORS = {"fast": ACCENT, "normal": SLATE, "slow": DANGER}
PLATFORM_COLORS = [ACCENT, SLATE, SAND, "#8E7CC3", "#7FB069"]

PLOT_CONFIG = {"displayModeBar": False, "responsive": True}

CSS = """
<style>
@import url('https://fonts.googleapis.com/css2?family=Inter:wght@300;400;500;600&family=Instrument+Serif:ital@0;1&family=IBM+Plex+Mono:wght@400;500&display=swap');

:root{
  --bg:#080B0F; --bg2:#0B1015; --panel:#101720; --panel2:#0D141B;
  --line:rgba(255,255,255,0.085); --line2:rgba(255,255,255,0.045);
  --ink:#E9EFF5; --ink2:#A9B7C4; --muted:#6E8092;
  --accent:#2DD4BF; --danger:#F0715E; --warn:#E0B457;
  --sans:'Inter',-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,sans-serif;
  --serif:'Instrument Serif',Georgia,'Times New Roman',serif;
  --mono:'IBM Plex Mono',ui-monospace,SFMono-Regular,Menlo,monospace;
}

/* ---------- shell ---------- */
.stApp{
  background:
    radial-gradient(1100px 520px at 12% -12%, rgba(45,212,191,0.07), transparent 62%),
    radial-gradient(900px 480px at 92% -6%, rgba(108,140,166,0.06), transparent 60%),
    var(--bg);
  color:var(--ink);
}
.stApp, .stApp p, .stApp li, .stApp label, .stApp input, .stApp textarea, .stApp button,
.stApp h1, .stApp h2, .stApp h3, .stApp h4, .stApp h5, .stApp h6,
.stApp [data-testid="stMarkdownContainer"]{ font-family:var(--sans); }
header[data-testid="stHeader"]{ background:transparent; height:0; }
[data-testid="stToolbar"], [data-testid="stDecoration"], [data-testid="stStatusWidget"]{ display:none; }
#MainMenu{ visibility:hidden; }
footer{ visibility:hidden; }
.block-container{ padding-top:2.6rem; padding-bottom:4rem; max-width:1340px; }
[data-testid="stVerticalBlock"]{ gap:0.55rem; }
hr{ border-color:var(--line); }

/* ---------- sidebar ---------- */
[data-testid="stSidebar"]{
  background:var(--bg2);
  border-right:1px solid var(--line);
  min-width:312px; max-width:312px;
}
[data-testid="stSidebar"] > div{ background:transparent; }
[data-testid="stSidebarContent"]{ padding:0 14px !important; }
[data-testid="stSidebarUserContent"]{ padding:20px 6px 28px !important; }
[data-testid="stSidebarHeader"]{ padding:0.4rem 0.6rem 0; }

.ls-brandbar{ display:flex; align-items:center; gap:11px; padding-bottom:16px;
  border-bottom:1px solid var(--line); margin-bottom:18px; }
.ls-brandbar .mark{
  width:34px; height:34px; flex:0 0 34px; display:grid; place-items:center;
  border:1px solid rgba(45,212,191,0.45); border-radius:3px;
  background:rgba(45,212,191,0.08); color:var(--accent);
  font-family:var(--mono); font-size:12px; letter-spacing:0.06em;
}
.ls-brandbar .nm{ font-size:14px; font-weight:500; letter-spacing:-0.01em; color:var(--ink); line-height:1.2; }
.ls-brandbar .sb{ font-family:var(--mono); font-size:9.5px; letter-spacing:0.14em;
  text-transform:uppercase; color:var(--muted); margin-top:4px; }

.ls-flabel{ font-family:var(--mono); font-size:9.5px; letter-spacing:0.18em;
  text-transform:uppercase; color:var(--muted); margin:2px 0 10px; }

[data-testid="stSidebar"] [data-testid="stWidgetLabel"] p{
  font-size:11.5px; letter-spacing:0.02em; color:var(--ink2); font-weight:400;
}
[data-testid="stSidebar"] [data-testid="stCaptionContainer"] p{ font-size:11px; color:var(--muted); }
[data-testid="stSidebar"] hr{ margin:14px 0; }

/* widget surfaces, so they sit on the dark canvas */
[data-baseweb="input"], [data-baseweb="base-input"], [data-baseweb="input"] > div,
[data-baseweb="select"] > div, [data-testid="stNumberInput"] input,
[data-testid="stDateInput"] input{
  background:var(--panel) !important;
  border-color:var(--line) !important;
  color:var(--ink) !important;
  border-radius:3px !important;
  font-size:12.5px !important;
}
[data-testid="stDateInputField"]{
  background:var(--panel) !important;
  border:1px solid var(--line) !important;
  border-radius:3px !important;
  padding:4px 6px !important;
}
[data-testid="stDateInputField"] *{ background:transparent !important; color:var(--ink) !important; }
[data-testid="stDateInputField"] svg{ color:var(--muted) !important; fill:var(--muted) !important; }
[data-testid="stDateInputField"]:focus-within, [data-baseweb="input"]:focus-within,
[data-baseweb="select"] > div:focus-within{
  border-color:rgba(45,212,191,0.55) !important;
  box-shadow:0 0 0 1px rgba(45,212,191,0.18) !important;
}
[data-testid="stNumberInput"] button, [data-testid="stNumberInputStepUp"],
[data-testid="stNumberInputStepDown"]{
  background:var(--panel) !important; color:var(--ink2) !important;
  border-color:var(--line) !important;
}
[data-testid="stNumberInput"] button:hover{ color:var(--accent) !important; }
[data-testid="stSidebar"] .stMultiSelect, [data-testid="stSidebar"] .stDateInput,
[data-testid="stSidebar"] .stNumberInput{ width:100% !important; }
[data-testid="stMultiSelect"] div[role="group"]{
  width:100% !important; box-sizing:border-box !important;
}
[data-testid="stDateInputField"]{
  width:100% !important; box-sizing:border-box !important; font-size:11.5px !important;
}
[data-testid="stDateInputField"] [role="spinbutton"],
[data-testid="stDateInputField"] span{ font-size:11.5px !important; letter-spacing:0 !important; }
[data-testid="stNumberInputContainer"]{
  background:var(--panel) !important; border:1px solid var(--line) !important;
  border-radius:3px !important; overflow:hidden;
}
[data-testid="stNumberInputContainer"] input{
  background:transparent !important; color:var(--ink) !important; font-size:12.5px !important;
}
[data-testid="stNumberInputContainer"] button{
  background:transparent !important; border:none !important; color:var(--ink2) !important;
}
[data-testid="stNumberInputContainer"] button:hover{ color:var(--accent) !important; }
[data-testid="stSidebar"] [data-testid="stWidgetLabel"] p{ font-size:11.5px !important; }
[data-testid="stMultiSelect"] div[data-rac],
[data-testid="stMultiSelectTagsContainer"],
[data-testid="stMultiSelect"] div[role="group"]{
  background:var(--panel) !important;
  border-color:var(--line) !important;
  border-radius:3px !important;
}
[data-testid="stMultiSelectTagsContainer"]{
  max-height:none !important; overflow:visible !important;
}
[data-testid="stMultiSelect"] [data-tag]{
  background:rgba(45,212,191,0.12) !important;
  border:1px solid rgba(45,212,191,0.26) !important;
  border-radius:2px !important;
  color:var(--accent) !important;
  font-size:11px !important; letter-spacing:0.01em;
  padding:2px 5px !important; margin:2px 3px 2px 0 !important;
}
[data-testid="stMultiSelect"] [data-tag] span,
[data-testid="stMultiSelect"] [data-tag] button,
[data-testid="stMultiSelect"] [data-tag] svg{ color:var(--accent) !important; background:transparent !important; }
[data-testid="stMultiSelect"] input{ color:var(--ink) !important; }
[data-baseweb="popover"] [data-baseweb="menu"], [data-baseweb="popover"] ul,
[data-baseweb="calendar"], [data-baseweb="datepicker"]{
  background:var(--panel) !important; border-color:var(--line) !important;
}
[data-baseweb="menu"] li{ color:var(--ink2) !important; font-size:12.5px !important; }
[data-baseweb="calendar"] *{ color:var(--ink2) !important; }
[data-baseweb="calendar"] [aria-selected="true"], [data-baseweb="calendar"] [aria-current="date"]{
  background:rgba(45,212,191,0.18) !important; color:var(--ink) !important;
}
.stButton button, [data-testid="stBaseButton-secondary"]{
  background:transparent !important; border:1px solid var(--line) !important;
  color:var(--ink2) !important; border-radius:3px !important;
  font-family:var(--mono) !important; font-size:10.5px !important;
  letter-spacing:0.12em; text-transform:uppercase; padding:8px 10px !important;
  transition:all .15s ease;
}
.stButton button:hover, [data-testid="stBaseButton-secondary"]:hover{
  border-color:rgba(45,212,191,0.5) !important; color:var(--accent) !important;
  background:rgba(45,212,191,0.06) !important;
}

/* ---------- header ---------- */
.ls-top{ display:flex; align-items:flex-end; justify-content:space-between; gap:28px;
  padding-bottom:20px; border-bottom:1px solid var(--line); margin-bottom:26px; }
.ls-kicker{ display:flex; align-items:center; gap:8px; font-family:var(--mono);
  font-size:10px; letter-spacing:0.20em; text-transform:uppercase; color:var(--accent); }
.ls-kicker .dot{ width:5px; height:5px; border-radius:50%; background:var(--accent);
  box-shadow:0 0 10px rgba(45,212,191,0.9); }
h1.ls-title{ font-family:var(--serif) !important; font-weight:400; font-size:50px;
  line-height:1.0; letter-spacing:-0.015em; color:var(--ink); margin:12px 0 10px; }
.ls-sub{ font-size:12.5px; color:var(--ink2); letter-spacing:0.01em; }
.ls-sub b{ color:var(--ink); font-weight:500; font-variant-numeric:tabular-nums; }
.ls-aside{ text-align:right; flex:0 0 auto; padding-bottom:4px; }
.ls-pill{ display:inline-block; border:1px solid var(--line); background:var(--panel);
  border-radius:2px; padding:8px 12px; font-family:var(--mono); font-size:11px;
  letter-spacing:0.06em; color:var(--ink); }
.ls-pillsub{ font-family:var(--mono); font-size:9.5px; letter-spacing:0.12em;
  text-transform:uppercase; color:var(--muted); margin-top:9px; }

/* ---------- KPI strip ---------- */
.ls-kpis{ display:grid; grid-template-columns:repeat(4,minmax(0,1fr)); gap:1px;
  background:var(--line); border:1px solid var(--line); border-radius:3px;
  overflow:hidden; margin:0 0 8px; }
.ls-kpi{ background:var(--panel); padding:17px 19px 15px; position:relative; }
.ls-kpi::before{ content:""; position:absolute; left:0; top:0; width:100%; height:2px;
  background:linear-gradient(90deg, rgba(45,212,191,0.95), rgba(45,212,191,0.05)); }
.ls-kpi .k{ font-family:var(--mono); font-size:9.5px; letter-spacing:0.16em;
  text-transform:uppercase; color:var(--muted); }
.ls-kpi .v{ font-size:33px; font-weight:500; letter-spacing:-0.025em; line-height:1.1;
  margin-top:11px; color:var(--ink); font-variant-numeric:tabular-nums; }
.ls-kpi .v small{ font-size:14px; font-weight:400; letter-spacing:0; color:var(--ink2); margin-left:5px; }
.ls-kpi .n{ font-size:11px; color:var(--muted); margin-top:9px; line-height:1.35; }
.ls-kpi.alert::before{ background:linear-gradient(90deg, rgba(240,113,94,0.9), rgba(240,113,94,0)); }
.ls-kpi.alert .v{ color:var(--danger); }

/* ---------- section heads ---------- */
.ls-sec{ display:flex; align-items:baseline; gap:13px; margin:36px 0 14px;
  padding-bottom:9px; border-bottom:1px solid var(--line); }
.ls-sec .num{ font-family:var(--mono); font-size:10px; letter-spacing:0.12em; color:var(--accent); }
.ls-sec .ttl{ font-family:var(--serif) !important; font-size:23px; line-height:1.1;
  color:var(--ink); letter-spacing:0; }
.ls-sec .note{ margin-left:auto; font-family:var(--mono); font-size:10px;
  letter-spacing:0.08em; color:var(--muted); text-transform:uppercase; }

/* ---------- chart panels ---------- */
[data-testid="stVerticalBlockBorderWrapper"]{
  background:var(--panel); border:1px solid var(--line) !important; border-radius:3px;
}
[data-testid="stVerticalBlockBorderWrapper"] > div{ padding:14px 14px 6px; }
.ls-ch{ margin:0 0 4px; }
.ls-ch .lbl{ font-family:var(--mono); font-size:9.5px; letter-spacing:0.16em;
  text-transform:uppercase; color:var(--muted); }
.ls-ch .val{ font-size:22px; font-weight:500; letter-spacing:-0.02em; color:var(--ink);
  margin-top:7px; font-variant-numeric:tabular-nums; }
.ls-ch .val small{ font-size:12px; font-weight:400; color:var(--ink2); margin-left:4px; letter-spacing:0; }
.ls-ch .hint{ font-size:11px; color:var(--muted); margin-top:5px; }

/* ---------- inline bar rows ---------- */
.ls-bars{ margin-top:8px; min-height:176px; }
.ls-br{ display:grid; grid-template-columns:104px 1fr 118px; align-items:center;
  gap:14px; padding:11px 0; border-bottom:1px solid var(--line2); }
.ls-br:last-child{ border-bottom:none; }
.ls-br .lbl{ font-size:12.5px; color:var(--ink); letter-spacing:0.01em; }
.ls-br .track{ height:5px; background:rgba(255,255,255,0.055); border-radius:1px; overflow:hidden; }
.ls-br .track span{ display:block; height:100%; border-radius:1px; }
.ls-br .val{ text-align:right; font-size:12.5px; color:var(--ink);
  font-variant-numeric:tabular-nums; }
.ls-br .val .pct{ color:var(--muted); margin-left:8px; font-size:11px; }

/* ---------- tables ---------- */
table.ls-t{ width:100%; border-collapse:collapse; margin-top:6px; }
table.ls-t th{ font-family:var(--mono); font-size:9px; letter-spacing:0.14em;
  text-transform:uppercase; color:var(--muted); font-weight:400; text-align:left;
  padding:0 8px 9px; border-bottom:1px solid var(--line); white-space:nowrap; }
table.ls-t th.num{ text-align:right; }
table.ls-t td{ padding:9px 8px; border-bottom:1px solid var(--line2);
  font-size:12px; color:var(--ink2); font-variant-numeric:tabular-nums; }
table.ls-t tr:last-child td{ border-bottom:none; }
table.ls-t td.ep{ color:var(--ink); }
table.ls-t td.ep .svc{ display:block; font-family:var(--mono); font-size:9px;
  letter-spacing:0.08em; color:var(--muted); margin-top:3px; text-transform:uppercase; }
table.ls-t td.num{ text-align:right; }
table.ls-t td.warm{ color:var(--warn); }
table.ls-t td.hot{ color:var(--danger); }
table.ls-t tbody tr:hover td{ background:rgba(255,255,255,0.02); }

/* ---------- notes ---------- */
.ls-note{ font-size:11.5px; color:var(--muted); margin-top:14px; padding-left:11px;
  border-left:2px solid rgba(45,212,191,0.35); line-height:1.5; }
[data-testid="stAlert"]{ background:var(--panel); border:1px solid var(--line);
  border-radius:3px; color:var(--ink2); }

@media (max-width:1100px){
  h1.ls-title{ font-size:38px; }
  .ls-kpis{ grid-template-columns:repeat(2,minmax(0,1fr)); }
  .ls-top{ flex-direction:column; align-items:flex-start; gap:14px; }
  .ls-aside{ text-align:left; }
}
</style>
"""

st.set_page_config(
    page_title="LogStream Analytics",
    layout="wide",
    initial_sidebar_state="expanded",
)

st.markdown(CSS, unsafe_allow_html=True)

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
    """Read a setting from st.secrets['snowflake'] first, then SNOWFLAKE_."""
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
# Presentation helpers
# ---------------------------------------------------------------------------
def esc(value: Any) -> str:
    return _html.escape(str(value))


def fmt_int(value: Any) -> str:
    try:
        return f"{int(round(float(value))):,}"
    except (TypeError, ValueError):
        return "0"


def fmt_date(value: Any) -> str:
    try:
        return pd.Timestamp(value).strftime("%d %b %Y")
    except (TypeError, ValueError):
        return str(value)


def layout(height: int, legend: bool = False, bargap: float | None = None) -> dict:
    cfg: dict[str, Any] = dict(
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
        height=height,
        margin=dict(l=6, r=10, t=8, b=6),
        font=dict(family="Inter, sans-serif", size=11.5, color=INK_2),
        hoverlabel=dict(
            bgcolor=PANEL,
            bordercolor="rgba(255,255,255,0.14)",
            font=dict(color=INK, family="Inter, sans-serif", size=12),
        ),
        showlegend=legend,
        legend=dict(
            orientation="h",
            yanchor="bottom",
            y=1.02,
            xanchor="right",
            x=1,
            bgcolor="rgba(0,0,0,0)",
            font=dict(size=10.5, color=MUTED),
        ),
        hovermode="closest",
        transition=dict(duration=0),
    )
    if bargap is not None:
        cfg["bargap"] = bargap
    return cfg


def axis(
    show_grid: bool = True, tick_size: float = 10.5, tick_color: str = MUTED
) -> dict:
    return dict(
        showgrid=show_grid,
        gridcolor="rgba(255,255,255,0.055)",
        gridwidth=1,
        zeroline=False,
        showline=False,
        ticks="",
        tickfont=dict(size=tick_size, color=tick_color),
        title=None,
        automargin=True,
    )


def header_bar(subtitle_html: str, range_text: str, cache_note: str) -> None:
    st.markdown(
        f"""
        <div class="ls-top">
          <div>
            <div class="ls-kicker"><span class="dot"></span>LogStream &middot; Observability</div>
            <h1 class="ls-title">Server log analytics</h1>
            <div class="ls-sub">{subtitle_html}</div>
          </div>
          <div class="ls-aside">
            <div class="ls-pill">{esc(range_text)}</div>
            <div class="ls-pillsub">{esc(cache_note)}</div>
          </div>
        </div>
        """,
        unsafe_allow_html=True,
    )


def kpi_strip(cards: Sequence[dict]) -> None:
    cells = []
    for card in cards:
        alert = " alert" if card.get("alert") else ""
        cells.append(
            f'<div class="ls-kpi{alert}">'
            f'<div class="k">{esc(card["label"])}</div>'
            f'<div class="v">{card["value"]}</div>'
            f'<div class="n">{esc(card["note"])}</div>'
            f"</div>"
        )
    st.markdown('<div class="ls-kpis">' + "".join(cells) + "</div>", unsafe_allow_html=True)


def section(num: str, title: str, note: str = "") -> None:
    st.markdown(
        f'<div class="ls-sec"><span class="num">{esc(num)}</span>'
        f'<span class="ttl">{esc(title)}</span>'
        f'<span class="note">{esc(note)}</span></div>',
        unsafe_allow_html=True,
    )


def chart_head(label: str, value_html: str = "", hint: str = "", hint_is_html: bool = False) -> None:
    parts = f'<div class="ls-ch"><div class="lbl">{esc(label)}</div>'
    if value_html:
        parts += f'<div class="val">{value_html}</div>'
    if hint:
        parts += f'<div class="hint">{hint if hint_is_html else esc(hint)}</div>'
    st.markdown(parts + "</div>", unsafe_allow_html=True)


def bar_rows(items: Sequence[tuple[str, float, str]], total: float) -> None:
    """Inline share bars: (label, value, colour)."""
    rows = []
    for label, value, colour in items:
        share = (float(value) / float(total) * 100.0) if total else 0.0
        rows.append(
            f'<div class="ls-br"><div class="lbl">{esc(label)}</div>'
            f'<div class="track"><span style="width:{max(share, 0.6):.2f}%;background:{colour}"></span></div>'
            f'<div class="val">{fmt_int(value)}<span class="pct">{share:.1f}%</span></div></div>'
        )
    st.markdown('<div class="ls-bars">' + "".join(rows) + "</div>", unsafe_allow_html=True)


def endpoint_table(df: pd.DataFrame) -> None:
    rows = []
    for _, row in df.iterrows():
        try:
            rate = float(row["ERROR_RATE_PCT"])
        except (TypeError, ValueError):
            rate = 0.0
        tone = " hot" if rate >= 5 else (" warm" if rate >= 1 else "")
        rows.append(
            f'<tr><td class="ep">{esc(row["ENDPOINT"])}'
            f'<span class="svc">{esc(row["SERVICE"])}</span></td>'
            f'<td class="num">{fmt_int(row["TOTAL_REQUESTS"])}</td>'
            f'<td class="num">{fmt_int(row["ERROR_REQUESTS"])}</td>'
            f'<td class="num{tone}">{rate:.2f}%</td></tr>'
        )
    st.markdown(
        '<table class="ls-t"><thead><tr>'
        '<th>Endpoint</th><th class="num">Requests</th>'
        '<th class="num">Errors</th><th class="num">Error rate</th>'
        "</tr></thead><tbody>" + "".join(rows) + "</tbody></table>",
        unsafe_allow_html=True,
    )


def chart(fig: go.Figure) -> None:
    st.plotly_chart(fig, width="stretch", theme=None, config=PLOT_CONFIG)


# ---------------------------------------------------------------------------
# Sidebar: brand + filters
# ---------------------------------------------------------------------------
st.sidebar.markdown(
    '<div class="ls-brandbar">'
    '<div class="mark">LS</div>'
    "<div><div class=\"nm\">LogStream</div>"
    '<div class="sb">Server logs ETL</div></div>'
    "</div>",
    unsafe_allow_html=True,
)
st.sidebar.markdown('<div class="ls-flabel">Filters</div>', unsafe_allow_html=True)

bounds = query(f"SELECT MIN(EVENT_DATE) AS D0, MAX(EVENT_DATE) AS D1 FROM {KPI_TABLE}")
d0, d1 = bounds.loc[0, "D0"], bounds.loc[0, "D1"]
if pd.isna(d0) or pd.isna(d1):
    st.warning("MART_DAILY_SERVICE_KPIS is currently empty. Run the ETL pipeline first.")
    st.stop()

picked = st.sidebar.date_input("Date range", value=(d0, d1), min_value=d0, max_value=d1)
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
    "Min requests per endpoint",
    min_value=1,
    value=50,
    step=10,
    help="Hides low-traffic endpoints whose error rate is statistically noisy.",
)

if st.sidebar.button("Refresh data", width="stretch"):
    st.cache_data.clear()
    st.rerun()

st.sidebar.divider()
st.sidebar.caption(f"Available {fmt_date(d0)} to {fmt_date(d1)}")
st.sidebar.caption("Query cache TTL 5 min")
st.sidebar.caption("Source LOG_ANALYTICS_DB.MARTS")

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
# Queries: headline KPIs, service/endpoint rollup, daily trend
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
total_errors = int(kpi_row["ERRORS"]) if pd.notna(kpi_row["ERRORS"]) else 0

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

daily_df = query(
    f"""
    SELECT
        EVENT_DATE,
        SUM(TOTAL_REQUESTS) AS REQUESTS,
        SUM(ERROR_REQUESTS) AS ERRORS,
        100.0 * SUM(ERROR_REQUESTS) / NULLIF(SUM(TOTAL_REQUESTS), 0) AS ERR_PCT
    FROM {KPI_TABLE}
    {kpi_where}
    GROUP BY EVENT_DATE
    ORDER BY EVENT_DATE
    """,
    kpi_params,
)

by_service = se_df.groupby("SERVICE", as_index=False)[["TOTAL_REQUESTS", "ERROR_REQUESTS"]].sum()
totals = by_service["TOTAL_REQUESTS"].astype(float)
by_service["ERROR_RATE_PCT"] = (
    100.0 * by_service["ERROR_REQUESTS"].astype(float) / totals.where(totals > 0)
).fillna(0.0)

n_endpoints = int(se_df["ENDPOINT"].nunique())
n_services = int(len(selected_services))
peak_day = daily_df.loc[daily_df["ERR_PCT"].idxmax()] if not daily_df.empty else None

# ---------------------------------------------------------------------------
# Header
# ---------------------------------------------------------------------------
subtitle = (
    f"<b>{fmt_int(total_requests)}</b> requests &nbsp;&middot;&nbsp; "
    f"<b>{n_services}</b> services &nbsp;&middot;&nbsp; "
    f"<b>{n_endpoints}</b> endpoints &nbsp;&middot;&nbsp; Snowflake MARTS"
)
header_bar(
    subtitle,
    f"{fmt_date(start_date)} – {fmt_date(end_date)}",
    f"{len(daily_df)} days in view",
)

kpi_strip(
    [
        dict(
            label="Total requests",
            value=fmt_int(total_requests),
            note=f"across {n_services} services, {n_endpoints} endpoints",
        ),
        dict(
            label="Overall error rate",
            value=f"{err_pct:.2f}%",
            note=f"{fmt_int(total_errors)} error responses",
            alert=err_pct >= 5,
        ),
        dict(
            label="Weighted avg latency",
            value=f"{fmt_int(avg_ms)}<small>ms</small>",
            note="weighted by request volume",
        ),
        dict(
            label="Peak latency",
            value=f"{fmt_int(max_ms)}<small>ms</small>",
            note="slowest single request",
        ),
    ]
)

if len(selected_platforms) < len(all_platforms):
    st.markdown(
        '<div class="ls-note">The KPI cards and the service and endpoint section read the '
        "daily mart, which has no platform dimension, so they ignore the Platform filter. "
        "Latency, status, error-type and hourly charts do respect it.</div>",
        unsafe_allow_html=True,
    )

# ---------------------------------------------------------------------------
# 01 Volume and error rate over time
# ---------------------------------------------------------------------------
section("01", "Volume and error rate", "daily mart, all selected services")

with st.container(border=True):
    if daily_df.empty:
        st.info("No daily rows for the selected filters.")
    else:
        d = daily_df.copy()
        d["EVENT_DATE"] = pd.to_datetime(d["EVENT_DATE"])
        best = d.loc[d["ERR_PCT"].idxmax()]
        chart_head(
            "Requests per day, error rate overlay",
            f"{fmt_int(d['REQUESTS'].sum())}<small>requests</small>",
            f"Peak error rate {float(best['ERR_PCT']):.2f}% on {fmt_date(best['EVENT_DATE'])}",
        )
        fig = make_subplots(specs=[[{"secondary_y": True}]])
        fig.add_trace(
            go.Bar(
                x=d["EVENT_DATE"],
                y=d["REQUESTS"],
                name="Requests",
                marker=dict(color=ACCENT_DIM, line=dict(width=0)),
                hovertemplate="%{x|%a %d %b}<br><b>%{y:,}</b> requests<extra></extra>",
            ),
            secondary_y=False,
        )
        fig.add_trace(
            go.Scatter(
                x=d["EVENT_DATE"],
                y=d["ERR_PCT"],
                name="Error rate",
                mode="lines+markers",
                line=dict(color=ACCENT, width=2, shape="linear"),
                marker=dict(size=5, color="#080B0F", line=dict(color=ACCENT, width=1.6)),
                hovertemplate="%{x|%a %d %b}<br><b>%{y:.2f}%</b> errors<extra></extra>",
            ),
            secondary_y=True,
        )
        fig.update_layout(**layout(height=310, legend=True, bargap=0.44))
        fig.update_xaxes(
            **axis(show_grid=False), tickformat="%d %b", tickmode="linear", dtick=86400000
        )
        fig.update_yaxes(**axis(), tickformat=",", rangemode="tozero", secondary_y=False)
        fig.update_yaxes(
            **axis(show_grid=False),
            tickformat=".0f",
            ticksuffix="%",
            rangemode="tozero",
            secondary_y=True,
        )
        chart(fig)

# ---------------------------------------------------------------------------
# 02 Reliability mix: latency tiers and status classes
# ---------------------------------------------------------------------------
section("02", "Reliability mix", "event level, platform filter applies")

lat_df = query(
    f"SELECT LATENCY_TIER, COUNT(*) AS N FROM {FCT_TABLE} {fct_where} GROUP BY 1",
    fct_params,
)
sc_df = query(
    f"SELECT STATUS_CLASS, COUNT(*) AS N FROM {FCT_TABLE} {fct_where} GROUP BY 1 ORDER BY 1",
    fct_params,
)

col_lat, col_sc = st.columns(2, gap="medium")

with col_lat:
    with st.container(border=True):
        if lat_df.empty:
            st.info("No data for the selected filters.")
        else:
            lat_df["LATENCY_TIER"] = pd.Categorical(
                lat_df["LATENCY_TIER"], categories=["fast", "normal", "slow"], ordered=True
            )
            lat_df = lat_df.sort_values("LATENCY_TIER")
            lat_total = float(lat_df["N"].sum())
            slow = lat_df.loc[lat_df["LATENCY_TIER"] == "slow", "N"]
            slow_share = (float(slow.iloc[0]) / lat_total * 100.0) if len(slow) and lat_total else 0.0
            chart_head(
                "Latency tier distribution",
                f"{slow_share:.1f}%<small>slow</small>",
                f"{fmt_int(lat_total)} requests classified",
            )
            bar_rows(
                [
                    (
                        str(row["LATENCY_TIER"]).capitalize(),
                        row["N"],
                        TIER_COLORS.get(str(row["LATENCY_TIER"]), SLATE),
                    )
                    for _, row in lat_df.iterrows()
                ],
                lat_total,
            )

with col_sc:
    with st.container(border=True):
        if sc_df.empty:
            st.info("No data for the selected filters.")
        else:
            sc_df = sc_df.sort_values("STATUS_CLASS")
            sc_total = float(sc_df["N"].sum())
            s5 = sc_df.loc[sc_df["STATUS_CLASS"].astype(str).str.lower() == "5xx", "N"]
            s5_share = (float(s5.iloc[0]) / sc_total * 100.0) if len(s5) and sc_total else 0.0
            chart_head(
                "HTTP status classes",
                f"{s5_share:.1f}%<small>5xx</small>",
                f"{fmt_int(sc_total)} responses classified",
            )
            bar_rows(
                [
                    (
                        str(row["STATUS_CLASS"]),
                        row["N"],
                        STATUS_COLORS.get(str(row["STATUS_CLASS"]).lower(), SLATE),
                    )
                    for _, row in sc_df.iterrows()
                ],
                sc_total,
            )

# ---------------------------------------------------------------------------
# 03 Services and endpoints
# ---------------------------------------------------------------------------
section("03", "Services and endpoints", "traffic against error rate")

col_a, col_b = st.columns(2, gap="medium")

with col_a:
    with st.container(border=True):
        chart_head(
            "Total requests by service",
            f"{fmt_int(by_service['TOTAL_REQUESTS'].sum())}<small>requests</small>",
        )
        svc_sorted = by_service.sort_values("TOTAL_REQUESTS")
        fig = go.Figure(
            go.Bar(
                x=svc_sorted["TOTAL_REQUESTS"],
                y=svc_sorted["SERVICE"],
                orientation="h",
                marker=dict(color=ACCENT_DIM, line=dict(width=0)),
                text=[fmt_int(v) for v in svc_sorted["TOTAL_REQUESTS"]],
                textposition="outside",
                textfont=dict(size=10.5, color=INK_2),
                hovertemplate="<b>%{y}</b><br>%{x:,} requests<extra></extra>",
            )
        )
        fig.update_layout(**layout(height=250))
        fig.update_xaxes(**axis(), tickformat=",", rangemode="tozero")
        fig.update_yaxes(**axis(show_grid=False, tick_size=11.5, tick_color=INK_2))
        fig.update_xaxes(range=[0, float(svc_sorted["TOTAL_REQUESTS"].max() or 1) * 1.22])
        chart(fig)

with col_b:
    with st.container(border=True):
        chart_head(
            "Error rate by service",
            f"{err_pct:.2f}%<small>overall</small>",
        )
        svc_err = by_service.sort_values("ERROR_RATE_PCT")
        fig = go.Figure(
            go.Bar(
                x=svc_err["ERROR_RATE_PCT"],
                y=svc_err["SERVICE"],
                orientation="h",
                marker=dict(color="rgba(240,113,94,0.28)", line=dict(width=0)),
                text=[f"{v:.2f}%" for v in svc_err["ERROR_RATE_PCT"]],
                textposition="outside",
                textfont=dict(size=10.5, color=INK_2),
                hovertemplate="<b>%{y}</b><br>%{x:.2f}% errors<extra></extra>",
            )
        )
        fig.update_layout(**layout(height=250))
        fig.update_xaxes(**axis(), tickformat=".1f", ticksuffix="%", rangemode="tozero")
        fig.update_yaxes(**axis(show_grid=False, tick_size=11.5, tick_color=INK_2))
        fig.update_xaxes(range=[0, float(svc_err["ERROR_RATE_PCT"].max() or 1) * 1.28])
        chart(fig)

top_endpoints = se_df.sort_values("TOTAL_REQUESTS", ascending=False).head(10)
worst_endpoints = (
    se_df[se_df["TOTAL_REQUESTS"] >= min_requests]
    .sort_values("ERROR_RATE_PCT", ascending=False)
    .head(10)
)

t1, t2 = st.columns(2, gap="medium")

with t1:
    with st.container(border=True):
        chart_head("Most requested endpoints", "", "top 10 by volume")
        if top_endpoints.empty:
            st.info("No endpoints for the selected filters.")
        else:
            endpoint_table(top_endpoints)

with t2:
    with st.container(border=True):
        chart_head(
            "Highest error-rate endpoints",
            "",
            f"top 10 with at least {int(min_requests):,} requests",
        )
        if worst_endpoints.empty:
            st.info("No endpoint reaches the minimum request threshold.")
        else:
            endpoint_table(worst_endpoints)

# ---------------------------------------------------------------------------
# 04 Diagnostics: error types and hourly traffic
# ---------------------------------------------------------------------------
section("04", "Diagnostics", "event level, platform filter applies")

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

d1col, d2col = st.columns([1, 1.25], gap="medium")

with d1col:
    with st.container(border=True):
        if et_df.empty:
            chart_head("Error types", "", "application errors only")
            st.info("No application error types recorded for the selected filters.")
        else:
            top_err = et_df.head(8).iloc[::-1]
            chart_head(
                "Error types",
                f"{fmt_int(et_df['N'].sum())}<small>errors</small>",
                "top 8 by occurrence",
            )
            fig = go.Figure(
                go.Bar(
                    x=top_err["N"],
                    y=top_err["ERROR_TYPE"],
                    orientation="h",
                    marker=dict(color="rgba(240,113,94,0.30)", line=dict(width=0)),
                    text=[fmt_int(v) for v in top_err["N"]],
                    textposition="outside",
                    textfont=dict(size=10.5, color=INK_2),
                    hovertemplate="<b>%{y}</b><br>%{x:,} occurrences<extra></extra>",
                )
            )
            fig.update_layout(**layout(height=290))
            fig.update_xaxes(**axis(), tickformat=",", rangemode="tozero")
            fig.update_yaxes(**axis(show_grid=False, tick_size=11, tick_color=INK_2))
            fig.update_xaxes(range=[0, float(top_err["N"].max() or 1) * 1.2])
            chart(fig)

with d2col:
    with st.container(border=True):
        if hp_df.empty:
            chart_head("Traffic by hour", "", "local event hour")
            st.info("No traffic data for the selected filters.")
        else:
            hp_df["PLATFORM"] = hp_df["PLATFORM"].fillna("unknown")
            platform_rank = (
                hp_df.groupby("PLATFORM", as_index=False)["N"].sum().sort_values("N", ascending=False)
            )
            platform_total = float(platform_rank["N"].sum()) or 1.0
            share_html = " &nbsp;&middot;&nbsp; ".join(
                f'<span style="color:{PLATFORM_COLORS[i % len(PLATFORM_COLORS)]}">&#9679;</span> '
                f"{esc(row['PLATFORM'])} {float(row['N']) / platform_total * 100.0:.1f}%"
                for i, (_, row) in enumerate(platform_rank.iterrows())
            )
            chart_head(
                "Traffic by hour and platform",
                f"{fmt_int(hp_df['N'].sum())}<small>requests</small>",
                share_html,
                hint_is_html=True,
            )
            fig = go.Figure()
            platforms = [p for p in platform_rank["PLATFORM"]]
            for idx, platform in enumerate(platforms):
                subset = hp_df[hp_df["PLATFORM"] == platform].sort_values("EVENT_HOUR")
                fig.add_trace(
                    go.Bar(
                        x=subset["EVENT_HOUR"],
                        y=subset["N"],
                        name=str(platform),
                        marker=dict(
                            color=PLATFORM_COLORS[idx % len(PLATFORM_COLORS)],
                            line=dict(width=0),
                        ),
                        hovertemplate=(
                            f"<b>{esc(platform)}</b><br>hour %{{x}}<br>"
                            "%{y:,} requests<extra></extra>"
                        ),
                    )
                )
            fig.update_layout(**layout(height=290, legend=True, bargap=0.26), barmode="stack")
            fig.update_xaxes(**axis(show_grid=False), dtick=3, tickmode="linear")
            fig.update_yaxes(**axis(), tickformat=",")
            chart(fig)

st.markdown(
    '<div class="ls-note">All figures are read live from '
    "LOG_ANALYTICS_DB.MARTS.MART_DAILY_SERVICE_KPIS and FCT_LOG_EVENTS. "
    "Latency is weighted by request volume; error rate is errors over total requests.</div>",
    unsafe_allow_html=True,
)
