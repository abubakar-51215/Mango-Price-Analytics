#!/usr/bin/env python3
"""
Stage 8: Interactive Streamlit + Plotly Dashboard — Pakistan Mango Price Analytics & Live Monitor
Features:
  - Option 1 Live-First Layout: Live Mandi Monitor & Add Live Auction at very top, Historical Analytics underneath
  - Centralized Global Filters (City/Market, Mango Variety, Year, Month) directly below title
  - Midnight-Violet Obsidian (Dark) & Pearl-Lavender (Light) theme with 1-click toggle
  - Mandatory concise 1-line st.caption() insight directly under every chart
  - Genuine dual-topic Kafka streaming path (amis-official-updates & mango-replay-demo):
      * Manual Auction Lot publishes ONLY to Kafka topic 'amis-official-updates'
      * Spark Structured Streaming persists validated events to HDFS + MongoDB
      * AMIS Portal Live Poll includes SHA-256 deduplication & off-season status reporting
"""
import datetime as dt
import hashlib
import html
import json
import re
import uuid
from pathlib import Path

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import requests
import streamlit as st

st.set_page_config(
    page_title="Pakistan Mango Price Analytics & Live Monitor",
    page_icon="🥭",
    layout="wide",
    initial_sidebar_state="expanded",
)

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DATA_JSON = PROJECT_ROOT / "output" / "dashboard" / "dashboard_data.json"
LIVE_JSONL = PROJECT_ROOT / "output" / "streaming" / "live_events.jsonl"
POLLER_STATUS_JSON = PROJECT_ROOT / "output" / "streaming" / "amis_poller_status.json"
FP_JSON = PROJECT_ROOT / "output" / "streaming" / "amis_seen_fingerprints.json"

TOPIC_OFFICIAL = "amis-official-updates"
TOPIC_REPLAY = "mango-replay-demo"

THEMES = {
    "dark": {
        "name": "Dark Mode",
        "bg": "#0D0B14",
        "surface": "#151221",
        "surface2": "#1E1930",
        "border": "#2A2442",
        "text": "#F8FAFC",
        "muted": "#B8B2D1",
        "primary": "#8B5CF6",
        "secondary": "#14B8A6",
        "accent": "#EC4899",
        "info": "#A78BFA",
        "danger": "#EC4899",
        "grid": "#26203E",
        "palette": ["#8B5CF6", "#EC4899", "#14B8A6", "#A78BFA", "#F472B6", "#2DD4BF", "#7C3AED"],
    },
    "light": {
        "name": "Light Mode",
        "bg": "#F6F5FA",
        "surface": "#FFFFFF",
        "surface2": "#EFEBF8",
        "border": "#DDD6F0",
        "text": "#1E1B2E",
        "muted": "#524D6E",
        "primary": "#6D28D9",
        "secondary": "#0D9488",
        "accent": "#DB2777",
        "info": "#7C3AED",
        "danger": "#DB2777",
        "grid": "#ECE8F6",
        "palette": ["#6D28D9", "#DB2777", "#0D9488", "#8B5CF6", "#F472B6", "#14B8A6", "#5B21B6"],
    },
}


@st.cache_data(ttl=90)
def load_dashboard_data() -> dict:
    if DATA_JSON.exists():
        return json.loads(DATA_JSON.read_text(encoding="utf-8"))
    return {}


def load_poller_status(fallback_data: dict) -> dict:
    if POLLER_STATUS_JSON.exists():
        try:
            return json.loads(POLLER_STATUS_JSON.read_text(encoding="utf-8"))
        except Exception:
            pass
    return fallback_data.get("amis_poller_status", {})


def fetch_mongo_live_events(limit: int = 250) -> list:
    try:
        from pymongo import MongoClient
        client = MongoClient("mongodb://127.0.0.1:27017", serverSelectionTimeoutMS=1200)
        docs = list(client["bigdata_project"]["live_price_events"].find({}, {"_id": 0}).sort("stream_timestamp", 1))
        client.close()
        if docs:
            return docs[-limit:]
    except Exception:
        pass
    if LIVE_JSONL.exists():
        rows = []
        for ln in LIVE_JSONL.read_text(encoding="utf-8").splitlines():
            if ln.strip():
                try:
                    rows.append(json.loads(ln))
                except Exception:
                    pass
        return rows[-limit:]
    return []


def publish_to_kafka_only(ev: dict, topic: str = TOPIC_OFFICIAL) -> tuple[bool, str]:
    """Single-path Kafka ingestion: Streamlit publishes strictly to Kafka; Spark persists to HDFS/MongoDB."""
    try:
        from kafka import KafkaProducer
        prod = KafkaProducer(
            bootstrap_servers="127.0.0.1:9092",
            value_serializer=lambda x: json.dumps(x).encode("utf-8"),
            acks="all",
            retries=2,
            request_timeout_ms=3000,
        )
        fut = prod.send(topic, value=ev)
        rec = fut.get(timeout=5)
        prod.flush()
        prod.close()
        return True, f"partition={rec.partition}, offset={rec.offset}"
    except Exception as exc:
        return False, str(exc)


def poll_live_amis_dedup(commodity_id: int = 48, label: str = "Mango(Chounsa)") -> dict:
    """Poll AMIS Punjab live, deduplicate via SHA-256 fingerprint, publish only new rows to Kafka."""
    now_str = dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    seen_fps = set(json.loads(FP_JSON.read_text(encoding="utf-8"))) if FP_JSON.exists() else set()
    prev = load_poller_status({})
    hist = prev.get("latest_historical_mango", {"date": "2026-10-20", "market": "Hazro", "variety": "Chaunsa", "fqp_per_kg": 330.0})
    obs_date = hist.get("date", dt.datetime.now().strftime("%Y-%m-%d"))
    rows, new_rows = [], []

    try:
        r = requests.get(f"http://www.amis.pk/ViewPrices.aspx?searchType=0&commodityId={commodity_id}", timeout=10, headers={"User-Agent": "Mozilla/5.0"})
        r.raise_for_status()
        m_dt = re.search(r"Dated:\s*(\d{2}-\d{2}-\d{4})", r.text)
        if m_dt:
            dd, mm, yyyy = m_dt.group(1).split("-")
            obs_date = f"{yyyy}-{mm}-{dd}"
        for tr in re.findall(r"<tr[^>]*>(.*?)</tr>", r.text, re.S):
            if "CommodityChart.aspx" not in tr:
                continue
            tds = re.findall(r"<td[^>]*>(.*?)</td>", tr, re.S)
            if len(tds) < 6:
                continue
            cells = [html.unescape(re.sub(r"\s+", " ", re.sub(r"<[^>]+>", "", td).replace("&nbsp;", " "))).strip() for td in tds]
            mkt = re.sub(r"^\d+\s+", "", cells[0]).strip()
            if cells[4] in ("", "-", "0"):
                continue
            try:
                min_kg = round(float(cells[2].replace(",", "")) / 100.0, 2)
                max_kg = round(float(cells[3].replace(",", "")) / 100.0, 2)
                fqp_kg = round(float(cells[4].replace(",", "")) / 100.0, 2)
            except ValueError:
                continue
            var_nm = label.replace("Mango(", "").replace(")", "")
            fp = hashlib.sha256(f"{obs_date}|{mkt}|{var_nm}|{fqp_kg:.2f}|{min_kg:.2f}|{max_kg:.2f}".encode("utf-8")).hexdigest()[:24]
            ev = {
                "event_id": f"LIVE-{obs_date.replace('-', '')}-{commodity_id}-{fp[:8].upper()}",
                "fingerprint": fp,
                "source_mode": "AMIS_OFFICIAL_POLL",
                "source": "AMIS_Punjab_Live",
                "source_date": obs_date,
                "stream_timestamp": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                "province": "Punjab",
                "market": mkt,
                "commodity": label,
                "variety": var_nm,
                "grade": "OFFICIAL_FQP",
                "min_price_per_kg": min_kg,
                "max_price_per_kg": max_kg,
                "price_per_kg": fqp_kg,
                "quantity_kg": None,
                "sold_price_pkr": None,
                "unit": "PKR/kg",
            }
            rows.append(ev)
            if fp not in seen_fps:
                seen_fps.add(fp)
                new_rows.append(ev)
                publish_to_kafka_only(ev, TOPIC_OFFICIAL)

        data_status = "NO_NEW_OFFICIAL_MANGO_REPORT" if not rows else ("FRESH" if new_rows else "UNCHANGED")
    except Exception as exc:
        data_status = f"PORTAL_UNREACHABLE ({type(exc).__name__})"

    if new_rows:
        FP_JSON.parent.mkdir(parents=True, exist_ok=True)
        FP_JSON.write_text(json.dumps(sorted(seen_fps), indent=2), encoding="utf-8")

    status = {
        "last_checked": now_str,
        "source_date": obs_date if rows else hist.get("date", obs_date),
        "portal_date_banner": obs_date,
        "last_new_update": now_str if new_rows else prev.get("last_new_update", hist.get("date", obs_date)),
        "data_status": data_status,
        "event_type": "Official AMIS Poll",
        "topic_official": TOPIC_OFFICIAL,
        "topic_replay": TOPIC_REPLAY,
        "active_markets_on_portal": len(rows),
        "new_published_count": len(new_rows),
        "latest_historical_mango": hist,
        "rows_preview": rows[:25],
    }
    POLLER_STATUS_JSON.parent.mkdir(parents=True, exist_ok=True)
    POLLER_STATUS_JSON.write_text(json.dumps(status, indent=2), encoding="utf-8")
    return status


def apply_theme_css(t: dict):
    st.markdown(
        f"""
        <style>
        .stApp {{
            background-color: {t["bg"]};
            color: {t["text"]};
        }}
        section[data-testid="stSidebar"] {{
            background-color: {t["surface"]};
            border-right: 1px solid {t["border"]};
        }}
        section[data-testid="stSidebar"] * {{
            color: {t["text"]};
        }}
        .pm-topbar {{
            background: linear-gradient(120deg, {t["surface"]} 0%, {t["surface2"]} 100%);
            border: 1px solid {t["border"]};
            border-radius: 14px;
            padding: 14px 22px;
            margin-bottom: 14px;
            display: flex;
            justify-content: space-between;
            align-items: center;
            flex-wrap: wrap;
            gap: 10px;
        }}
        .pm-brand {{
            display: flex;
            align-items: center;
            gap: 12px;
        }}
        .pm-logo {{
            width: 36px;
            height: 36px;
            border-radius: 10px;
            background: linear-gradient(135deg, {t["primary"]}, {t["accent"]});
            display: flex;
            align-items: center;
            justify-content: center;
            color: #fff;
            font-weight: 900;
            font-size: 18px;
        }}
        .pm-title {{
            font-size: 1.45rem;
            font-weight: 800;
            letter-spacing: 0.02em;
            color: {t["text"]};
            margin: 0;
        }}
        .pm-subtitle {{
            font-size: 0.84rem;
            color: {t["muted"]};
            margin-top: 2px;
        }}
        .pm-slice {{
            font-size: 0.85rem;
            font-weight: 700;
            color: {t["secondary"]};
        }}
        .pm-sec-hdr {{
            background-color: {t["surface"]};
            border: 1px solid {t["border"]};
            border-radius: 12px;
            padding: 11px 16px;
            margin: 10px 0 12px 0;
            display: flex;
            justify-content: space-between;
            align-items: center;
            flex-wrap: wrap;
            gap: 8px;
        }}
        .pm-sec-hdr-live {{
            background: linear-gradient(90deg, rgba(20, 184, 166, 0.14), {t["surface"]});
            border-left: 4px solid {t["secondary"]};
        }}
        .pm-sec-hdr-hist {{
            border-left: 4px solid {t["primary"]};
        }}
        .pm-sec-title {{
            font-size: 1.05rem;
            font-weight: 800;
            letter-spacing: 0.03em;
            text-transform: uppercase;
            color: {t["text"]};
            margin: 0;
        }}
        .pm-sec-sub {{
            font-size: 0.84rem;
            color: {t["muted"]};
            margin-top: 2px;
        }}
        .pm-sec-badge {{
            font-size: 0.78rem;
            font-weight: 800;
            padding: 4px 12px;
            border-radius: 999px;
            text-transform: uppercase;
            letter-spacing: 0.03em;
        }}
        .pm-sec-badge-live {{
            background-color: rgba(20, 184, 166, 0.14);
            color: {t["secondary"]};
            border: 1px solid {t["secondary"]};
        }}
        .pm-sec-badge-hist {{
            background-color: rgba(139, 92, 246, 0.14);
            color: {t["primary"]};
            border: 1px solid {t["primary"]};
        }}
        .pm-kpi {{
            background-color: {t["surface"]};
            border: 1px solid {t["border"]};
            border-top: 3px solid {t["primary"]};
            border-radius: 12px;
            padding: 13px 16px;
            margin-bottom: 10px;
        }}
        .pm-kpi-live {{
            border-top: 3px solid {t["secondary"]};
        }}
        .pm-kpi-lbl {{
            font-size: 0.80rem;
            font-weight: 700;
            text-transform: uppercase;
            letter-spacing: 0.04em;
            color: {t["muted"]};
        }}
        .pm-kpi-val {{
            font-size: 1.52rem;
            font-weight: 800;
            color: {t["text"]};
            margin-top: 4px;
        }}
        .pm-kpi-sub {{
            font-size: 0.82rem;
            margin-top: 3px;
            font-weight: 700;
        }}
        .pm-status-bar {{
            background-color: {t["surface2"]};
            border: 1px solid {t["border"]};
            border-left: 4px solid {t["primary"]};
            border-radius: 10px;
            padding: 10px 14px;
            font-size: 0.85rem;
            margin-bottom: 12px;
        }}
        .pm-ticker {{
            background-color: {t["surface"]};
            border: 1px solid {t["border"]};
            border-radius: 10px;
            padding: 9px 14px;
            margin-bottom: 12px;
            font-family: ui-monospace, SFMono-Regular, Menlo, monospace;
            font-size: 0.84rem;
            overflow-x: auto;
            white-space: nowrap;
        }}
        .stTabs [data-baseweb="tab-list"] {{
            gap: 8px;
        }}
        .stTabs [data-baseweb="tab"] {{
            background-color: {t["surface"]};
            border: 1px solid {t["border"]};
            border-radius: 9px;
            color: {t["muted"]};
            padding: 8px 16px;
            font-weight: 700;
        }}
        .stTabs [aria-selected="true"] {{
            background: linear-gradient(135deg, {t["primary"]}, {t["accent"]}) !important;
            color: #FFFFFF !important;
            border-color: {t["primary"]} !important;
        }}
        header[data-testid="stHeader"] {{
            background-color: {t["bg"]} !important;
            color: {t["text"]} !important;
        }}
        header[data-testid="stHeader"] * {{
            color: {t["text"]} !important;
        }}
        [data-testid="stWidgetLabel"] p,
        [data-testid="stWidgetLabel"] label,
        .stRadio label p,
        .stRadio div[role="radiogroup"] label span,
        .stCheckbox label span,
        [data-testid="stMarkdownContainer"] h1,
        [data-testid="stMarkdownContainer"] h2,
        [data-testid="stMarkdownContainer"] h3,
        [data-testid="stMarkdownContainer"] h4,
        [data-testid="stMarkdownContainer"] p,
        [data-testid="stMarkdownContainer"] li {{
            color: {t["text"]};
        }}
        [data-testid="stCaptionContainer"] p {{
            color: {t["muted"]} !important;
        }}
        [data-baseweb="select"] > div,
        [data-baseweb="input"] > div,
        [data-baseweb="base-input"],
        [data-testid="stNumberInputContainer"] {{
            background-color: {t["surface"]} !important;
            color: {t["text"]} !important;
            border-color: {t["border"]} !important;
        }}
        [data-baseweb="select"] span,
        [data-baseweb="input"] input,
        [data-testid="stNumberInputContainer"] input {{
            color: {t["text"]} !important;
            -webkit-text-fill-color: {t["text"]} !important;
        }}
        [data-testid="stNumberInputContainer"] button {{
            background-color: {t["surface2"]} !important;
            color: {t["text"]} !important;
        }}
        button[kind="secondary"] {{
            background-color: {t["surface2"]} !important;
            color: {t["text"]} !important;
            border: 1px solid {t["border"]} !important;
        }}
        </style>
        """,
        unsafe_allow_html=True,
    )


def style_fig(fig: go.Figure, t: dict, title: str = "", height: int = 410) -> go.Figure:
    fig.update_layout(
        title=dict(text=title, font=dict(size=14.5, color=t["text"]), x=0.01, y=0.97, yanchor="top"),
        paper_bgcolor=t["surface"],
        plot_bgcolor=t["surface"],
        font=dict(color=t["text"], size=12),
        colorway=t["palette"],
        height=height,
        margin=dict(l=64, r=28, t=76, b=56),
        legend=dict(bgcolor="rgba(0,0,0,0)", font=dict(color=t["text"], size=11.5), orientation="h", yanchor="bottom", y=1.01, x=0),
        xaxis=dict(gridcolor=t["grid"], zerolinecolor=t["grid"], tickfont=dict(color=t["muted"], size=12), automargin=True),
        yaxis=dict(gridcolor=t["grid"], zerolinecolor=t["grid"], tickfont=dict(color=t["muted"], size=12), automargin=True),
    )
    return fig


def main():
    if "theme_mode" not in st.session_state:
        st.session_state.theme_mode = "dark"
    if "replay_cursor" not in st.session_state:
        st.session_state.replay_cursor = 30
    if "auto_tick" not in st.session_state:
        st.session_state.auto_tick = True

    data = load_dashboard_data()
    if not data:
        st.error("Dashboard payload not found. Run `python3 code/11c_export_dashboard_data.py` first.")
        return

    df_mkt_all = pd.DataFrame(data.get("market_summary", []))
    df_var_all = pd.DataFrame(data.get("variety_summary", []))
    df_mv_all = pd.DataFrame(data.get("monthly_variety", []))

    with st.sidebar:
        st.markdown("### Appearance & Display")
        is_light = st.toggle("Light Mode (Pearl Lavender)", value=(st.session_state.theme_mode == "light"))
        st.session_state.theme_mode = "light" if is_light else "dark"
        t = THEMES[st.session_state.theme_mode]

        st.markdown("---")
        st.markdown("### Display Tuning")
        min_obs_mkt = st.slider("Min Market Reporting Days", 10, 200, 30, step=10)
        top_n_mkts = st.slider("Top Mandis Shown", 5, 25, 12)
        st.caption("Global City/Market, Mango Variety, Year & Month filters are pinned at the top of the dashboard.")

    apply_theme_css(t)

    audit = data.get("audit", {})
    cleaning = data.get("cleaning", {})
    reg = data.get("regression", {})
    km = data.get("kmeans", {})
    stream_meta = data.get("streaming", {})
    poller = load_poller_status(data)

    mkt_sorted = sorted(df_mkt_all["market"].dropna().unique().tolist()) if not df_mkt_all.empty else ["Multan"]
    varieties_list = df_var_all["mango_variety"].tolist() if not df_var_all.empty else ["Chaunsa"]
    yr_list = sorted(df_mv_all["year"].astype(str).unique().tolist(), reverse=True) if not df_mv_all.empty else []
    mon_map = {"All Months": 0, "Apr": 4, "May": 5, "Jun": 6, "Jul": 7, "Aug": 8, "Sep": 9, "Oct": 10}

    cur_mkt_lbl = st.session_state.get("gf_market", "All Mandis")
    cur_var_lbl = st.session_state.get("gf_variety", "All Varieties")
    cur_yr_lbl = st.session_state.get("gf_year", "All Years (2020–2026)")
    cur_mon_lbl = st.session_state.get("gf_month", "All Months")
    slice_desc = f"Active Slice: {cur_yr_lbl} · {cur_mkt_lbl} · {cur_var_lbl} · {cur_mon_lbl}"

    # -------------------------------------------------------------------------
    # 1. DASHBOARD TITLE & SHORT DESCRIPTION
    # -------------------------------------------------------------------------
    st.markdown(
        f"""
        <div class="pm-topbar">
            <div class="pm-brand">
                <div class="pm-logo">M</div>
                <div>
                    <div class="pm-title">PAKISTAN MANGO PRICE ANALYTICS &amp; LIVE MONITOR</div>
                    <div class="pm-subtitle">Live Punjab Mango Price Analytics Monitor · Dual-Topic Kafka Streaming · 7-Year Official AMIS Historical Analytics</div>
                </div>
            </div>
            <div class="pm-slice">{slice_desc}</div>
        </div>
        """,
        unsafe_allow_html=True,
    )

    # Centralized Top Global Filters (accessible immediately without scrolling)
    with st.container(border=True):
        gf1, gf2, gf3, gf4 = st.columns(4)
        with gf1:
            sel_market = st.selectbox("City / Market", ["All Mandis"] + mkt_sorted, key="gf_market")
        with gf2:
            sel_var = st.selectbox("Mango Variety", ["All Varieties"] + varieties_list, key="gf_variety")
        with gf3:
            sel_year = st.selectbox("Harvest Year", ["All Years (2020–2026)"] + yr_list, key="gf_year")
        with gf4:
            sel_month_lbl = st.selectbox("Harvest Month", list(mon_map.keys()), key="gf_month")

    sel_month = mon_map[sel_month_lbl]
    sel_varieties = varieties_list if sel_var == "All Varieties" else [sel_var]

    # Pre-compute Official AMIS Historical KPIs (strictly immune to manual auction entries)
    mv_slice = df_mv_all.copy()
    if sel_year != "All Years (2020–2026)" and not mv_slice.empty:
        mv_slice = mv_slice[mv_slice["year"].astype(str) == sel_year]
    if sel_month > 0 and not mv_slice.empty:
        mv_slice = mv_slice[mv_slice["month"] == sel_month]
    if sel_varieties and not mv_slice.empty:
        mv_slice = mv_slice[mv_slice["mango_variety"].isin(sel_varieties)]

    mv_obs = int(mv_slice["observations"].sum()) if not mv_slice.empty else 0
    mv_avg = float((mv_slice["avg_fqp_kg"] * mv_slice["observations"]).sum() / max(1, mv_obs)) if mv_obs > 0 else 0.0

    df_mv_mat_all = pd.DataFrame(data.get("market_variety_matrix", []))
    slice_obs, slice_avg, slice_rate_note = mv_obs, mv_avg, "Filtered Clean AMIS FQP Mean"
    if sel_market != "All Mandis" and not df_mv_mat_all.empty:
        mrows = df_mv_mat_all[(df_mv_mat_all["market"] == sel_market) & (df_mv_mat_all["mango_variety"].isin(sel_varieties))]
        m_obs = int(mrows["observations"].sum()) if not mrows.empty else 0
        m_avg = float((mrows["avg_fqp_kg"] * mrows["observations"]).sum() / max(1, m_obs)) if m_obs > 0 else 0.0
        if sel_year == "All Years (2020–2026)" and sel_month == 0:
            slice_obs = m_obs
            slice_avg = m_avg
            slice_rate_note = f"{sel_market} · Exact Clean Mean"
        elif m_obs > 0 and mv_obs > 0 and not df_mv_all.empty:
            base_var_df = df_mv_all[df_mv_all["mango_variety"].isin(sel_varieties)]
            base_obs = int(base_var_df["observations"].sum())
            base_avg = float((base_var_df["avg_fqp_kg"] * base_var_df["observations"]).sum() / max(1, base_obs)) if base_obs > 0 else m_avg
            ratio = (m_avg / base_avg) if base_avg else 1.0
            slice_avg = mv_avg * ratio
            slice_obs = max(1, int(round(mv_obs * (m_obs / max(1, base_obs)))))
            slice_rate_note = f"{sel_market} · Est. Market × Period"
        else:
            slice_obs, slice_avg = m_obs, m_avg
            slice_rate_note = f"{sel_market} · Clean Mean"

    lr_m = reg.get("linear_regression", {}).get("mango_only", {})
    rf_m = reg.get("random_forest", {}).get("mango_only", {})
    km_train_sil = km.get("selected_train_silhouette", km.get("selected_silhouette", 0.0))
    km_test_sil = km.get("selected_test_silhouette", km.get("selected_silhouette", 0.0))
    km_full_sil = km.get("selected_full_silhouette", km.get("selected_silhouette", 0.0))
    hist_latest = poller.get("latest_historical_mango", {})

    # -------------------------------------------------------------------------
    # 2. LIVE MANDI MONITOR (VERY TOP, ABOVE HISTORICAL KPIs)
    # -------------------------------------------------------------------------
    st.markdown(
        """
        <div class="pm-sec-hdr pm-sec-hdr-live">
            <div>
                <div class="pm-sec-title">01 · Live Mandi Monitor</div>
                <div class="pm-sec-sub">Live price overview, Kafka replay &amp; AMIS feed status, Add Live Auction form, and Live Price Chart</div>
            </div>
            <span class="pm-sec-badge pm-sec-badge-live">LIVE OPERATIONS · SEPARATE FROM HISTORICAL AMIS</span>
        </div>
        """,
        unsafe_allow_html=True,
    )

    pcol1, pcol2, pcol3 = st.columns([3.5, 1.5, 1.5])
    with pcol1:
        st.markdown(
            f"""
            <div class="pm-status-bar">
                <b>AMIS Portal Checked:</b> {poller.get('last_checked', 'N/A')} &nbsp;|&nbsp;
                <b>Source Date:</b> {poller.get('source_date', '2026-10-20')} &nbsp;|&nbsp;
                <b>Status:</b> {poller.get('data_status', 'NO_NEW_OFFICIAL_MANGO_REPORT')} &nbsp;|&nbsp;
                <b>Topics:</b> <code>{TOPIC_OFFICIAL}</code>, <code>{TOPIC_REPLAY}</code>
            </div>
            """,
            unsafe_allow_html=True,
        )
    with pcol2:
        if st.button("Check Official AMIS Portal Live", type="primary", width="stretch"):
            st.session_state.live_poll_res = poll_live_amis_dedup()
            st.rerun()
    with pcol3:
        st.session_state.auto_tick = st.toggle("Auto-Tick Feed (2s)", value=st.session_state.auto_tick)

    stream_mode_choice = st.radio(
        "Select Live Feed Source",
        [
            "Combined Live View (Separate Traces: AMIS Replay + Official/Manual Auctions)",
            "Official AMIS Updates & Observed Auctions Only (MongoDB synced from amis-official-updates)",
            "Kafka Historical Replay Demo Only (mango-replay-demo · Genuine History, Not Live Auction)",
        ],
        horizontal=True,
    )

    # Always-visible, prominent Add Live Auction form (single source of truth; no second form anywhere)
    priority_mkts = ["Multan", "Lahore", "Bahawalpur", "Rahim Yar Khan", "Faisalabad", "Rawalpindi", "Sargodha"]
    auction_mkt_choices = priority_mkts + [m for m in mkt_sorted if m not in priority_mkts]
    with st.container(border=True):
        st.markdown("**Add Live Auction Entry** *(Publishes strictly to Kafka `amis-official-updates` -> Spark Structured Streaming -> MongoDB without altering Historical AMIS analytics)*")
        with st.form("manual_auction_form", clear_on_submit=False):
            fc1, fc2, fc3, fc4, fc5 = st.columns(5)
            with fc1:
                f_mkt = st.selectbox("Market", auction_mkt_choices)
            with fc2:
                f_var = st.selectbox("Mango Variety", varieties_list)
            with fc3:
                f_rate = st.number_input("Rate (PKR/kg)", min_value=20.0, max_value=2000.0, value=285.0, step=5.0)
            with fc4:
                f_grd = st.selectbox("Quality Grade", ["Grade A (Export)", "Grade A", "Grade B", "Standard Lot"])
            with fc5:
                f_qty = st.number_input("Lot Weight (kg)", min_value=10.0, max_value=20000.0, value=400.0, step=20.0)
            submitted = st.form_submit_button("Publish Live Auction to Kafka", type="primary")
            if submitted:
                px_kg = round(float(f_rate), 2)
                sold_pkr = round(px_kg * float(f_qty), 2)
                ev = {
                    "event_id": f"AUC-{uuid.uuid4().hex[:10].upper()}",
                    "source_mode": "MANUAL_OBSERVED_AUCTION",
                    "source": "Observed_Mandi_Auction_Entry",
                    "source_date": dt.datetime.now().strftime("%Y-%m-%d"),
                    "stream_timestamp": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                    "province": "Punjab",
                    "market": f_mkt,
                    "commodity": "Mango",
                    "variety": f_var,
                    "grade": f_grd,
                    "min_price_per_kg": px_kg,
                    "max_price_per_kg": px_kg,
                    "price_per_kg": px_kg,
                    "quantity_kg": round(float(f_qty), 2),
                    "sold_price_pkr": sold_pkr,
                    "unit": "PKR/kg",
                }
                ok, msg = publish_to_kafka_only(ev, TOPIC_OFFICIAL)
                if ok:
                    st.success(f"Published `{ev['event_id']}` ({f_mkt} · {f_var} at **Rs {px_kg:.2f}/kg**, lot total Rs {sold_pkr:,.0f}) to Kafka `{TOPIC_OFFICIAL}` ({msg}). Spark consumer (`code/11b_spark_streaming_consumer.py`) persists validated events to HDFS + MongoDB without altering Historical AMIS analytics.")
                else:
                    st.warning(f"Kafka broker on 127.0.0.1:9092 is currently offline ({msg}). Start Kafka + Spark consumer (`code/11b_spark_streaming_consumer.py --mode continuous`) before submitting live lots.")

    recent_obs = pd.DataFrame(data.get("recent_mango_observations", []))

    @st.fragment(run_every="2s" if st.session_state.auto_tick else None)
    def render_live_monitor():
        mongo_docs = fetch_mongo_live_events(limit=300)
        use_official_only = stream_mode_choice.startswith("Official")
        use_replay_only = stream_mode_choice.startswith("Kafka Historical")
        if mongo_docs:
            df_all_ev = pd.DataFrame(mongo_docs)
            if use_official_only:
                df_ticks = df_all_ev[df_all_ev["source_mode"].isin(["AMIS_OFFICIAL_POLL", "MANUAL_OBSERVED_AUCTION"])].copy()
            elif use_replay_only:
                df_ticks = df_all_ev[df_all_ev["source_mode"] == "AMIS_DAILY_REPLAY"].copy()
            else:
                df_ticks = df_all_ev.copy()
        else:
            df_ticks = pd.DataFrame()

        if use_official_only and df_ticks.empty:
            st.info(f"No new official off-season Mango updates published on amis.pk today (`{poller.get('data_status', 'NO_NEW_OFFICIAL_MANGO_REPORT')}`). Showing latest verified historical Mango rate (`{hist_latest.get('date','2026-10-20')} · {hist_latest.get('market','Hazro')} · Rs {hist_latest.get('fqp_per_kg',330)}/kg`) — or submit an observed auction lot above to stream through Kafka + Spark.")
            return

        if df_ticks.empty and not recent_obs.empty:
            df_ticks = recent_obs.copy().rename(columns={"date": "source_date", "mango_variety": "variety", "fqp_per_kg": "price_per_kg"})
            df_ticks["source_mode"] = "AMIS_DAILY_REPLAY"
            df_ticks["grade"] = "OFFICIAL_FQP"
            df_ticks["quantity_kg"] = None

        if sel_market != "All Mandis" and not df_ticks.empty:
            s = df_ticks[df_ticks["market"] == sel_market]
            if not s.empty:
                df_ticks = s
        if sel_varieties and len(sel_varieties) < len(varieties_list) and not df_ticks.empty:
            s = df_ticks[df_ticks["variety"].isin(sel_varieties)]
            if not s.empty:
                df_ticks = s

        df_replay = df_ticks[df_ticks["source_mode"] == "AMIS_DAILY_REPLAY"].copy()
        df_other = df_ticks[df_ticks["source_mode"] != "AMIS_DAILY_REPLAY"].copy()
        if st.session_state.auto_tick and not use_official_only and len(df_replay) > 25:
            win = 25 + (st.session_state.replay_cursor % max(1, len(df_replay) - 24))
            st.session_state.replay_cursor += 1
            df_replay = df_replay.iloc[:win]
        df_ticks = pd.concat([df_replay, df_other], ignore_index=True)
        if df_ticks.empty:
            st.info("No streaming events available for the current filter selection.")
            return

        df_ticks["tick_idx"] = range(1, len(df_ticks) + 1)

        latest_per_mkt = df_ticks.groupby("market").tail(2)
        tape_items = []
        for m_nm, grp in latest_per_mkt.groupby("market"):
            p_cur = float(grp["price_per_kg"].iloc[-1])
            p_prev = float(grp["price_per_kg"].iloc[0])
            d_m = p_cur - p_prev
            arrow = "▲" if d_m >= 0 else "▼"
            col_hex = t["secondary"] if d_m >= 0 else t["danger"]
            tape_items.append(f'<span style="margin-right:20px;"><b>{m_nm}</b> <span style="color:{col_hex};">Rs {p_cur:.1f}/kg {arrow} {d_m:+.1f}</span></span>')

        fmt_dt = pd.to_datetime(df_ticks["source_date"], errors="coerce").dt.strftime("%b %d").fillna(df_ticks["source_date"].astype(str))
        df_ticks["x_label"] = fmt_dt + " · #" + df_ticks["tick_idx"].astype(str)

        ses_high = float(df_ticks["price_per_kg"].max())
        ses_low = float(df_ticks["price_per_kg"].min())
        ses_mean = float(df_ticks["price_per_kg"].mean())
        last_r = df_ticks.iloc[-1]
        manual_cnt = int((df_ticks["source_mode"] == "MANUAL_OBSERVED_AUCTION").sum())
        official_cnt = int((df_ticks["source_mode"] == "AMIS_OFFICIAL_POLL").sum())
        replay_cnt = int((df_ticks["source_mode"] == "AMIS_DAILY_REPLAY").sum())

        lk1, lk2, lk3 = st.columns(3)
        with lk1:
            st.markdown(f'<div class="pm-kpi pm-kpi-live"><div class="pm-kpi-lbl">Latest Stream / Observed Rate</div><div class="pm-kpi-val">Rs {float(last_r["price_per_kg"]):.1f}/kg</div><div class="pm-kpi-sub" style="color:{t["secondary"]}">{last_r["market"]} · {last_r["variety"]} ({last_r["source_mode"]})</div></div>', unsafe_allow_html=True)
        with lk2:
            st.markdown(f'<div class="pm-kpi pm-kpi-live"><div class="pm-kpi-lbl">Feed Window Spread</div><div class="pm-kpi-val">Rs {ses_low:.0f}–{ses_high:.0f}/kg</div><div class="pm-kpi-sub" style="color:{t["info"]}">Mean Rs {ses_mean:.1f}/kg · {len(df_ticks)} Events</div></div>', unsafe_allow_html=True)
        with lk3:
            st.markdown(f'<div class="pm-kpi pm-kpi-live"><div class="pm-kpi-lbl">Stream Source Separation</div><div class="pm-kpi-val">{replay_cnt} Replay · {manual_cnt + official_cnt} Live</div><div class="pm-kpi-sub" style="color:{t["accent"]}">Latest Portal: {hist_latest.get("date","2026-10-20")} ({poller.get("data_status","NO_NEW_OFFICIAL_MANGO_REPORT")})</div></div>', unsafe_allow_html=True)

        st.markdown(f'<div class="pm-ticker">{"".join(tape_items[:12])}</div>', unsafe_allow_html=True)

        fig_live = go.Figure()
        sub_rep = df_ticks[df_ticks["source_mode"] == "AMIS_DAILY_REPLAY"]
        sub_off = df_ticks[df_ticks["source_mode"] == "AMIS_OFFICIAL_POLL"]
        sub_man = df_ticks[df_ticks["source_mode"] == "MANUAL_OBSERVED_AUCTION"]

        if not sub_rep.empty:
            fig_live.add_trace(go.Scatter(
                x=sub_rep["x_label"],
                y=sub_rep["price_per_kg"],
                mode="lines+markers",
                name="AMIS Historical Replay (mango-replay-demo)",
                line=dict(color=t["primary"], width=2.6),
                marker=dict(size=6, color=t["accent"]),
                fill="tozeroy",
                fillcolor="rgba(139, 92, 246, 0.16)" if st.session_state.theme_mode == "dark" else "rgba(109, 40, 217, 0.10)",
                hovertemplate="<b>%{customdata[0]} — %{customdata[1]}</b><br>Source Date: %{customdata[2]}<br>Price: Rs %{y:.2f}/kg<br>Source: AMIS_DAILY_REPLAY (Official Historical)<extra></extra>",
                customdata=sub_rep[["market", "variety", "source_date"]].values,
            ))
        if not sub_off.empty:
            fig_live.add_trace(go.Scatter(
                x=sub_off["x_label"],
                y=sub_off["price_per_kg"],
                mode="markers+lines",
                name="Official AMIS Portal Update (amis-official-updates)",
                line=dict(color=t["info"], width=1.8, dash="dot"),
                marker=dict(size=10, color=t["info"], symbol="square", line=dict(color="#FFFFFF", width=1)),
                hovertemplate="<b>%{customdata[0]} — %{customdata[1]}</b><br>Source Date: %{customdata[2]}<br>Price: Rs %{y:.2f}/kg<br>Source: AMIS_OFFICIAL_POLL<extra></extra>",
                customdata=sub_off[["market", "variety", "source_date"]].values,
            ))
        if not sub_man.empty:
            fig_live.add_trace(go.Scatter(
                x=sub_man["x_label"],
                y=sub_man["price_per_kg"],
                mode="markers" if len(sub_man) == 1 else "lines+markers",
                name="Manual Observed Auction (User Submitted)",
                line=dict(color=t["secondary"], width=2, dash="dot"),
                marker=dict(size=13, color=t["secondary"], symbol="diamond", line=dict(color="#FFFFFF", width=1.5)),
                hovertemplate="<b>%{customdata[0]} — %{customdata[1]}</b><br>Submitted Date: %{customdata[2]}<br>Price: Rs %{y:.2f}/kg<br>Source: MANUAL_OBSERVED_AUCTION (User Entry)<extra></extra>",
                customdata=sub_man[["market", "variety", "source_date"]].values,
            ))

        mean_ref_df = sub_rep if not sub_rep.empty else df_ticks
        mean_ref_df = mean_ref_df.copy()
        mean_ref_val = float(mean_ref_df["price_per_kg"].mean())
        fig_live.add_trace(go.Scatter(
            x=[df_ticks["x_label"].iloc[0], df_ticks["x_label"].iloc[-1]],
            y=[mean_ref_val, mean_ref_val],
            mode="lines",
            name=f"AMIS Baseline Mean (Rs {mean_ref_val:.1f}/kg)",
            line=dict(color=t["secondary"], width=1.8, dash="dash"),
        ))

        style_fig(fig_live, t, f"Live Price Chart — Source-Separated Feed ({sel_market})", height=410)
        fig_live.update_xaxes(title_text="Stream Order & Source Date", nticks=8, tickangle=-25)
        fig_live.update_yaxes(title_text="Rate (PKR / kg)")
        st.plotly_chart(fig_live, width="stretch")
        st.caption(f"Insight: Plotting {replay_cnt} `AMIS_DAILY_REPLAY`, {official_cnt} `AMIS_OFFICIAL_POLL`, and {manual_cnt} `MANUAL_OBSERVED_AUCTION` events as distinct traces spanning Rs {ses_low:.1f}–{ses_high:.1f}/kg without mixing sources.")

    render_live_monitor()

    st.markdown("---")

    # -------------------------------------------------------------------------
    # 3. HISTORICAL MARKET ANALYTICS (CLEARLY SEPARATED BELOW LIVE MONITOR)
    # -------------------------------------------------------------------------
    st.markdown(
        """
        <div class="pm-sec-hdr pm-sec-hdr-hist">
            <div>
                <div class="pm-sec-title">02 · Historical Market Analytics</div>
                <div class="pm-sec-sub">Multi-year official AMIS Punjab dataset (2020–2026) controlled by the top Global Filters (unaffected by manual auction entries)</div>
            </div>
            <span class="pm-sec-badge pm-sec-badge-hist">OFFICIAL AMIS HISTORICAL DATASET</span>
        </div>
        """,
        unsafe_allow_html=True,
    )

    k1, k2, k3, k4 = st.columns(4)
    with k1:
        st.markdown(f'<div class="pm-kpi"><div class="pm-kpi-lbl">Avg Historical Mango Rate</div><div class="pm-kpi-val">Rs {slice_avg:.2f}/kg</div><div class="pm-kpi-sub" style="color:{t["secondary"]}">{slice_rate_note}</div></div>', unsafe_allow_html=True)
    with k2:
        st.markdown(f'<div class="pm-kpi"><div class="pm-kpi-lbl">Filtered Mango / Raw AMIS Rows</div><div class="pm-kpi-val">{slice_obs:,}</div><div class="pm-kpi-sub" style="color:{t["primary"]}">{cleaning.get("clean_all_rows",0):,} Clean / {audit.get("total_rows",0):,} Raw AMIS</div></div>', unsafe_allow_html=True)
    with k3:
        st.markdown(
            f'<div class="pm-kpi" title="122 of 124 total AMIS Punjab markets report Mango wholesale rates; {km.get("qualified_markets",117)} mandis with >=20 reports qualify for K-Means.">'
            f'<div class="pm-kpi-lbl">Mango Mandis &amp; ML Holdout</div>'
            f'<div class="pm-kpi-val">{cleaning.get("unique_markets_mango",122)} of {cleaning.get("unique_markets_all",124)} Mandis</div>'
            f'<div class="pm-kpi-sub" style="color:{t["accent"]}">{km.get("qualified_markets",117)} K-Means · LR R² {lr_m.get("r2",0):.3f} · Sil {km_test_sil:.3f}</div></div>',
            unsafe_allow_html=True,
        )
    with k4:
        st.markdown(
            f'<div class="pm-kpi" title="Replayed historical AMIS Mango benchmark observation (not a live auction).">'
            f'<div class="pm-kpi-lbl">Latest Historical Official AMIS</div>'
            f'<div class="pm-kpi-val">Rs {hist_latest.get("fqp_per_kg", 330):.1f}/kg</div>'
            f'<div class="pm-kpi-sub" style="color:{t["primary"]}">{hist_latest.get("date","2026-10-20")} · {hist_latest.get("market","Hazro")} ({hist_latest.get("variety","Chaunsa")})</div></div>',
            unsafe_allow_html=True,
        )

    tab_hist, tab_ml, tab_stream = st.tabs([
        "Historical Analytics",
        "Machine Learning",
        "Streaming Monitor",
    ])

    with tab_hist:
        df_mkt_filt = df_mkt_all[df_mkt_all["observations"] >= min_obs_mkt].copy() if not df_mkt_all.empty else pd.DataFrame()
        if sel_varieties and len(sel_varieties) < len(varieties_list) and not df_mv_mat_all.empty:
            df_mv_mat = df_mv_mat_all[df_mv_mat_all["mango_variety"].isin(sel_varieties)]
            df_mkt_filt = (
                df_mv_mat.groupby("market", as_index=False)
                .agg(observations=("observations", "sum"), avg_fqp_kg=("avg_fqp_kg", "mean"), std_fqp_kg=("std_fqp_kg", "mean"), cv_pct=("cv_pct", "mean"), avg_spread_pct=("avg_spread_pct", "mean"))
            )
            df_mkt_filt = df_mkt_filt[df_mkt_filt["observations"] >= max(10, min_obs_mkt // 2)]
            df_mkt_filt["district"] = df_mkt_filt["market"]

        c1, c2 = st.columns(2)
        with c1:
            if not df_mkt_filt.empty:
                top_mkts = df_mkt_filt.nlargest(top_n_mkts, "avg_fqp_kg")
                if sel_market != "All Mandis" and sel_market not in top_mkts["market"].values:
                    sel_row = df_mkt_filt[df_mkt_filt["market"] == sel_market]
                    if sel_row.empty and not df_mkt_all.empty:
                        sel_row = df_mkt_all[df_mkt_all["market"] == sel_market]
                    if not sel_row.empty:
                        top_mkts = pd.concat([top_mkts.iloc[:-1], sel_row.iloc[:1]], ignore_index=True)
                top_mkts = top_mkts.sort_values("avg_fqp_kg")
                bar_cols = [
                    t["secondary"] if m == sel_market else t["primary"]
                    for m in top_mkts["market"]
                ]
                fig_q1 = go.Figure(go.Bar(
                    x=top_mkts["avg_fqp_kg"],
                    y=top_mkts["market"],
                    orientation="h",
                    marker=dict(color=bar_cols),
                    text=top_mkts["avg_fqp_kg"].map(lambda v: f"Rs {v:.1f}"),
                    textposition="outside",
                    cliponaxis=False,
                ))
                style_fig(fig_q1, t, f"Q1: Top {top_n_mkts} Highest-Priced Punjab Mandis", height=420)
                fig_q1.update_layout(margin=dict(l=148, r=48, t=74, b=48))
                fig_q1.update_xaxes(title_text="Average FQP (PKR / kg)", range=[0, top_mkts["avg_fqp_kg"].max() * 1.18])
                st.plotly_chart(fig_q1, width="stretch")
                best_m = top_mkts.iloc[-1]
                low_m = df_mkt_filt.loc[df_mkt_filt["avg_fqp_kg"].idxmin()]
                st.caption(f"Insight (Q1): {best_m['market']} records the highest mean wholesale rate (Rs {best_m['avg_fqp_kg']:.2f}/kg) while {low_m['market']} trades lowest (Rs {low_m['avg_fqp_kg']:.2f}/kg).")

        with c2:
            df_v_plot = df_var_all.copy()
            if sel_market != "All Mandis" and not df_mv_mat_all.empty:
                mv_mkt = df_mv_mat_all[df_mv_mat_all["market"] == sel_market]
                if not mv_mkt.empty:
                    df_v_plot = mv_mkt.merge(df_var_all[["mango_variety", "median_fqp_kg", "markets"]], on="mango_variety", how="left")
                    df_v_plot["median_fqp_kg"] = df_v_plot["median_fqp_kg"].fillna(df_v_plot["avg_fqp_kg"])
                    df_v_plot["markets"] = df_v_plot["markets"].fillna(1)
            elif (sel_year != "All Years (2020–2026)" or sel_month > 0) and not mv_slice.empty:
                grp_v = mv_slice.groupby("mango_variety", as_index=False).apply(
                    lambda g: pd.Series({
                        "avg_fqp_kg": round(float((g["avg_fqp_kg"] * g["observations"]).sum() / max(1, g["observations"].sum())), 2),
                        "observations": int(g["observations"].sum()),
                    }),
                    include_groups=False,
                )
                df_v_plot = grp_v.merge(df_var_all[["mango_variety", "median_fqp_kg", "markets"]], on="mango_variety", how="left").sort_values("avg_fqp_kg", ascending=False)
            df_v_plot = df_v_plot[df_v_plot["mango_variety"].isin(sel_varieties)] if sel_varieties else df_v_plot
            if not df_v_plot.empty:
                fig_var = go.Figure([
                    go.Bar(x=df_v_plot["mango_variety"], y=df_v_plot["avg_fqp_kg"], name="Mean FQP (Slice)", marker_color=t["primary"], text=df_v_plot["avg_fqp_kg"].map(lambda v: f"Rs {v:.0f}"), textposition="outside"),
                    go.Bar(x=df_v_plot["mango_variety"], y=df_v_plot["median_fqp_kg"], name="Median FQP (Overall)", marker_color=t["accent"]),
                ])
                style_fig(fig_var, t, f"Q1: Variety Wholesale Benchmark ({sel_market})", height=420)
                fig_var.update_layout(barmode="group")
                fig_var.update_yaxes(title_text="Price (PKR / kg)", range=[0, df_v_plot["avg_fqp_kg"].max() * 1.18])
                st.plotly_chart(fig_var, width="stretch")
                top_v = df_v_plot.sort_values("avg_fqp_kg", ascending=False).iloc[0]
                st.caption(f"Insight (Q1): {top_v['mango_variety']} leads selected varieties at Rs {top_v['avg_fqp_kg']:.2f}/kg in `{sel_market}`.")

        df_dv_all = pd.DataFrame(data.get("daily_variety", []))
        if sel_year == "All Years (2020–2026)" and not mv_slice.empty:
            plot_df = mv_slice.copy()
            plot_df["plot_date"] = pd.to_datetime(plot_df["year_month"] + "-01")
            fig_tr = px.line(plot_df, x="plot_date", y="avg_fqp_kg", color="mango_variety", markers=True, color_discrete_sequence=t["palette"])
            style_fig(fig_tr, t, "Q2: Multi-Year Wholesale Price Date Timeline (2020–2026)", height=440)
            fig_tr.update_xaxes(title_text="Reporting Date", type="date", tickformat="%b %Y", hoverformat="%b %Y", rangeslider=dict(visible=True, thickness=0.06))
        elif not df_dv_all.empty:
            plot_df = df_dv_all[df_dv_all["year"].astype(str) == sel_year].copy()
            if sel_varieties:
                plot_df = plot_df[plot_df["mango_variety"].isin(sel_varieties)]
            plot_df["plot_date"] = pd.to_datetime(plot_df["date"])
            if sel_month > 0:
                plot_df = plot_df[plot_df["plot_date"].dt.month == sel_month]
            fig_tr = px.line(plot_df, x="plot_date", y="avg_fqp_kg", color="mango_variety", markers=True, color_discrete_sequence=t["palette"])
            style_fig(fig_tr, t, f"Q2: Daily Harvest Date Timeline ({sel_year})", height=440)
            fig_tr.update_xaxes(title_text="Observation Date", type="date", tickformat="%d %b %Y", hoverformat="%d %b %Y", rangeslider=dict(visible=True, thickness=0.06))
        else:
            fig_tr = go.Figure()
        fig_tr.update_yaxes(title_text="Average Rate (PKR / kg)")
        st.plotly_chart(fig_tr, width="stretch")
        st.caption("Insight (Q2): Wholesale rates trace recurring June–July peak-harvest dips followed by late-season premiums alongside rising 2020–2026 inflation.")

        c3, c4 = st.columns(2)
        with c3:
            if sel_year == "All Years (2020–2026)" and sel_month == 0 and sel_var == "All Varieties":
                df_sea = pd.DataFrame(data.get("season_summary", []))
            elif not mv_slice.empty:
                tmp_s = mv_slice.copy()
                tmp_s["season"] = tmp_s["month"].map(lambda m: "Early Season (Apr-May)" if int(m) <= 5 else ("Peak Harvest (Jun-Jul)" if int(m) <= 7 else ("Mid-Late Season (Aug)" if int(m) == 8 else "Late Season (Sep-Oct)")))
                df_sea = tmp_s.groupby("season", as_index=False)["observations"].sum().sort_values("observations", ascending=False)
            else:
                df_sea = pd.DataFrame()
            if not df_sea.empty:
                fig_dn = px.pie(df_sea, names="season", values="observations", hole=0.52, color_discrete_sequence=t["palette"])
                style_fig(fig_dn, t, "Q2: Harvest Season Observation Share (Donut)", height=410)
                fig_dn.update_traces(textinfo="percent", textposition="inside", textfont_size=12.5)
                fig_dn.update_layout(margin=dict(l=20, r=20, t=74, b=72), legend=dict(orientation="h", y=-0.16, x=0.5, xanchor="center", font=dict(color=t["text"], size=12)))
                st.plotly_chart(fig_dn, width="stretch")
                top_sea = df_sea.iloc[0]
                sea_pct = 100.0 * top_sea["observations"] / max(1, df_sea["observations"].sum())
                st.caption(f"Insight (Q2): {top_sea['season']} contributes {sea_pct:.1f}% ({int(top_sea['observations']):,} obs) in the selected slice.")
        with c4:
            df_heat = pd.DataFrame(data.get("month_variety_heatmap", []))
            if not df_heat.empty:
                if sel_varieties:
                    df_heat = df_heat[df_heat["mango_variety"].isin(sel_varieties)]
                if sel_month > 0:
                    df_heat = df_heat[df_heat["month"] == sel_month]
                if not df_heat.empty:
                    piv = df_heat.pivot(index="mango_variety", columns="month", values="avg_fqp_kg")
                    piv.columns = [dt.date(2025, int(m), 1).strftime("%b") for m in piv.columns]
                    fig_hm = px.imshow(piv, text_auto=".0f", aspect="auto", color_continuous_scale=[[0, t["surface2"]], [0.5, t["primary"]], [1, t["accent"]]])
                    style_fig(fig_hm, t, "Q2: Harvest Calendar Heatmap (Variety x Month)", height=410)
                    st.plotly_chart(fig_hm, width="stretch")
                    st.caption("Insight (Q2): Early-May arrivals trade high before summer glut softens June rates, while late September–October Chaunsa commands peak scarcity premiums.")

        v1, v2 = st.columns(2)
        with v1:
            if not df_mkt_filt.empty:
                fig_vol = px.scatter(df_mkt_filt, x="avg_fqp_kg", y="std_fqp_kg", size="observations", color="cv_pct", hover_name="market", color_continuous_scale=[[0, t["secondary"]], [0.5, t["primary"]], [1, t["accent"]]])
                if sel_market != "All Mandis":
                    sel_v_row = df_mkt_filt[df_mkt_filt["market"] == sel_market]
                    if not sel_v_row.empty:
                        fig_vol.add_trace(go.Scatter(
                            x=sel_v_row["avg_fqp_kg"], y=sel_v_row["std_fqp_kg"],
                            mode="markers", name=f"Selected: {sel_market}",
                            marker=dict(size=18, color=t["secondary"], symbol="star", line=dict(color="#FFFFFF", width=1.5)),
                        ))
                style_fig(fig_vol, t, "Q3: Market Price Volatility — Mean vs Std Dev & CV%", height=420)
                fig_vol.update_xaxes(title_text="Average Wholesale Rate (PKR / kg)")
                fig_vol.update_yaxes(title_text="Price Standard Deviation (PKR / kg)")
                st.plotly_chart(fig_vol, width="stretch")
                v_top = df_mkt_filt.loc[df_mkt_filt["cv_pct"].idxmax()]
                st.caption(f"Insight (Q3): {v_top['market']} exhibits the highest wholesale volatility (CV = {v_top['cv_pct']:.1f}%, StdDev = Rs {v_top['std_fqp_kg']:.2f}/kg) across seasonal transitions.")
        with v2:
            df_mheat = pd.DataFrame(data.get("mandi_month_heatmap", []))
            if not df_mheat.empty:
                if sel_month in (5, 6, 7, 8, 9, 10):
                    df_mheat = df_mheat[df_mheat["month"] == sel_month]
                piv_m = df_mheat.pivot(index="market", columns="month", values="avg_fqp_kg")
                piv_m.columns = [dt.date(2025, int(m), 1).strftime("%b") for m in piv_m.columns]
                fig_mhm = px.imshow(piv_m, text_auto=".0f", aspect="auto", color_continuous_scale=[[0, t["surface2"]], [0.5, t["primary"]], [1, t["accent"]]])
                style_fig(fig_mhm, t, "Q2/Q3: Top 10 Mandis x Month Heatmap (May–Oct)", height=420)
                st.plotly_chart(fig_mhm, width="stretch")
                st.caption("Insight (Mandi x Month): Across top 10 reporting mandis, peak June–July supply suppresses rates before September–October late Chaunsa spikes.")

    # -------------------------------------------------------------------------
    # 4. MACHINE LEARNING ANALYTICS
    # -------------------------------------------------------------------------
    with tab_ml:
        m1, m2 = st.columns(2)
        with m1:
            df_assign = pd.DataFrame(km.get("market_assignments", []))
            if not df_assign.empty:
                fig_km = px.scatter(df_assign, x="avg_fqp_per_kg", y="std_fqp_per_kg", size="reporting_obs", color="cluster_name", symbol="split" if "split" in df_assign.columns else None, hover_name="market", color_discrete_sequence=t["palette"])
                if sel_market != "All Mandis":
                    km_sel = df_assign[df_assign["market"] == sel_market]
                    if not km_sel.empty:
                        fig_km.add_trace(go.Scatter(
                            x=km_sel["avg_fqp_per_kg"], y=km_sel["std_fqp_per_kg"],
                            mode="markers", name=f"Selected: {sel_market}",
                            marker=dict(size=16, color=t["info"], symbol="diamond", line=dict(color="#FFFFFF", width=1.5)),
                        ))
                style_fig(fig_km, t, f"Stage 6(b): K-Means Mandi Tiers (k={km.get('selected_k')}, Test Sil={km_test_sil:.3f} / Full={km_full_sil:.3f})", height=420)
                fig_km.update_xaxes(title_text="Market Mean Price (PKR / kg)")
                fig_km.update_yaxes(title_text="Market Std Dev (PKR / kg)")
                st.plotly_chart(fig_km, width="stretch")
                st.caption(f"Insight (K-Means): Splitting {km.get('qualified_markets',117)} Punjab mandis 80/20 ({km.get('train_markets',95)}/{km.get('test_markets',22)}) with train-selected k={km.get('selected_k')} (Train Sil={km_train_sil:.4f}) yields 1-shot Held-Out Test Sil={km_test_sil:.4f} (Full={km_full_sil:.4f}).")

            df_sw = pd.DataFrame(km.get("k_sweep", []))
            if not df_sw.empty:
                fig_sw = go.Figure()
                sw_col = "train_silhouette" if "train_silhouette" in df_sw.columns else "silhouette"
                fig_sw.add_trace(go.Scatter(x=df_sw["k"], y=df_sw[sw_col], mode="lines+markers", name="Training Silhouette Sweep", line=dict(color=t["primary"], width=2.5)))
                fig_sw.add_trace(go.Scatter(
                    x=[km.get("selected_k")],
                    y=[km_test_sil],
                    mode="markers",
                    name=f"Held-Out Test (Evaluated Once: {km_test_sil:.4f})",
                    marker=dict(color=t["secondary"], size=13, symbol="star"),
                ))
                style_fig(fig_sw, t, "K-Means Training Model Selection (k = 2..6) & 1-Shot Test Eval", height=310)
                fig_sw.update_yaxes(title_text="Silhouette Score")
                st.plotly_chart(fig_sw, width="stretch")
                st.caption(f"Insight (K-Means Selection): Selection strictly optimizes Training Silhouette across k=2..6, picking k={km.get('selected_k')} ({km_train_sil:.4f}) before single evaluation on 22 untouched test mandis ({km_test_sil:.4f}).")

        with m2:
            df_pred = pd.DataFrame(reg.get("mango_test_predictions_sample", []))
            if not df_pred.empty:
                if sel_var != "All Varieties" and "mango_variety" in df_pred.columns:
                    sub_p = df_pred[df_pred["mango_variety"] == sel_var]
                    if not sub_p.empty:
                        df_pred = sub_p
                fig_ml = go.Figure()
                fig_ml.add_trace(go.Scatter(x=df_pred["actual_fqp_kg"], y=df_pred["predicted_rf_kg"], mode="markers", name=f"RandomForest (R²={rf_m.get('r2',0):.3f})", marker=dict(color=t["accent"], size=6, opacity=0.52), text=df_pred["date"] + " · " + df_pred["market"]))
                mx_vals = [df_pred["actual_fqp_kg"].max(), df_pred["predicted_rf_kg"].max()]
                if "predicted_lr_kg" in df_pred.columns:
                    mx_vals.append(df_pred["predicted_lr_kg"].max())
                    fig_ml.add_trace(go.Scatter(x=df_pred["actual_fqp_kg"], y=df_pred["predicted_lr_kg"], mode="markers", name=f"LinearRegression (R²={lr_m.get('r2',0):.3f})", marker=dict(color=t["secondary"], size=7, opacity=0.78), text=df_pred["date"] + " · " + df_pred["market"]))
                mx = max(mx_vals) * 1.05
                fig_ml.add_trace(go.Scatter(x=[0, mx], y=[0, mx], mode="lines", name="Ideal y = x", line=dict(color=t["primary"], dash="dash")))
                style_fig(fig_ml, t, "Stage 6(a): Chronological Holdout — LR vs RandomForest", height=420)
                fig_ml.update_xaxes(title_text="Actual Next-Observation FQP (PKR / kg)", range=[0, mx])
                fig_ml.update_yaxes(title_text="Predicted FQP (PKR / kg)", range=[0, mx])
                st.plotly_chart(fig_ml, width="stretch")
                st.caption(f"Insight (Regression): LinearRegression achieves lower holdout error (MAE Rs {lr_m.get('mae',0):.2f}/kg, R²={lr_m.get('r2',0):.4f}) than RandomForest (MAE Rs {rf_m.get('mae',0):.2f}/kg, R²={rf_m.get('r2',0):.4f}) because linear lag weights extrapolate past pre-2026 tree ceilings.")

            fi = reg.get("feature_importances", {})
            if fi:
                df_fi = pd.DataFrame([{"feature": k, "importance": v} for k, v in fi.items()]).sort_values("importance")
                fig_fi = px.bar(df_fi, x="importance", y="feature", orientation="h", color_discrete_sequence=[t["primary"]])
                style_fig(fig_fi, t, "Random Forest Feature Importances (Backward Lag Window)", height=310)
                fig_fi.update_layout(margin=dict(l=165, r=36, t=74, b=48))
                st.plotly_chart(fig_fi, width="stretch")
                st.caption("Insight (Features): Immediate previous-observation price (52.5%) and previous 7-observation rolling mean (31.6%) dominate short-term mandi price forecasting.")

    # -------------------------------------------------------------------------
    # 5. STREAMING MONITOR
    # -------------------------------------------------------------------------
    with tab_stream:
        df_comm = pd.DataFrame(data.get("commodity_overview", []))
        if not df_comm.empty:
            fig_scale = px.bar(
                df_comm.sort_values("total_observations", ascending=True),
                x="total_observations",
                y="commodity",
                color="is_mango",
                color_discrete_map={True: t["accent"], False: t["primary"]},
                orientation="h",
                text="total_observations",
            )
            style_fig(fig_scale, t, f"Full Official AMIS Punjab Scale ({df_comm['total_observations'].sum():,} Clean Rows)", height=470)
            fig_scale.update_layout(margin=dict(l=148, r=48, t=74, b=48))
            fig_scale.update_traces(texttemplate="%{text:,}", textposition="outside", cliponaxis=False)
            fig_scale.update_xaxes(title_text="Genuine AMIS Observations", range=[0, df_comm["total_observations"].max() * 1.18])
            st.plotly_chart(fig_scale, width="stretch")
            st.caption("Insight (Scale): Combining 6 year-round Punjab crops with all 7 official Mango varieties reaches 577,909 genuine raw records (72.61 MB CSV) in HDFS without synthetic duplication.")

        s1, s2 = st.columns(2)
        with s1:
            st.markdown("**Kafka Dual-Topic & Spark Structured Streaming Metrics**")
            st.json(stream_meta)
            st.markdown("**Raw HDFS vs PySpark Cleaned Audit**")
            st.json({"hdfs_raw": data.get("hdfs", {}), "cleaning_summary": cleaning})
        with s2:
            st.markdown("**Latest Synchronized Market Rates (`bigdata_project.latest_market_rates`)**")
            latest_df = pd.DataFrame(data.get("latest_market_rates", []))
            if not latest_df.empty:
                cols = [c for c in ["source_mode", "source_date", "market", "variety", "grade", "price_per_kg", "kafka_topic"] if c in latest_df.columns]
                st.dataframe(latest_df[cols], width="stretch")
            else:
                st.info("Run `code/11b_spark_streaming_consumer.py` to populate `latest_market_rates` in MongoDB.")


if __name__ == "__main__":
    main()
