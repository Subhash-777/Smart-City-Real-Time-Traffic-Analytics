#!/usr/bin/env python3
"""
Phase 5 - Live Streamlit Dashboard
Smart City Traffic Congestion — Real-Time Monitoring
Reads from MongoDB predictions collection every 5 seconds.
"""

import sys
import os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.dirname(__file__))

import streamlit as st
import plotly.express as px
import plotly.graph_objects as go
from plotly.subplots import make_subplots
import pandas as pd
from datetime import datetime
from streamlit_autorefresh import st_autorefresh

import db_connector as db

# ── Page config ───────────────────────────────────────────────────────────────
st.set_page_config(
    page_title="Smart City Traffic",
    page_icon="🚦",
    layout="wide",
    initial_sidebar_state="collapsed"
)

# ── Custom CSS ────────────────────────────────────────────────────────────────
st.markdown("""
<style>
    .main { background-color: #0e1117; }
    .block-container { padding-top: 1rem; padding-bottom: 0rem; }
    .metric-card {
        background: linear-gradient(135deg, #1e2130, #252a3a);
        border-radius: 12px; padding: 20px;
        border-left: 4px solid;
        box-shadow: 0 4px 15px rgba(0,0,0,0.3);
        margin: 5px 0;
    }
    .card-high   { border-color: #ff4b4b; }
    .card-medium { border-color: #ffa500; }
    .card-low    { border-color: #00cc66; }
    .card-total  { border-color: #4a9eff; }
    .card-title  { font-size:14px; color:#8892a4; margin-bottom:8px; }
    .card-value  { font-size:36px; font-weight:700; }
    .val-high    { color:#ff4b4b; }
    .val-medium  { color:#ffa500; }
    .val-low     { color:#00cc66; }
    .val-total   { color:#4a9eff; }
    div[data-testid="stHorizontalBlock"] { gap: 0.5rem; }
    .status-dot { height:10px; width:10px; border-radius:50%;
                  display:inline-block; margin-right:6px; }
    .dot-live { background:#00cc66; animation: pulse 1.5s infinite; }
    @keyframes pulse {
        0%   { box-shadow: 0 0 0 0 rgba(0,204,102,0.6); }
        70%  { box-shadow: 0 0 0 8px rgba(0,204,102,0); }
        100% { box-shadow: 0 0 0 0 rgba(0,204,102,0); }
    }
</style>
""", unsafe_allow_html=True)

# ── Auto-refresh every 5 seconds ──────────────────────────────────────────────
refresh_count = st_autorefresh(interval=5000, key="traffic_refresh")

# ── Header ────────────────────────────────────────────────────────────────────
col_title, col_status = st.columns([3, 1])
with col_title:
    st.markdown("## 🚦 Smart City Traffic — Live Dashboard")
with col_status:
    total = db.get_total_processed()
    now   = datetime.now().strftime("%H:%M:%S")
    st.markdown(f"""
    <div style='text-align:right; padding-top:12px;'>
        <span class='status-dot dot-live'></span>
        <span style='color:#00cc66; font-weight:600;'>LIVE</span>
        <span style='color:#8892a4; font-size:13px;'> | {now} | {total:,} records</span>
    </div>""", unsafe_allow_html=True)

st.markdown("---")

# ── KPI Cards ─────────────────────────────────────────────────────────────────
counts = db.get_congestion_counts()
c1, c2, c3, c4 = st.columns(4)

def kpi_card(col, css_class, val_class, icon, title, value, subtitle="last 100 msgs"):
    col.markdown(f"""
    <div class='metric-card {css_class}'>
        <div class='card-title'>{icon} {title}</div>
        <div class='card-value {val_class}'>{value}</div>
        <div style='font-size:11px; color:#636e82; margin-top:4px;'>{subtitle}</div>
    </div>""", unsafe_allow_html=True)

kpi_card(c1, "card-high",   "val-high",   "🔴", "HIGH Congestion",
         counts["High"],   f"{counts['High']/max(counts['Total'],1)*100:.0f}% of traffic")
kpi_card(c2, "card-medium", "val-medium", "🟡", "MEDIUM Congestion",
         counts["Medium"], f"{counts['Medium']/max(counts['Total'],1)*100:.0f}% of traffic")
kpi_card(c3, "card-low",    "val-low",    "🟢", "LOW Congestion",
         counts["Low"],    f"{counts['Low']/max(counts['Total'],1)*100:.0f}% of traffic")
kpi_card(c4, "card-total",  "val-total",  "📡", "Total Processed",
         f"{total:,}", "all-time predictions")

st.markdown("<br>", unsafe_allow_html=True)

# ── Row 2: Sensor Status + Latest Predictions ─────────────────────────────────
col_left, col_right = st.columns([1, 1.6])

with col_left:
    st.markdown("#### 📍 Sensor Zone Status")
    loc_df = db.get_location_stats()
    if not loc_df.empty:
        LABEL_EMOJI = {"High": "🔴", "Medium": "🟡", "Low": "🟢"}
        for _, row in loc_df.iterrows():
            emoji  = LABEL_EMOJI.get(row["latest_label"], "⚪")
            color  = {"High":"#ff4b4b","Medium":"#ffa500","Low":"#00cc66"}.get(row["latest_label"],"#8892a4")
            st.markdown(f"""
            <div style='background:#1e2130; border-radius:10px; padding:12px 16px;
                        margin-bottom:8px; border-left:3px solid {color};'>
                <span style='font-size:16px;'>{emoji}</span>
                <b style='color:#e0e4ef;'> {row["location_id"]}</b>
                <span style='color:#8892a4; font-size:13px;'> — {row["zone"]}</span><br>
                <span style='color:#8892a4; font-size:12px;'>
                    Vol: <b style='color:#e0e4ef;'>{row["latest_volume"]}</b> veh/hr &nbsp;|&nbsp;
                    Speed: <b style='color:#e0e4ef;'>{row["latest_speed"]}</b> km/h &nbsp;|&nbsp;
                    <span style='color:{color};font-weight:600;'>{row["latest_label"]}</span>
                </span>
            </div>""", unsafe_allow_html=True)
    else:
        st.info("Waiting for sensor data...")

with col_right:
    st.markdown("#### 📋 Latest 12 Predictions")
    latest_df = db.get_latest_records(12)
    if not latest_df.empty:
        def style_label(val):
            colors = {"High": "background-color:#3d1515;color:#ff4b4b;font-weight:700",
                      "Medium": "background-color:#3d2e10;color:#ffa500;font-weight:700",
                      "Low":    "background-color:#0d3320;color:#00cc66;font-weight:700"}
            return colors.get(val, "")

        display_df = latest_df.rename(columns={
            "location_id": "Sensor", "zone": "Zone",
            "vehicle_count": "Volume", "avg_speed": "Speed (km/h)",
            "congestion_label": "Congestion", "weather_main": "Weather",
            "temperature_c": "Temp (°C)", "timestamp": "Time"
        })
        display_df["Time"] = display_df["Time"].str[11:19]  # show HH:MM:SS only

        styled = display_df.style.map(style_label, subset=["Congestion"])
        st.dataframe(styled, use_container_width=True, height=280, hide_index=True)
    else:
        st.info("No predictions yet. Make sure the Kafka producer and Spark stream are running.")

st.markdown("<br>", unsafe_allow_html=True)

# ── Row 3: Time-Series Chart + Congestion Distribution ────────────────────────
col_ts, col_dist = st.columns([1.8, 1])

with col_ts:
    st.markdown("#### 📈 Traffic Volume — Last 15 Minutes")
    ts_df = db.get_timeseries(15)
    if not ts_df.empty and len(ts_df) > 2:
        COLOR_MAP = {"A1":"#ff4b4b","A2":"#ff8c00","A3":"#00cc66",
                     "A4":"#4a9eff","A5":"#cc66ff"}
        fig = px.line(
            ts_df, x="timestamp", y="vehicle_count",
            color="location_id", color_discrete_map=COLOR_MAP,
            labels={"timestamp":"Time","vehicle_count":"Vehicles/hr",
                    "location_id":"Sensor"},
            template="plotly_dark",
        )
        # Add threshold lines
        fig.add_hline(y=4000, line_dash="dot", line_color="#ff4b4b",
                      annotation_text="High threshold (4000)",
                      annotation_font_color="#ff4b4b")
        fig.add_hline(y=2000, line_dash="dot", line_color="#ffa500",
                      annotation_text="Medium threshold (2000)",
                      annotation_font_color="#ffa500")
        fig.update_layout(
            plot_bgcolor="#0e1117", paper_bgcolor="#0e1117",
            font_color="#e0e4ef", height=300,
            legend=dict(orientation="h", y=-0.25, x=0),
            margin=dict(t=20, b=60, l=50, r=20),
            xaxis=dict(showgrid=True, gridcolor="#1e2130"),
            yaxis=dict(showgrid=True, gridcolor="#1e2130"),
        )
        fig.update_traces(line=dict(width=2.5))
        st.plotly_chart(fig, use_container_width=True)
    else:
        st.info("Collecting time-series data... (need ~2 minutes of data)")

with col_dist:
    st.markdown("#### 🍩 Congestion Distribution")
    if counts["Total"] > 0:
        pie_fig = go.Figure(data=[go.Pie(
            labels=["High", "Medium", "Low"],
            values=[counts["High"], counts["Medium"], counts["Low"]],
            hole=0.55,
            marker=dict(colors=["#ff4b4b", "#ffa500", "#00cc66"],
                        line=dict(color="#0e1117", width=2)),
            textinfo="label+percent",
            textfont=dict(size=13, color="#e0e4ef"),
            showlegend=False,
        )])
        pie_fig.update_layout(
            plot_bgcolor="#0e1117", paper_bgcolor="#0e1117",
            font_color="#e0e4ef", height=300,
            margin=dict(t=20, b=20, l=10, r=10),
            annotations=[dict(
                text=f"<b>{counts['Total']}</b><br>msgs",
                x=0.5, y=0.5, font_size=16, showarrow=False,
                font_color="#e0e4ef"
            )]
        )
        st.plotly_chart(pie_fig, use_container_width=True)

st.markdown("<br>", unsafe_allow_html=True)

# ── Row 4: Hotspot Heatmap (Bar Chart) ────────────────────────────────────────
st.markdown("#### 🔥 Congestion Hotspots — Location Breakdown")
loc_df = db.get_location_stats()
if not loc_df.empty:
    bar_df = loc_df[["location_id","zone","high_count","med_count","low_count"]].copy()
    bar_df["label"] = bar_df["location_id"] + "\n" + bar_df["zone"]
    bar_fig = go.Figure()
    bar_fig.add_trace(go.Bar(
        name="High",   x=bar_df["label"], y=bar_df["high_count"],
        marker_color="#ff4b4b",
    ))
    bar_fig.add_trace(go.Bar(
        name="Medium", x=bar_df["label"], y=bar_df["med_count"],
        marker_color="#ffa500",
    ))
    bar_fig.add_trace(go.Bar(
        name="Low",    x=bar_df["label"], y=bar_df["low_count"],
        marker_color="#00cc66",
    ))
    bar_fig.update_layout(
        barmode="stack",
        plot_bgcolor="#0e1117", paper_bgcolor="#0e1117",
        font_color="#e0e4ef", height=260,
        legend=dict(orientation="h", y=1.1, x=0),
        margin=dict(t=40, b=20, l=50, r=20),
        xaxis=dict(showgrid=False),
        yaxis=dict(showgrid=True, gridcolor="#1e2130", title="Prediction Count"),
        template="plotly_dark",
    )
    st.plotly_chart(bar_fig, use_container_width=True)

# ── Footer ────────────────────────────────────────────────────────────────────
st.markdown("---")
st.markdown(
    "<div style='text-align:center; color:#636e82; font-size:12px;'>"
    "🚦 Smart City Traffic Analytics &nbsp;|&nbsp; "
    "Stack: Kafka → Spark Structured Streaming → Random Forest → MongoDB → Streamlit &nbsp;|&nbsp; "
    "Auto-refreshes every 5 seconds"
    "</div>",
    unsafe_allow_html=True
)
