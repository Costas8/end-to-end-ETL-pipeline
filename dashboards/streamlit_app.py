from __future__ import annotations

import os
from datetime import datetime, timedelta, timezone

import pandas as pd
import streamlit as st
from dotenv import load_dotenv
from sqlalchemy import create_engine, text

load_dotenv()

st.set_page_config(page_title="Open-Meteo ETL Dashboard", layout="wide")

DATABASE_URL = os.getenv("DATABASE_URL")
if not DATABASE_URL:
    user = os.getenv("POSTGRES_USER", "etl_user")
    password = os.getenv("POSTGRES_PASSWORD", "etl_pass")
    host = os.getenv("POSTGRES_HOST", "localhost")
    port = os.getenv("POSTGRES_PORT", "5432")
    db = os.getenv("POSTGRES_DB", "etl_db")
    DATABASE_URL = f"postgresql+psycopg://{user}:{password}@{host}:{port}/{db}"

engine = create_engine(DATABASE_URL, pool_pre_ping=True)

st.title("🌍 Global Weather ETL Dashboard")

tab_data, tab_pipeline = st.tabs(["🌦 Weather Data", "📊 Pipeline Statistics"])

# Sidebar filters
with engine.begin() as conn:
    cities_df = pd.read_sql("SELECT DISTINCT city FROM etl.weather_hourly ORDER BY city;", conn)

city_options = ["All"] + cities_df["city"].tolist()

with st.sidebar:
    st.header("Filters")
    selected_city = st.selectbox("City", city_options)
    days = st.slider("Lookback (days)", min_value=1, max_value=30, value=7)

since = datetime.now(timezone.utc) - timedelta(days=int(days))


def read_latest(selected_city: str) -> pd.DataFrame:
    if selected_city == "All":
        q = text(
            """
            SELECT *
            FROM etl.v_weather_latest_city
            WHERE ts_utc >= :since
            ORDER BY city;
            """
        )
        return pd.read_sql(q, engine, params={"since": since})

    q = text(
        """
        SELECT *
        FROM etl.v_weather_latest_city
        WHERE city = :city
          AND ts_utc >= :since
        ORDER BY city;
        """
    )
    return pd.read_sql(q, engine, params={"city": selected_city, "since": since})


def read_daily(selected_city: str) -> pd.DataFrame:
    if selected_city == "All":
        q = text(
            """
            SELECT *
            FROM etl.v_weather_daily_city
            WHERE day_utc >= :since
            ORDER BY day_utc DESC, city;
            """
        )
        return pd.read_sql(q, engine, params={"since": since})

    q = text(
        """
        SELECT *
        FROM etl.v_weather_daily_city
        WHERE city = :city
          AND day_utc >= :since
        ORDER BY day_utc DESC, city;
        """
    )
    return pd.read_sql(q, engine, params={"city": selected_city, "since": since})


with tab_data:
    st.subheader("Latest Observations")
    latest_df = read_latest(selected_city)
    st.dataframe(latest_df, use_container_width=True)

    st.divider()
    st.subheader("Daily Aggregates")
    daily_df = read_daily(selected_city)
    st.dataframe(daily_df, use_container_width=True)


with tab_pipeline:
    st.subheader("Pipeline Overview")

    stats_q = """
    SELECT
        COUNT(*) AS total_rows,
        COUNT(DISTINCT city) AS cities,
        MIN(ts_utc) AS earliest_ts,
        MAX(ts_utc) AS latest_ts
    FROM etl.weather_hourly;
    """

    with engine.begin() as conn:
        stats = pd.read_sql(stats_q, conn).iloc[0]

    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Total Rows", int(stats["total_rows"]))
    c2.metric("Cities", int(stats["cities"]))
    c3.metric("Earliest Timestamp", str(stats["earliest_ts"]))
    c4.metric("Latest Timestamp", str(stats["latest_ts"]))

    st.divider()
    st.subheader("ETL Run History")
    runs_df = pd.read_sql(
        "SELECT * FROM etl.v_etl_runs_summary ORDER BY started_at DESC LIMIT 50;",
        engine,
    )
    st.dataframe(runs_df, use_container_width=True)

    st.divider()
    st.subheader("Latest Data Quality (per city)")
    dq_latest_df = pd.read_sql(
        "SELECT * FROM etl.v_data_quality_latest ORDER BY city;",
        engine,
    )
    st.dataframe(dq_latest_df, use_container_width=True)

    st.divider()
    st.subheader("Recent Data Quality Events")
    dq_df = pd.read_sql(
        """
        SELECT *
        FROM etl.data_quality_metrics
        ORDER BY created_at DESC
        LIMIT 200;
        """,
        engine,
    )
    st.dataframe(dq_df, use_container_width=True)

    st.caption("Watch rows_quarantined and null_rate_* over time to spot upstream issues")
