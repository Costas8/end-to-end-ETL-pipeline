from __future__ import annotations

import logging
from pathlib import Path
from typing import Iterable, List, Optional

import pandas as pd
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine
from sqlalchemy.exc import SQLAlchemyError

LOGGER = logging.getLogger("etl.load.postgres_loader")


class PostgresLoader:
    """
    PostgreSQL loader:
      - Applies SQL schema/views (idempotent)
      - Tracks ETL runs
      - Bulk upserts hourly facts (ON CONFLICT)
      - Inserts quarantined rows
    """

    def __init__(self, database_url: str) -> None:
        self.engine: Engine = create_engine(
            database_url,
            pool_pre_ping=True,
            future=True,
        )

    def apply_sql_file(self, sql_path: Path) -> None:
        if not sql_path.exists():
            raise FileNotFoundError(f"SQL file not found: {sql_path}")

        sql_text = sql_path.read_text(encoding="utf-8")
        if not sql_text.strip():
            LOGGER.warning("SQL file is empty: %s", sql_path)
            return

        with self.engine.begin() as conn:
            conn.exec_driver_sql(sql_text)

        LOGGER.info("Applied SQL file: %s", sql_path.name)

    def start_run(self, run_id: str) -> None:
        q = text(
            """
            INSERT INTO etl.etl_runs (run_id, status, started_at, source)
            VALUES (:run_id, 'running', NOW(), 'open_meteo')
            ON CONFLICT (run_id) DO UPDATE
              SET status = 'running',
                  started_at = EXCLUDED.started_at,
                  finished_at = NULL,
                  error_message = NULL,
                  record_count = 0;
            """
        )
        with self.engine.begin() as conn:
            conn.execute(q, {"run_id": run_id})
        LOGGER.info("Run started run_id=%s", run_id)

    def finish_run_success(self, run_id: str, record_count: int) -> None:
        q = text(
            """
            UPDATE etl.etl_runs
            SET status='success',
                finished_at=NOW(),
                record_count=:record_count,
                error_message=NULL
            WHERE run_id=:run_id;
            """
        )
        with self.engine.begin() as conn:
            conn.execute(q, {"run_id": run_id, "record_count": int(record_count)})
        LOGGER.info("Run success run_id=%s record_count=%d", run_id, record_count)

    def finish_run_failed(self, run_id: str, error_message: str, record_count: int) -> None:
        q = text(
            """
            UPDATE etl.etl_runs
            SET status='failed',
                finished_at=NOW(),
                record_count=:record_count,
                error_message=:error_message
            WHERE run_id=:run_id;
            """
        )
        with self.engine.begin() as conn:
            conn.execute(
                q,
                {
                    "run_id": run_id,
                    "record_count": int(record_count),
                    "error_message": error_message[:2000],
                },
            )
        LOGGER.info("Run failed run_id=%s record_count=%d", run_id, record_count)

    def insert_quarantine(self, quarantine_df: pd.DataFrame) -> int:
        """
        Inserts quarantined rows (no upsert needed).
        Expects columns: city, ts_utc, raw_payload (JSON string), reason, run_id
        """
        if quarantine_df is None or quarantine_df.empty:
            return 0

        needed = {"raw_payload", "reason", "run_id"}
        missing = needed - set(quarantine_df.columns)
        if missing:
            raise ValueError(f"quarantine_df missing columns: {missing}")

        q = text(
            """
            INSERT INTO etl.weather_quarantine (city, ts_utc, raw_payload, reason, run_id)
            VALUES (:city, :ts_utc, CAST(:raw_payload AS JSONB), :reason, :run_id);
            """
        )

        records = quarantine_df.to_dict(orient="records")
        with self.engine.begin() as conn:
            conn.execute(q, records)

        return int(quarantine_df.shape[0])
        
    def insert_data_quality_metrics(self, metrics: dict) -> None:
        """
        Inserts or updates data quality metrics for a given run + city.

        Expected keys in metrics:
          run_id, city, rows_total, rows_loaded, rows_quarantined,
          null_rate_temperature, null_rate_humidity
        """
        required = {
            "run_id",
            "city",
            "rows_total",
            "rows_loaded",
            "rows_quarantined",
        }
        missing = required - set(metrics)
        if missing:
            raise ValueError(f"data quality metrics missing keys: {missing}")

        q = text(
            """
            INSERT INTO etl.data_quality_metrics
            (
                run_id,
                city,
                rows_total,
                rows_loaded,
                rows_quarantined,
                null_rate_temperature,
                null_rate_humidity
            )
            VALUES
            (
                :run_id,
                :city,
                :rows_total,
                :rows_loaded,
                :rows_quarantined,
                :null_rate_temperature,
                :null_rate_humidity
            )
            ON CONFLICT (run_id, city) DO UPDATE
              SET rows_total = EXCLUDED.rows_total,
                  rows_loaded = EXCLUDED.rows_loaded,
                  rows_quarantined = EXCLUDED.rows_quarantined,
                  null_rate_temperature = EXCLUDED.null_rate_temperature,
                  null_rate_humidity = EXCLUDED.null_rate_humidity,
                  created_at = NOW();
            """
        )

        try:
            with self.engine.begin() as conn:
                conn.execute(q, metrics)
        except SQLAlchemyError as e:
            LOGGER.exception(
                "Failed to insert data quality metrics run_id=%s city=%s err=%s",
                metrics.get("run_id"),
                metrics.get("city"),
                str(e),
            )
            raise

    def upsert_weather_hourly(self, df: pd.DataFrame) -> int:
        """
        Bulk UPSERT into etl.weather_hourly using a single INSERT..ON CONFLICT statement.

        Expects columns (minimum):
          city, latitude, longitude, ts_utc, run_id
        Optional:
          temperature_c, humidity_pct, precipitation_mm, wind_speed_ms
        """
        if df is None or df.empty:
            return 0

        required = {"city", "latitude", "longitude", "ts_utc", "run_id"}
        missing = required - set(df.columns)
        if missing:
            raise ValueError(f"weather df missing required columns: {missing}")


        cols = [
            "city",
            "latitude",
            "longitude",
            "ts_utc",
            "temperature_c",
            "humidity_pct",
            "precipitation_mm",
            "wind_speed_ms",
            "run_id",
        ]
        for c in cols:
            if c not in df.columns:
                df[c] = pd.NA

        clean = df[cols].copy()
        clean["latitude"] = clean["latitude"].astype(float)
        clean["longitude"] = clean["longitude"].astype(float)

        clean["ts_utc"] = pd.to_datetime(clean["ts_utc"], utc=True, errors="coerce")
        clean = clean.dropna(subset=["ts_utc"])

        records = clean.to_dict(orient="records")
        if not records:
            return 0

        insert_sql = """
            INSERT INTO etl.weather_hourly
            (city, latitude, longitude, ts_utc, temperature_c, humidity_pct, precipitation_mm, wind_speed_ms, run_id)
            VALUES %s
            ON CONFLICT (city, ts_utc) DO UPDATE
              SET latitude = EXCLUDED.latitude,
                  longitude = EXCLUDED.longitude,
                  temperature_c = EXCLUDED.temperature_c,
                  humidity_pct = EXCLUDED.humidity_pct,
                  precipitation_mm = EXCLUDED.precipitation_mm,
                  wind_speed_ms = EXCLUDED.wind_speed_ms,
                  run_id = EXCLUDED.run_id,
                  ingested_at = NOW();
        """

    
        values: List[tuple] = []
        for r in records:
            values.append(
                (
                    r.get("city"),
                    r.get("latitude"),
                    r.get("longitude"),
                    r.get("ts_utc"),
                    r.get("temperature_c"),
                    r.get("humidity_pct"),
                    r.get("precipitation_mm"),
                    r.get("wind_speed_ms"),
                    r.get("run_id"),
                )
            )

        try:
            raw_conn = self.engine.raw_connection()
            try:
                from psycopg2.extras import execute_values 

                with raw_conn.cursor() as cur:
                    execute_values(cur, insert_sql, values, page_size=5000)
                raw_conn.commit()
            finally:
                raw_conn.close()
        except Exception as e:
            LOGGER.exception("Bulk upsert failed; falling back to row-wise execute. err=%s", str(e))
           
            fallback_q = text(
                """
                INSERT INTO etl.weather_hourly
                (city, latitude, longitude, ts_utc, temperature_c, humidity_pct, precipitation_mm, wind_speed_ms, run_id)
                VALUES (:city, :latitude, :longitude, :ts_utc, :temperature_c, :humidity_pct, :precipitation_mm, :wind_speed_ms, :run_id)
                ON CONFLICT (city, ts_utc) DO UPDATE
                  SET latitude = EXCLUDED.latitude,
                      longitude = EXCLUDED.longitude,
                      temperature_c = EXCLUDED.temperature_c,
                      humidity_pct = EXCLUDED.humidity_pct,
                      precipitation_mm = EXCLUDED.precipitation_mm,
                      wind_speed_ms = EXCLUDED.wind_speed_ms,
                      run_id = EXCLUDED.run_id,
                      ingested_at = NOW();
                """
            )
            with self.engine.begin() as conn:
                conn.execute(fallback_q, records)

        return len(values)
