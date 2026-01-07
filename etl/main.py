from __future__ import annotations

import json
import logging
import logging.config
import os
import uuid
from datetime import datetime, timedelta, timezone, date
from pathlib import Path

import pandas as pd
import yaml

from config.settings import RuntimeContext, get_settings
from etl.extract.api_client import OpenMeteoClient
from etl.extract.state import get_last_ingested_ts_utc
from etl.load.data_quality import compute_and_store_dq
from etl.load.postgres_loader import PostgresLoader
from etl.transform.transformers import normalize_open_meteo_hourly
from etl.validate.quality_checks import validate_and_split

LOGGER = logging.getLogger("etl.main")


def _configure_logging() -> None:
    cfg_path = Path(__file__).resolve().parents[1] / "config" / "logging.yaml"
    if cfg_path.exists():
        with cfg_path.open("r", encoding="utf-8") as f:
            config = yaml.safe_load(f)
        env_level = os.getenv("LOG_LEVEL")
        if env_level:
            config.setdefault("root", {}).update({"level": env_level})
            config.setdefault("loggers", {}).setdefault("etl", {})["level"] = env_level
        logging.config.dictConfig(config)
    else:
        logging.basicConfig(level=logging.INFO)


def _project_root() -> Path:
    return Path(__file__).resolve().parents[1]


def _safe_city_folder(city: str) -> str:
    return "".join(ch if ch.isalnum() or ch in ("-", "_") else "_" for ch in city.strip())


def _write_raw_json(root: Path, city: str, payload: dict) -> None:
    raw_dir = root / "data" / "raw" / "open_meteo" / f"city={_safe_city_folder(city)}"
    raw_dir.mkdir(parents=True, exist_ok=True)
    ts = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H-%M-%SZ")
    path = raw_dir / f"{ts}.json"
    path.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")


def _write_staging_parquet(root: Path, city: str, df: pd.DataFrame) -> None:
    if df is None or df.empty:
        return
    staging_dir = root / "data" / "staging" / "weather_hourly" / f"city={_safe_city_folder(city)}"
    staging_dir.mkdir(parents=True, exist_ok=True)
    day = pd.to_datetime(df["ts_utc"], utc=True).dt.date.min()
    day_str = str(day) if day else datetime.now(timezone.utc).date().isoformat()
    path = staging_dir / f"{day_str}.parquet"
    df.to_parquet(path, index=False)


def _compute_request_window(settings, last_ts: datetime | None) -> tuple[date | None, date | None, int | None]:
    """
    Returns (start_date, end_date, past_days)

    - If using start/end date: Open-Meteo will bound results.
    - Otherwise fallback to past_days mode.
    """
    now_utc = datetime.now(timezone.utc)

    if settings.ETL_MODE == "backfill":
        return None, None, int(settings.BACKFILL_PAST_DAYS)

    if last_ts is None:
        return None, None, 7

    start = (last_ts - timedelta(days=1)).date()  
    end = (now_utc + timedelta(days=settings.FORECAST_DAYS)).date()
    if end < start:
        end = start
    return start, end, None


def run() -> int:
    _configure_logging()
    settings = get_settings()
    root = _project_root()

    run_id = str(uuid.uuid4())
    ctx = RuntimeContext(run_id=run_id, env=settings.ENV)

    LOGGER.info("Starting ETL run_id=%s env=%s mode=%s", ctx.run_id, ctx.env, settings.ETL_MODE)

    loader = PostgresLoader(database_url=settings.database_url)
    loader.apply_sql_file(root / "database" / "schema.sql")
    loader.apply_sql_file(root / "database" / "views.sql")
    loader.start_run(ctx.run_id)

    client = OpenMeteoClient(
        base_url=settings.OPEN_METEO_BASE_URL,
        timeout_seconds=settings.OPEN_METEO_TIMEOUT_SECONDS,
        max_retries=settings.OPEN_METEO_MAX_RETRIES,
        backoff_seconds=settings.OPEN_METEO_BACKOFF_SECONDS,
    )

    total_loaded = 0
    total_quarantined = 0

    try:
        for city_cfg in settings.cities:
            city = city_cfg.city
            LOGGER.info("City start city=%s", city)

            last_ts = None
            if settings.ETL_MODE == "incremental":
                last_ts = get_last_ingested_ts_utc(loader, city)

            start_date, end_date, past_days = _compute_request_window(settings, last_ts)

            payload = client.fetch_hourly_forecast(
                latitude=city_cfg.latitude,
                longitude=city_cfg.longitude,
                hourly_fields=settings.hourly_fields,
                timezone="UTC",
                past_days=past_days,
                forecast_days=settings.FORECAST_DAYS,
                start_date=start_date,
                end_date=end_date,
            )

            if settings.WRITE_RAW_JSON:
                _write_raw_json(root, city, payload)

            df = normalize_open_meteo_hourly(
                payload=payload,
                city=city,
                latitude=city_cfg.latitude,
                longitude=city_cfg.longitude,
                hourly_fields=settings.hourly_fields,
            )

            if settings.WRITE_STAGING_PARQUET:
                _write_staging_parquet(root, city, df)

            good_df, quarantine_df = validate_and_split(df=df, run_id=ctx.run_id)

            if not quarantine_df.empty:
                qn = loader.insert_quarantine(quarantine_df)
                total_quarantined += qn

            loaded = loader.upsert_weather_hourly(good_df) if not good_df.empty else 0
            total_loaded += loaded

            compute_and_store_dq(
                loader=loader,
                run_id=ctx.run_id,
                city=city,
                good_df=good_df,
                quarantine_df=quarantine_df,
            )

            LOGGER.info(
                "City done city=%s last_ts=%s loaded=%d quarantined=%d",
                city,
                str(last_ts) if last_ts else "None",
                loaded,
                int(len(quarantine_df)),
            )

        loader.finish_run_success(ctx.run_id, record_count=total_loaded)
        LOGGER.info("ETL completed run_id=%s loaded=%d quarantined=%d", ctx.run_id, total_loaded, total_quarantined)
        return 0

    except Exception as exc:
        LOGGER.exception("ETL failed run_id=%s error=%s", ctx.run_id, str(exc))
        loader.finish_run_failed(ctx.run_id, error_message=str(exc), record_count=total_loaded)
        return 1


if __name__ == "__main__":
    raise SystemExit(run())
