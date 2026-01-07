from __future__ import annotations

import json
import logging
from typing import Tuple

import pandas as pd

LOGGER = logging.getLogger("etl.validate.quality_checks")


def _row_payload(row: pd.Series) -> dict:
    def _val(x):
        return None if pd.isna(x) else x

    return {
        "city": _val(row.get("city")),
        "latitude": _val(row.get("latitude")),
        "longitude": _val(row.get("longitude")),
        "ts_utc": None if pd.isna(row.get("ts_utc")) else str(row.get("ts_utc")),
        "temperature_c": _val(row.get("temperature_c")),
        "apparent_temperature_c": _val(row.get("apparent_temperature_c")),
        "humidity_pct": _val(row.get("humidity_pct")),
        "precipitation_mm": _val(row.get("precipitation_mm")),
        "wind_speed_ms": _val(row.get("wind_speed_ms")),
        "pressure_hpa": _val(row.get("pressure_hpa")),
        "cloud_cover_pct": _val(row.get("cloud_cover_pct")),
        "weather_code": _val(row.get("weather_code")),
    }


def validate_and_split(df: pd.DataFrame, run_id: str) -> Tuple[pd.DataFrame, pd.DataFrame]:
    if df is None or df.empty:
        return pd.DataFrame(), pd.DataFrame()

    df = df.copy()
    df["run_id"] = run_id

    quarantine_mask = pd.Series(False, index=df.index)
    reasons = pd.Series("", index=df.index, dtype="object")

    bad_ts = df["ts_utc"].isna()
    quarantine_mask |= bad_ts
    reasons[bad_ts] = "missing_ts_utc"

    if "humidity_pct" in df.columns:
        bad = df["humidity_pct"].notna() & ((df["humidity_pct"] < 0) | (df["humidity_pct"] > 100))
        quarantine_mask |= bad
        reasons[bad] = "humidity_out_of_range"

    if "cloud_cover_pct" in df.columns:
        bad = df["cloud_cover_pct"].notna() & ((df["cloud_cover_pct"] < 0) | (df["cloud_cover_pct"] > 100))
        quarantine_mask |= bad
        reasons[bad] = "cloud_cover_out_of_range"

    if "precipitation_mm" in df.columns:
        bad = df["precipitation_mm"].notna() & (df["precipitation_mm"] < 0)
        quarantine_mask |= bad
        reasons[bad] = "precipitation_negative"

    if "wind_speed_ms" in df.columns:
        bad = df["wind_speed_ms"].notna() & (df["wind_speed_ms"] < 0)
        quarantine_mask |= bad
        reasons[bad] = "wind_negative"

    if "temperature_c" in df.columns:
        bad = df["temperature_c"].notna() & ((df["temperature_c"] < -90) | (df["temperature_c"] > 70))
        quarantine_mask |= bad
        reasons[bad] = "temperature_implausible"

    good_df = df.loc[~quarantine_mask].copy()
    bad_df = df.loc[quarantine_mask].copy()

    if bad_df.empty:
        return good_df, pd.DataFrame()

    quarantine_records = []
    for _, row in bad_df.iterrows():
        quarantine_records.append(
            {
                "city": row.get("city"),
                "ts_utc": row.get("ts_utc"),
                "raw_payload": json.dumps(_row_payload(row)),
                "reason": reasons.loc[row.name] or "validation_failed",
                "run_id": run_id,
            }
        )

    quarantine_df = pd.DataFrame(quarantine_records)
    LOGGER.warning("Validation quarantined rows=%d run_id=%s", len(quarantine_df), run_id)

    return good_df, quarantine_df
