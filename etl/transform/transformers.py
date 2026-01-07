from __future__ import annotations

import logging
from typing import Any, Dict, List

import pandas as pd

LOGGER = logging.getLogger("etl.transform.transformers")


def normalize_open_meteo_hourly(
    payload: Dict[str, Any],
    city: str,
    latitude: float,
    longitude: float,
    hourly_fields: List[str],
) -> pd.DataFrame:
    hourly = payload.get("hourly", {})
    times = hourly.get("time", [])

    if not times:
        LOGGER.warning("No hourly data returned for city=%s", city)
        return pd.DataFrame()

    df = pd.DataFrame(
        {
            "ts_utc": pd.to_datetime(times, utc=True, errors="coerce"),
            "city": city,
            "latitude": float(latitude),
            "longitude": float(longitude),
        }
    )

    field_map = {
        "temperature_2m": "temperature_c",
        "apparent_temperature": "apparent_temperature_c",
        "relative_humidity_2m": "humidity_pct",
        "precipitation": "precipitation_mm",
        "wind_speed_10m": "wind_speed_ms",
        "surface_pressure": "pressure_hpa",
        "cloud_cover": "cloud_cover_pct",
        "weather_code": "weather_code",
    }

    for field in hourly_fields:
        values = hourly.get(field)
        col = field_map.get(field, field)

        if values is None:
            df[col] = None
            continue

        if len(values) != len(df):
            raise ValueError(f"Array length mismatch for city={city} field={field}")

        df[col] = values

    df["temperature_c"] = pd.to_numeric(df.get("temperature_c"), errors="coerce")
    df["apparent_temperature_c"] = pd.to_numeric(df.get("apparent_temperature_c"), errors="coerce")
    df["humidity_pct"] = pd.to_numeric(df.get("humidity_pct"), errors="coerce")
    df["precipitation_mm"] = pd.to_numeric(df.get("precipitation_mm"), errors="coerce")
    df["wind_speed_ms"] = pd.to_numeric(df.get("wind_speed_ms"), errors="coerce")
    df["pressure_hpa"] = pd.to_numeric(df.get("pressure_hpa"), errors="coerce")
    df["cloud_cover_pct"] = pd.to_numeric(df.get("cloud_cover_pct"), errors="coerce")
    df["weather_code"] = pd.to_numeric(df.get("weather_code"), errors="coerce")

    df = df.dropna(subset=["ts_utc"])
    df = df.sort_values(["city", "ts_utc"]).drop_duplicates(subset=["city", "ts_utc"], keep="last")

    return df.reset_index(drop=True)
    # SANITY CHECK (Temporary)
    if not df.empty:
        idx = df.index[0]
        df.loc[idx, "humidity_pct"] = 150  # invalid (>100)
