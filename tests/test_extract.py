from __future__ import annotations

from etl.transform.transformers import normalize_open_meteo_hourly


def test_normalize_open_meteo_hourly_shape():
    payload = {
        "hourly": {
            "time": ["2026-01-01T00:00", "2026-01-01T01:00"],
            "temperature_2m": [10.0, 11.5],
            "relative_humidity_2m": [50, 55],
            "precipitation": [0.0, 0.2],
            "wind_speed_10m": [3.2, 4.0],
        }
    }

    df = normalize_open_meteo_hourly(
        payload=payload,
        city="Test City",
        latitude=1.23,
        longitude=4.56,
        hourly_fields=[
            "temperature_2m",
            "relative_humidity_2m",
            "precipitation",
            "wind_speed_10m",
        ],
    )

    assert df.shape[0] == 2
    assert set(["city", "latitude", "longitude", "ts_utc"]).issubset(df.columns)
    assert df["city"].iloc[0] == "Test City"
    assert df["temperature_c"].iloc[1] == 11.5
