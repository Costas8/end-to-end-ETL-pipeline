from __future__ import annotations

import pandas as pd

from etl.validate.quality_checks import validate_and_split


def test_validate_and_split_quarantine_bad_humidity():
    df = pd.DataFrame(
        [
            {
                "city": "X",
                "latitude": 1.0,
                "longitude": 2.0,
                "ts_utc": "2026-01-01T00:00:00Z",
                "temperature_c": 10.0,
                "humidity_pct": 150,  
                "precipitation_mm": 0.0,
                "wind_speed_ms": 1.0,
            },
            {
                "city": "X",
                "latitude": 1.0,
                "longitude": 2.0,
                "ts_utc": "2026-01-01T01:00:00Z",
                "temperature_c": 11.0,
                "humidity_pct": 50, 
                "precipitation_mm": 0.0,
                "wind_speed_ms": 1.0,
            },
        ]
    )
    df["ts_utc"] = pd.to_datetime(df["ts_utc"], utc=True)

    good_df, quarantine_df = validate_and_split(df=df, run_id="run-123")

    assert good_df.shape[0] == 1
    assert quarantine_df.shape[0] == 1
    assert quarantine_df["reason"].iloc[0] in ("humidity_out_of_range", "validation_failed")
    assert quarantine_df["run_id"].iloc[0] == "run-123"
