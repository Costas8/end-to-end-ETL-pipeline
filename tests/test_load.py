from __future__ import annotations

import pandas as pd

from etl.load.postgres_loader import PostgresLoader


def test_upsert_weather_hourly_requires_columns():
    loader = PostgresLoader(database_url="postgresql+psycopg2://u:p@localhost:5432/db") 
    df = pd.DataFrame([{"city": "X"}]) 

    try:
        loader.upsert_weather_hourly(df)
        assert False, "Expected ValueError due to missing required columns"
    except ValueError as e:
        assert "missing required columns" in str(e)
