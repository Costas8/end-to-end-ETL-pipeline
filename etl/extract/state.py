from __future__ import annotations

from datetime import datetime
from typing import Optional

from sqlalchemy import text

from etl.load.postgres_loader import PostgresLoader


def get_last_ingested_ts_utc(loader: PostgresLoader, city: str) -> Optional[datetime]:
    q = text(
        """
        SELECT MAX(ts_utc)
        FROM etl.weather_hourly
        WHERE city = :city;
        """
    )
    with loader.engine.begin() as conn:
        return conn.execute(q, {"city": city}).scalar()
