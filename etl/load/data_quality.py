from __future__ import annotations

import pandas as pd

from etl.load.postgres_loader import PostgresLoader


def compute_and_store_dq(
    loader: PostgresLoader,
    run_id: str,
    city: str,
    good_df: pd.DataFrame,
    quarantine_df: pd.DataFrame,
) -> None:
    rows_loaded = int(len(good_df))
    rows_quarantined = int(len(quarantine_df))
    rows_total = rows_loaded + rows_quarantined

    def null_rate(df: pd.DataFrame, col: str) -> float | None:
        if df is None or df.empty or col not in df.columns:
            return None
        return float(df[col].isna().mean())

    metrics = {
        "run_id": run_id,
        "city": city,
        "rows_total": rows_total,
        "rows_loaded": rows_loaded,
        "rows_quarantined": rows_quarantined,
        "null_rate_temperature": null_rate(good_df, "temperature_c"),
        "null_rate_humidity": null_rate(good_df, "humidity_pct"),
    }

    loader.insert_data_quality_metrics(metrics)
