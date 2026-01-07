BEGIN;

CREATE SCHEMA IF NOT EXISTS etl;

CREATE TABLE IF NOT EXISTS etl.etl_runs (
    run_id TEXT PRIMARY KEY,
    started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    finished_at TIMESTAMPTZ,
    status TEXT NOT NULL CHECK (status IN ('running','success','failed')),
    source TEXT NOT NULL DEFAULT 'open_meteo',
    record_count BIGINT NOT NULL DEFAULT 0,
    error_message TEXT
);

CREATE INDEX IF NOT EXISTS idx_etl_runs_started_at
ON etl.etl_runs (started_at DESC);

CREATE TABLE IF NOT EXISTS etl.weather_hourly (
    city TEXT NOT NULL,
    latitude DOUBLE PRECISION NOT NULL,
    longitude DOUBLE PRECISION NOT NULL,
    ts_utc TIMESTAMPTZ NOT NULL,

    temperature_c DOUBLE PRECISION,
    apparent_temperature_c DOUBLE PRECISION,
    humidity_pct INTEGER CHECK (humidity_pct BETWEEN 0 AND 100),
    precipitation_mm DOUBLE PRECISION CHECK (precipitation_mm >= 0),
    wind_speed_ms DOUBLE PRECISION CHECK (wind_speed_ms >= 0),
    pressure_hpa DOUBLE PRECISION,
    cloud_cover_pct INTEGER CHECK (cloud_cover_pct BETWEEN 0 AND 100),
    weather_code INTEGER,

    run_id TEXT NOT NULL REFERENCES etl.etl_runs(run_id),
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT uq_weather_city_ts UNIQUE (city, ts_utc)
);

CREATE INDEX IF NOT EXISTS idx_weather_ts
ON etl.weather_hourly (ts_utc DESC);

CREATE INDEX IF NOT EXISTS idx_weather_city_ts
ON etl.weather_hourly (city, ts_utc DESC);

CREATE TABLE IF NOT EXISTS etl.weather_quarantine (
    quarantine_id BIGSERIAL PRIMARY KEY,
    city TEXT,
    ts_utc TIMESTAMPTZ,
    raw_payload JSONB NOT NULL,
    reason TEXT NOT NULL,
    run_id TEXT NOT NULL REFERENCES etl.etl_runs(run_id),
    quarantined_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_weather_quarantine_run
ON etl.weather_quarantine (run_id);

CREATE TABLE IF NOT EXISTS etl.data_quality_metrics (
    run_id TEXT NOT NULL REFERENCES etl.etl_runs(run_id),
    city TEXT NOT NULL,
    rows_total INTEGER NOT NULL,
    rows_loaded INTEGER NOT NULL,
    rows_quarantined INTEGER NOT NULL,
    null_rate_temperature DOUBLE PRECISION,
    null_rate_humidity DOUBLE PRECISION,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (run_id, city)
);

CREATE INDEX IF NOT EXISTS idx_dq_created_at
ON etl.data_quality_metrics (created_at DESC);

COMMIT;
