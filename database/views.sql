BEGIN;

CREATE OR REPLACE VIEW etl.v_weather_daily_city AS
SELECT
    city,
    DATE_TRUNC('day', ts_utc) AS day_utc,
    COUNT(*) AS hours_observed,
    AVG(temperature_c) AS avg_temp_c,
    MIN(temperature_c) AS min_temp_c,
    MAX(temperature_c) AS max_temp_c,
    AVG(apparent_temperature_c) AS avg_apparent_temp_c,
    AVG(humidity_pct) AS avg_humidity_pct,
    SUM(precipitation_mm) AS total_precip_mm,
    AVG(wind_speed_ms) AS avg_wind_speed_ms,
    AVG(pressure_hpa) AS avg_pressure_hpa,
    AVG(cloud_cover_pct) AS avg_cloud_cover_pct
FROM etl.weather_hourly
GROUP BY city, DATE_TRUNC('day', ts_utc);

CREATE OR REPLACE VIEW etl.v_weather_latest_city AS
SELECT DISTINCT ON (city)
    city,
    ts_utc,
    temperature_c,
    apparent_temperature_c,
    humidity_pct,
    precipitation_mm,
    wind_speed_ms,
    pressure_hpa,
    cloud_cover_pct,
    weather_code,
    ingested_at
FROM etl.weather_hourly
ORDER BY city, ts_utc DESC;

CREATE OR REPLACE VIEW etl.v_etl_runs_summary AS
SELECT
    run_id,
    started_at,
    finished_at,
    status,
    source,
    record_count,
    error_message,
    EXTRACT(EPOCH FROM (COALESCE(finished_at, NOW()) - started_at))::BIGINT AS duration_seconds
FROM etl.etl_runs
ORDER BY started_at DESC;

CREATE OR REPLACE VIEW etl.v_data_quality_latest AS
SELECT DISTINCT ON (city)
    city,
    run_id,
    rows_total,
    rows_loaded,
    rows_quarantined,
    null_rate_temperature,
    null_rate_humidity,
    created_at
FROM etl.data_quality_metrics
ORDER BY city, created_at DESC;

COMMIT;
