SELECT city, COUNT(*) AS rows
FROM etl.weather_hourly
GROUP BY city
ORDER BY rows DESC;

SELECT *
FROM etl.v_weather_daily_city
WHERE day_utc >= (NOW() AT TIME ZONE 'UTC') - INTERVAL '7 days'
ORDER BY day_utc DESC, city;

SELECT
    city,
    ts_utc,
    temperature_c
FROM etl.weather_hourly
WHERE temperature_c IS NOT NULL
ORDER BY temperature_c DESC
LIMIT 20;

SELECT
    city,
    day_utc,
    total_precip_mm
FROM etl.v_weather_daily_city
WHERE day_utc >= (NOW() AT TIME ZONE 'UTC') - INTERVAL '30 days'
ORDER BY total_precip_mm DESC
LIMIT 50;

SELECT *
FROM etl.v_etl_runs_summary
LIMIT 20;

SELECT reason, COUNT(*) AS cnt
FROM etl.weather_quarantine
GROUP BY reason
ORDER BY cnt DESC;
