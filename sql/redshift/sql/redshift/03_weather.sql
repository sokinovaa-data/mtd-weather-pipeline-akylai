-- Redshift: NWS hourly weather (24 columns, same order as the Parquet files)

DROP TABLE IF EXISTS weather_hourly;
CREATE TABLE weather_hourly (
  source_key VARCHAR(500), station_id VARCHAR(50), station_name VARCHAR(200),
  observed_ts BIGINT, lat DOUBLE PRECISION, lon DOUBLE PRECISION,
  elevation_m DOUBLE PRECISION, text_description VARCHAR(200),
  present_weather_json VARCHAR(4000), temperature_c DOUBLE PRECISION,
  dewpoint_c DOUBLE PRECISION, relative_humidity_pct DOUBLE PRECISION,
  wind_direction_deg DOUBLE PRECISION, wind_speed_kmh DOUBLE PRECISION,
  wind_gust_kmh DOUBLE PRECISION, pressure_pa DOUBLE PRECISION,
  sea_level_pressure_pa DOUBLE PRECISION, visibility_m DOUBLE PRECISION,
  precip_last_3h_mm DOUBLE PRECISION, wind_chill_c DOUBLE PRECISION,
  heat_index_c DOUBLE PRECISION, cloud_amount VARCHAR(100),
  cloud_base_m DOUBLE PRECISION, observed_time TIMESTAMP
)
DISTSTYLE ALL
SORTKEY (observed_time);

COPY weather_hourly
FROM 's3://mtd-weather-pipeline-akylai-2026/processed/weather/nws/'
IAM_ROLE default
FORMAT AS PARQUET;

-- Check
SELECT COUNT(*) AS n_rows, MIN(observed_time) AS first_obs, MAX(observed_time) AS last_obs
FROM weather_hourly;
