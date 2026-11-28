-- Redshift: static GTFS schedule tables (feed_version 2026-10-14)
-- Column order matches the Parquet files exactly, because COPY loads by position.

DROP TABLE IF EXISTS gtfs_routes;
CREATE TABLE gtfs_routes (
  route_id VARCHAR(50), agency_id VARCHAR(50), route_short_name VARCHAR(100),
  route_long_name VARCHAR(300), route_desc VARCHAR(500), route_type INTEGER,
  route_url VARCHAR(500), route_color VARCHAR(20), route_text_color VARCHAR(20),
  route_sort_order VARCHAR(50)
) DISTSTYLE ALL;
COPY gtfs_routes
FROM 's3://mtd-weather-pipeline-akylai-2026/processed/mtd/static_gtfs/routes/feed_version=2026-10-14/'
IAM_ROLE default FORMAT AS PARQUET;

DROP TABLE IF EXISTS gtfs_trips;
CREATE TABLE gtfs_trips (
  route_id VARCHAR(50), service_id VARCHAR(100), trip_id VARCHAR(100),
  trip_headsign VARCHAR(300), trip_short_name VARCHAR(100), direction_id INTEGER,
  block_id VARCHAR(100), shape_id VARCHAR(100), wheelchair_accessible INTEGER,
  bikes_allowed INTEGER
) DISTSTYLE ALL;
COPY gtfs_trips
FROM 's3://mtd-weather-pipeline-akylai-2026/processed/mtd/static_gtfs/trips/feed_version=2026-10-14/'
IAM_ROLE default FORMAT AS PARQUET;

DROP TABLE IF EXISTS gtfs_stops;
CREATE TABLE gtfs_stops (
  stop_id VARCHAR(50), stop_code VARCHAR(50), stop_name VARCHAR(300),
  stop_desc VARCHAR(500), stop_lat DOUBLE PRECISION, stop_lon DOUBLE PRECISION,
  zone_id VARCHAR(50), stop_url VARCHAR(500), location_type INTEGER,
  parent_station VARCHAR(50), stop_timezone VARCHAR(100),
  wheelchair_boarding INTEGER, platform_code VARCHAR(50)
) DISTSTYLE ALL;
COPY gtfs_stops
FROM 's3://mtd-weather-pipeline-akylai-2026/processed/mtd/static_gtfs/stops/feed_version=2026-10-14/'
IAM_ROLE default FORMAT AS PARQUET;

DROP TABLE IF EXISTS gtfs_stop_times;
CREATE TABLE gtfs_stop_times (
  trip_id VARCHAR(100), arrival_time VARCHAR(20), departure_time VARCHAR(20),
  stop_id VARCHAR(50), stop_sequence INTEGER, stop_headsign VARCHAR(300),
  pickup_type INTEGER, drop_off_type INTEGER, timepoint INTEGER,
  arrival_secs INTEGER, departure_secs INTEGER
) DISTSTYLE ALL;
COPY gtfs_stop_times
FROM 's3://mtd-weather-pipeline-akylai-2026/processed/mtd/static_gtfs/stop_times/feed_version=2026-10-14/'
IAM_ROLE default FORMAT AS PARQUET;

-- Check: expected 90 / 5,348 / 1,921 / 196,102
SELECT 'routes' AS t, COUNT(*) AS n FROM gtfs_routes
UNION ALL SELECT 'trips', COUNT(*) FROM gtfs_trips
UNION ALL SELECT 'stops', COUNT(*) FROM gtfs_stops
UNION ALL SELECT 'stop_times', COUNT(*) FROM gtfs_stop_times;
