-- Gold layer: delay = last predicted arrival minus scheduled arrival.
-- MTD sends no delay values, so delay is derived. Delays are snapped to the
-- nearest day to remove a 24-hour offset on after-midnight trips.

DROP TABLE IF EXISTS gold_delay;
CREATE TABLE gold_delay
SORTKEY (service_date) AS
WITH last_pred AS (
  SELECT trip_id, route_id, stop_id, stop_sequence, service_date, start_date, arrival_ts,
         ROW_NUMBER() OVER (PARTITION BY trip_id, start_date, stop_sequence
                            ORDER BY snapshot_ts DESC) AS rn
  FROM trip_updates
  WHERE arrival_ts IS NOT NULL AND snapshot_ts <= arrival_ts
),
joined AS (
  SELECT p.trip_id, p.route_id, p.stop_id, p.stop_sequence, p.service_date,
         p.arrival_ts AS predicted_ts,
         EXTRACT(EPOCH FROM CONVERT_TIMEZONE('America/Chicago', 'UTC',
                 DATEADD(second, s.arrival_secs,
                         TO_DATE(p.start_date, 'YYYYMMDD')::timestamp))) AS scheduled_ts
  FROM last_pred p
  JOIN gtfs_stop_times s ON s.trip_id = p.trip_id AND s.stop_sequence = p.stop_sequence
  WHERE p.rn = 1
),
fixed AS (SELECT *, (predicted_ts - scheduled_ts) / 60.0 AS raw_delay FROM joined)
SELECT trip_id, route_id, stop_id, stop_sequence, service_date,
       raw_delay - 1440 * ROUND(raw_delay / 1440.0) AS delay_min,
       DATE_TRUNC('hour', TIMESTAMP 'epoch' + predicted_ts * INTERVAL '1 second') AS hour_utc,
       EXTRACT(hour FROM CONVERT_TIMEZONE('UTC', 'America/Chicago',
               TIMESTAMP 'epoch' + predicted_ts * INTERVAL '1 second')) AS hour_local,
       EXTRACT(dow FROM service_date) AS dow
FROM fixed;

DROP TABLE IF EXISTS weather_cat;
CREATE TABLE weather_cat AS
SELECT hour_utc,
       CASE WHEN text_description ILIKE '%rain%' OR text_description ILIKE '%drizzle%'
                 OR text_description ILIKE '%shower%' THEN 'Rain'
            WHEN text_description ILIKE '%snow%' OR text_description ILIKE '%sleet%' THEN 'Snow/Ice'
            WHEN text_description ILIKE '%fog%' OR text_description ILIKE '%mist%' THEN 'Fog'
            WHEN text_description ILIKE '%cloud%' THEN 'Cloudy'
            WHEN text_description ILIKE '%clear%' THEN 'Clear'
            ELSE 'Unknown' END AS weather_category
FROM (
  SELECT DATE_TRUNC('hour', observed_time) AS hour_utc, text_description,
         ROW_NUMBER() OVER (PARTITION BY DATE_TRUNC('hour', observed_time)
                            ORDER BY observed_time DESC) AS rn
  FROM weather_hourly
) t
WHERE rn = 1;

-- Analysis: overall, day type, time of day, weather, top 5 late routes
SELECT segment, label, n, avg_delay, pct_late FROM (
  SELECT 1 AS o, 'overall' AS segment, 'all stops' AS label, COUNT(*) AS n,
         ROUND(AVG(delay_min), 2) AS avg_delay,
         ROUND(100.0 * SUM(CASE WHEN delay_min > 5 THEN 1 ELSE 0 END) / COUNT(*), 1) AS pct_late
  FROM gold_delay WHERE ABS(delay_min) <= 120
  UNION ALL
  SELECT 2, 'day type',
         CASE WHEN dow = 0 THEN 'Sunday' WHEN dow = 6 THEN 'Saturday' ELSE 'Weekday' END,
         COUNT(*), ROUND(AVG(delay_min), 2),
         ROUND(100.0 * SUM(CASE WHEN delay_min > 5 THEN 1 ELSE 0 END) / COUNT(*), 1)
  FROM gold_delay WHERE ABS(delay_min) <= 120 GROUP BY 3
  UNION ALL
  SELECT 3, 'time of day',
         CASE WHEN hour_local BETWEEN 7 AND 9 THEN 'Morning rush 7-9'
              WHEN hour_local BETWEEN 16 AND 18 THEN 'Evening rush 4-6pm'
              WHEN hour_local BETWEEN 10 AND 15 THEN 'Midday 10-3'
              ELSE 'Evening/night' END,
         COUNT(*), ROUND(AVG(delay_min), 2),
         ROUND(100.0 * SUM(CASE WHEN delay_min > 5 THEN 1 ELSE 0 END) / COUNT(*), 1)
  FROM gold_delay WHERE ABS(delay_min) <= 120 GROUP BY 3
  UNION ALL
  SELECT 4, 'weather', COALESCE(w.weather_category, 'Unknown'),
         COUNT(*), ROUND(AVG(g.delay_min), 2),
         ROUND(100.0 * SUM(CASE WHEN g.delay_min > 5 THEN 1 ELSE 0 END) / COUNT(*), 1)
  FROM gold_delay g LEFT JOIN weather_cat w ON w.hour_utc = g.hour_utc
  WHERE ABS(g.delay_min) <= 120 GROUP BY 3
  UNION ALL
  SELECT 5, 'top 5 late routes', route_id, n, avg_delay, pct_late FROM (
    SELECT route_id, COUNT(*) AS n, ROUND(AVG(delay_min), 2) AS avg_delay,
           ROUND(100.0 * SUM(CASE WHEN delay_min > 5 THEN 1 ELSE 0 END) / COUNT(*), 1) AS pct_late
    FROM gold_delay WHERE ABS(delay_min) <= 120
    GROUP BY route_id HAVING COUNT(*) >= 2000
    ORDER BY avg_delay DESC LIMIT 5
  )
) ORDER BY o, avg_delay DESC;
