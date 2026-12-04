# Batch ETL Pipeline on AWS: MTD Transit and Weather Data
![Python](https://img.shields.io/badge/Python-3776AB?logo=python&logoColor=white)
![SQL](https://img.shields.io/badge/SQL-Athena-4479A1?logo=amazonathena&logoColor=white)
![Apache Spark](https://img.shields.io/badge/PySpark-E25A1C?logo=apachespark&logoColor=white)
![AWS](https://img.shields.io/badge/AWS-232F3E?logo=amazonwebservices&logoColor=white)
![Static Badge](https://img.shields.io/badge/aws--EventBridge-red)
![Lambda](https://img.shields.io/badge/AWS_Lambda-FF9900?logo=awslambda&logoColor=white)
![S3](https://img.shields.io/badge/Amazon_S3-569A31?logo=amazons3&logoColor=white)
![Glue](https://img.shields.io/badge/AWS_Glue-8C4FFF?logo=amazonwebservices&logoColor=white)
![Parquet](https://img.shields.io/badge/Apache_Parquet-50ABF1?logo=apache&logoColor=white)
[![Redshift](https://img.shields.io/badge/Amazon_Redshift-8C4FFF?logo=amazonredshift&logoColor=white)](https://aws.amazon.com/redshift/)

MTD Transit Data Pipeline collects live bus predictions, the static schedule, and hourly weather for Champaign-Urbana, cleans them into Parquet on AWS, and loads them into a Redshift warehouse where SQL derives bus delay (MTD sends none). Five Lambda functions poll the sources from every minute to once a day and save raw files to S3. A daily AWS Glue batch cleans them into a processed layer, queried with Athena and loaded into Redshift.

**Scale:** about 2,300 collector runs and 3 million rows a day; 68.5M rows over 28 days, reduced to 1.67M measured stop delays.

**Key findings:** evening rush is the worst time (39% of stops over 5 min late vs 16% in the morning rush); the worst routes are evening, late-night and Saturday Green and Greenhopper lines; weather is inconclusive in this sample.
The pipeline handles 5 sources, about 2,300 collector runs a day, and about 3 million processed rows a day.


## Repository structure

<p align="center">
  <img src="documentations/download.gif" width="100%">
</p>


```text

├── architecture               # diagrams
├── docs
│   └── what_the_data_contains.md
├── documentations             # proof of runs: screenshots and results
├── glue
│   ├── transform_static_gtfs.py
│   ├── transform_trip_updates.py
│   ├── transform_vehicle_positions.py
│   └── transform_weather.py
├── ingestion
│   ├── explore_static_gtfs.py
│   ├── fetch_feed.py
│   ├── fetch_weather.py
│   ├── lambda_check_static_gtfs.py
│   ├── lambda_collect_feed.py
│   └── lambda_collect_weather.py
├── sample_data
│   └── weather_sample.json
├── sql
│   ├── 02_trip_updates.sql        # Athena
│   ├── 03_static_gtfs.sql         # Athena
│   ├── transform_static_gtfs.sql
│   └── redshift
│       ├── 01_trip_updates.sql
│       ├── 02_static_gtfs.sql
│       ├── 03_weather.sql
│       └── 04_gold_delay_and_analysis.sql
├── .gitattributes
├── .gitignore
├── LICENSE
├── README.md
└── glue_run_results.txt
```
## Tech stack

Python, SQL, PySpark, AWS Lambda, EventBridge, S3, Glue, Athena, CloudWatch, SNS, IAM, Parquet, GTFS-Realtime (protobuf), Redshift



## Architecture diagram
<img width="800" height="1100" alt="photo_5409082152344821483_y" src="https://github.com/user-attachments/assets/0702d933-96a8-4682-a174-e167e4e941c1" />



1. **Collect:** EventBridge triggers 5 Lambda functions (every 1 min, 2 min, 10 min, 1 hour, 1 day). They save raw files to S3 from three sources: MTD static GTFS (mtd.dev, zip of CSVs), MTD GTFS-Realtime (protobuf feed), and NWS weather (api.weather.gov, JSON).
2. **Transform:** AWS Glue runs a daily batch that reads the raw files, cleans and de-duplicates them, and writes processed Parquet or rejected files.

3. **Query:** Athena runs SQL on the processed Parquet in place, using table definitions in the Glue Data Catalog.
4. **Warehouse:** Redshift Serverless loads the processed data and builds the gold tables.

<img width="699" height="226" alt="monitoring_diagram" src="https://github.com/user-attachments/assets/90434410-162a-4658-82ff-ffe998fb624d" />



Data Models
``` text
Realtime feeds (GTFS-Realtime, protobuf)
1. Vehicle positions
Entity: one bus position report, about 61,000 rows a day.

Fields: vehicle_id, trip_id, route_id, lat, lon, status, stop_id, congestion, occupancy, vehicle_time, snapshot_time, source_key.
Unique row: vehicle_id + vehicle_time.
Joins: trip_id to trips, route_id to routes, stop_id to stops.

2. Trip updates
Entity: one predicted stop for one trip in one snapshot, about 3 million rows a day.

Fields: trip_id, route_id, vehicle_id, stop_id, stop_sequence, arrival_time, departure_time, start_date, service_date, snapshot_time. The delay columns are empty because MTD sends no delay.
Unique row: trip_id + start_date + stop_sequence + snapshot_time.
Joins: trip_id to trips. trip_id + stop_sequence to stop_times.

3. Service alerts
Entity: one announcement, such as a closure or detour.
Fields in the feed: alert ID, active period, affected route IDs, cause, effect, URL, header and description text.
```

```text
MTD static schedule (GTFS, zip of CSV files)
Entities: routes (90 rows), trips (5,348), stops (1,921), stop_times (196,102), calendar (312), calendar_dates (12,395).

Fields: route_id, trip_id, stop_id, service_id, names, coordinates, scheduled times. arrival_secs stores each time as seconds after midnight, so times past 24:00 work.
Joins: trips to routes. stop_times to trips and stops. trips.service_id to calendar and calendar_dates.
Versions: each saved copy gets a feed_version. The first is 2026-10-14, and the feed is valid through 2026-12-19.
```


``` text
NWS weather (station KCMI, JSON)

Fields: station_id, observed_time, temperature_c, dewpoint_c, relative_humidity_pct, wind_speed_kmh, wind_direction_deg, pressure_pa, visibility_m, text_description, precip_last_3h_mm.
Unique row: station_id + observed_time.
Joins: none by key. Weather joins the bus data by UTC hour.
```
Storage choice .\
raw/: native formats, grouped by date and hour, never edited.
processed/: Parquet partitioned by date (feed_version for the schedule), one file per day.
rejected/: rows that failed validation, with a reason.
Nine table definitions in the Glue Data Catalog database mtd.
Retention
Raw and processed files are kept. A rerun replaces that day’s processed file.
S3 versioning is on, and a lifecycle rule removes old versions.
Lambda logs expire after 14 days.

Results:

<img width="1065" height="385" alt="Screenshot 2026-10-28 at 12 42 19 PM" src="https://github.com/user-attachments/assets/04d5a028-151a-4213-95fb-cea6b2d29539" />



Collection window: 2026-10-12 to 2026-11-11 (about 30 days).
Full Glue log lines: glue_run_results.txt

## Vehicle positions (raw rows, then after deduplication; 0 rejected)
- 2026-10-12: 59,445 then 56,502
- 2026-10-13: 64,653 then 61,235
- 2026-10-14: 64,604 then 60,997
- 2026-10-15: 64,297 then 61,170

## Trip updates (about 3 million rows a day)
- 2026-10-14: 2,997,676 raw, 2,980,813 kept, 2,868 rejected
- 0 predictions with a delay value on every day checked

## Weather
- 2026-10-16: 24 readings, 0 rejected, 0 with a precipitation value, rain in 7 of 24 hours

## Other checks
- 1,851 of 1,851 realtime trips matched the static schedule (2026-10-14)
- First full day of vehicle collection: 1,396 files, 60 per full hour
- Rerunning a day gave identical counts







## Redshift warehouse

Silver Parquet files in S3 are loaded into **Amazon Redshift Serverless**, where I  built the gold layer. The S3 data lake keeps the full 28-day history, and Redshift holds the modeled copy.

### Why Redshift
- Practice real warehouse work: schema design, bulk loading, and modeling in SQL
- Fast repeated analytical queries on 68M+ rows
- Cost is controlled: lowest base capacity (8 RPUs), usage limits (16 RPU-hours/day, 100/month) with SNS alerts, and the workgroup is deleted when not in use

### Loading (S3 → Redshift)
Parquet is loaded with `COPY`, which matches columns **by position**, so each table's column count and order must match the files exactly. (Athena matches by name and tolerates partial schemas, but `COPY` rejects them. I hit this error and fixed it by reading the real Parquet schemas.)

| Table | Rows | Notes |
|---|---|---|
| `trip_updates` | 68,502,517 | 28 service dates, `SORTKEY (service_date)` |
| `gtfs_routes` | 90 | `DISTSTYLE ALL` |
| `gtfs_trips` | 5,348 | `DISTSTYLE ALL` |
| `gtfs_stops` | 1,921 | `DISTSTYLE ALL` |
| `gtfs_stop_times` | 196,102 | `DISTSTYLE ALL` |
| `weather_hourly` | hourly NWS observations | `SORTKEY (observed_time)` |

- Small schedule tables are replicated to every node (`DISTSTYLE ALL`) so joins to the large fact table don't move data. The fact table is sorted by date so date-filtered queries scan less.
- Only one static schedule version (`feed_version=2026-10-14`) is loaded, so trips don't duplicate.
- Nov 9-10 were removed from the warehouse copy (unexplained spike in rejected rows). The files in S3 are untouched.
- Every load was verified by row count against the Glue run log (for example, Oct 14: 2,980,813 valid rows in the log).

### Gold layer
MTD sends no delay values, so delay is derived in `gold_delay` (1,673,367 rows, one per trip, per stop, per day):

1. Keep each stop's **last prediction** before the bus arrives (`ROW_NUMBER` over `snapshot_ts DESC`)
2. Join to `gtfs_stop_times` and build the scheduled arrival from the trip's start date and `arrival_secs`
3. `delay_min = predicted − scheduled`
4. Normalize delays to the nearest day, because trips scheduled after midnight (times like 25:10) showed a 24-hour offset
5. Add local hour (America/Chicago) and day of week

`weather_cat` maps each hour's NWS text description to Rain, Snow/Ice, Fog, Cloudy, Clear, or Unknown. The precipitation column is almost always empty, so the text description is used instead.

Validation: median delay **2.67 min**, and only 196 rows (about 0.01%) beyond ±3 hours.

### Results
Delay = last predicted arrival minus scheduled arrival, ~1.67M stop observations, delays beyond ±2 hours excluded.

| Segment | Avg delay | % stops >5 min late |
|---|---|---|
| Morning rush (7-9am) | 2.44 min | 16.2% |
| Midday (10am-3pm) | 3.74 min | 29.0% |
| **Evening rush (4-6pm)** | **5.34 min** | **39.3%** |
| Evening/night | 3.22 min | 25.1% |
| Weekday / Saturday / Sunday | 3.76 / 3.30 / 3.28 min | 27.7% / 31.2% / 22.2% |
| Rain vs. Clear | 3.91 vs. 3.87 min | 30.3% vs. 27.9% |

- The most delay-prone routes are evening, late-night, and Saturday variants of the Green and Greenhopper lines (about 6-9 min average).
- **Weather: inconclusive.** Rain is only ~2.4% of observations, there was no snow, and ~19% of stops had no weather match.

### Limitations
- Delay is MTD's *predicted* lateness, not verified actual arrival.
- About 4 weeks of data, no winter conditions, and rain is confounded with time of day.
- Nov 9-10 excluded and not investigated.
- Only the first static schedule version is loaded. Later versions would need version-aware joins.

### Rebuild
Run the files in `sql/redshift/` in order (`01_trip_updates.sql`, `02_static_gtfs.sql`, `03_weather.sql`, `04_gold_delay_and_analysis.sql`). The source data lives in S3, so the warehouse can be recreated at any time. Proof of the runs is in `documentations/`.

