-- =============================================================================
-- Metabase dashboard: "USGS Earthquake Monitor"
-- Each query below is one saved question (card) on the dashboard.
-- Create in Metabase: + New -> SQL query -> database "USGS Quakes" -> paste.
-- =============================================================================


-- 1. Earthquakes (last 24h)                         Visualization: Number
SELECT count(*) AS earthquakes_24h
FROM clean.earthquakes
WHERE is_earthquake
  AND event_time >= now() - interval '24 hours';


-- 2. Strongest quake (last 24h)                     Visualization: Number (1 decimal)
SELECT max(magnitude) AS max_magnitude_24h
FROM clean.earthquakes
WHERE is_earthquake
  AND event_time >= now() - interval '24 hours';


-- 3. M4.5+ quakes (last 24h)                        Visualization: Number
SELECT count(*) AS significant_quakes_24h
FROM clean.earthquakes
WHERE is_earthquake
  AND magnitude >= 4.5
  AND event_time >= now() - interval '24 hours';


-- 4. Minutes since last pipeline run                Visualization: Gauge (0-20 green, 20-40 yellow, 40-60 red)
SELECT round(extract(epoch FROM now() - max(finished_at)) / 60) AS minutes_since_last_success
FROM ops.pipeline_runs
WHERE status = 'success';


-- 5. Earthquake map, M2.5+ (last 7 days)            Visualization: Map -> Pin map
SELECT event_id, place, magnitude, event_time, latitude, longitude
FROM clean.earthquakes
WHERE is_earthquake
  AND magnitude >= 2.5
  AND event_time >= now() - interval '7 days'
ORDER BY magnitude DESC
LIMIT 2000;


-- 6. Earthquakes per hour (last 7 days)             Visualization: Line
SELECT date_trunc('hour', event_time) AS hour,
       count(*)                       AS earthquakes
FROM clean.earthquakes
WHERE is_earthquake
  AND event_time >= now() - interval '7 days'
GROUP BY 1
ORDER BY 1;


-- 7. Magnitude distribution (last 7 days)           Visualization: Bar
SELECT CASE
         WHEN magnitude < 1  THEN '< 1'
         WHEN magnitude >= 6 THEN '6+'
         ELSE floor(magnitude)::int || '-' || (floor(magnitude)::int + 1)
       END      AS magnitude_range,
       count(*) AS earthquakes
FROM clean.earthquakes
WHERE is_earthquake
  AND magnitude IS NOT NULL
  AND event_time >= now() - interval '7 days'
GROUP BY 1
ORDER BY min(magnitude);


-- 8. Most active regions (last 7 days)              Visualization: Row
--    Region = text after the last comma in "place"; CA/MX expanded to full names
SELECT CASE r WHEN 'CA' THEN 'California' WHEN 'MX' THEN 'Mexico' ELSE r END AS region,
       count(*) AS earthquakes
FROM (
    SELECT regexp_replace(place, '^.*,\s*', '') AS r
    FROM clean.earthquakes
    WHERE is_earthquake
      AND place IS NOT NULL
      AND event_time >= now() - interval '7 days'
) s
GROUP BY 1
ORDER BY 2 DESC
LIMIT 10;


-- 9. Top 10 strongest earthquakes (last 7 days)     Visualization: Table
SELECT event_time, magnitude, mag_type, place, depth_km, review_status, detail_url
FROM clean.earthquakes
WHERE is_earthquake
  AND magnitude IS NOT NULL
  AND event_time >= now() - interval '7 days'
ORDER BY magnitude DESC
LIMIT 10;


-- 10. Pipeline health (last 20 runs)                Visualization: Table
SELECT run_id,
       started_at,
       status,
       round(extract(epoch FROM finished_at - started_at)::numeric, 1) AS duration_sec,
       rows_extracted,
       rows_raw_new,
       rows_upserted,
       rows_rejected,
       error_message
FROM ops.pipeline_runs
ORDER BY run_id DESC
LIMIT 20;