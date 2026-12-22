-- For a single archive month, add WHERE t.source_month = toDate('2024-01-01').
SELECT t.start_station_code, s.csv_name, count() AS trip_count
FROM analytics.trips AS t
LEFT JOIN analytics.stations AS s ON s.station_code = t.start_station_code
GROUP BY t.start_station_code, s.csv_name
ORDER BY trip_count DESC, t.start_station_code NULLS LAST
SETTINGS join_use_nulls = 1;

-- Hour of day in the NYC local time supplied by the archives (0–23).
SELECT toHour(t.started_at) AS start_hour, count() AS trip_count
FROM analytics.trips AS t
GROUP BY start_hour
ORDER BY start_hour;
