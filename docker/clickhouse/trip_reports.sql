-- For one archive month, filter source_month inside departures.
WITH departures AS (
    SELECT start_station_code, count() AS trip_count
    FROM analytics.trips
    GROUP BY start_station_code
)
SELECT d.start_station_code, s.csv_name, d.trip_count
FROM departures AS d
LEFT JOIN analytics.stations AS s ON s.station_code = d.start_station_code
ORDER BY d.trip_count DESC, d.start_station_code NULLS LAST
SETTINGS join_use_nulls = 1;

-- Hour of day in the NYC local time supplied by the archives (0–23).
SELECT toHour(t.started_at) AS start_hour, count() AS trip_count
FROM analytics.trips AS t
GROUP BY start_hour
ORDER BY start_hour;
