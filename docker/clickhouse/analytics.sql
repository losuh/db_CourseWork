CREATE TABLE IF NOT EXISTS publications (
    feed LowCardinality(String),
    publication_key String,
    batch_id UUID,
    object_key String,
    etag String,
    row_count UInt64,
    published_at DateTime64(6, 'UTC') DEFAULT now64(6)
) ENGINE = ReplacingMergeTree(published_at)
ORDER BY (feed, publication_key);

CREATE TABLE IF NOT EXISTS trips_data (
    source_month Date,
    batch_id UUID,
    ride_id String,
    ride_type LowCardinality(String),
    rider_category LowCardinality(String),
    started_at DateTime64(3, 'UTC'),
    ended_at DateTime64(3, 'UTC'),
    start_station_code Nullable(String),
    end_station_code Nullable(String),
    start_lat Nullable(Float64),
    start_lon Nullable(Float64),
    end_lat Nullable(Float64),
    end_lon Nullable(Float64),
    start_station_name Nullable(String),
    end_station_name Nullable(String),
    row_digest UInt64 MATERIALIZED cityHash64(tuple(ride_type, rider_category, started_at, ended_at,
        start_station_code, end_station_code, start_lat, start_lon, end_lat, end_lon,
        start_station_name, end_station_name))
) ENGINE = ReplacingMergeTree
PARTITION BY toYYYYMM(source_month)
ORDER BY (source_month, batch_id, ride_id, row_digest);

CREATE TABLE IF NOT EXISTS station_profiles_data (
    batch_id UUID,
    gbfs_id String,
    observed_at DateTime64(3, 'UTC'),
    station_code Nullable(String),
    region_code Nullable(String),
    name String,
    latitude Float64,
    longitude Float64,
    capacity Nullable(UInt32)
) ENGINE = MergeTree
PARTITION BY toYYYYMM(observed_at)
ORDER BY (observed_at, gbfs_id, batch_id);

CREATE TABLE IF NOT EXISTS station_status_data (
    batch_id UUID,
    gbfs_id String,
    observed_at DateTime64(3, 'UTC'),
    last_reported Nullable(DateTime64(3, 'UTC')),
    bikes_available UInt32,
    docks_available UInt32,
    ebikes_available Nullable(UInt32),
    bikes_disabled Nullable(UInt32),
    docks_disabled Nullable(UInt32),
    is_installed Bool,
    is_renting Bool,
    is_returning Bool
) ENGINE = MergeTree
PARTITION BY toYYYYMM(observed_at)
ORDER BY (observed_at, gbfs_id, batch_id);

CREATE TABLE IF NOT EXISTS station_vehicle_availability_data (
    batch_id UUID,
    gbfs_id String,
    observed_at DateTime64(3, 'UTC'),
    vehicle_type_id String,
    available_count UInt32
) ENGINE = MergeTree
PARTITION BY toYYYYMM(observed_at)
ORDER BY (observed_at, gbfs_id, vehicle_type_id, batch_id);

CREATE TABLE IF NOT EXISTS regions_data (
    batch_id UUID,
    region_code String,
    name String,
    observed_at DateTime64(3, 'UTC')
) ENGINE = MergeTree ORDER BY (region_code, observed_at, batch_id);

CREATE TABLE IF NOT EXISTS gbfs_vehicle_types_data (
    batch_id UUID,
    vehicle_type_id String,
    form_factor LowCardinality(String),
    propulsion_type LowCardinality(String),
    max_range_meters Nullable(Float64),
    observed_at DateTime64(3, 'UTC')
) ENGINE = MergeTree ORDER BY (vehicle_type_id, observed_at, batch_id);

-- Only completed batches are visible to reports. The CSV time columns hold
-- New York wall-clock values, encoded on a UTC axis without a timezone shift.
CREATE VIEW IF NOT EXISTS trips AS
SELECT * EXCEPT (batch_id, row_digest) FROM trips_data FINAL
WHERE (source_month, batch_id) IN (
    SELECT toDate(publication_key), batch_id FROM publications FINAL WHERE feed = 'trips'
);

CREATE VIEW IF NOT EXISTS stations AS
SELECT station_code, argMax(station_name, event_at) AS csv_name, max(event_at) AS csv_name_at
FROM (
    SELECT start_station_code AS station_code, start_station_name AS station_name, started_at AS event_at FROM trips
    UNION ALL
    SELECT end_station_code, end_station_name, ended_at FROM trips
)
WHERE station_code IS NOT NULL AND station_name IS NOT NULL GROUP BY station_code;

CREATE VIEW IF NOT EXISTS station_profiles AS
SELECT * EXCEPT batch_id FROM station_profiles_data
WHERE batch_id IN (SELECT batch_id FROM publications FINAL WHERE feed = 'station_information');

CREATE VIEW IF NOT EXISTS gbfs_stations AS
SELECT * FROM station_profiles
WHERE observed_at = (SELECT max(observed_at) FROM station_profiles)
ORDER BY gbfs_id LIMIT 1 BY gbfs_id;

CREATE VIEW IF NOT EXISTS station_status AS
SELECT * EXCEPT batch_id FROM station_status_data
WHERE batch_id IN (SELECT batch_id FROM publications FINAL WHERE feed = 'station_status');

CREATE VIEW IF NOT EXISTS station_vehicle_availability AS
SELECT * EXCEPT batch_id FROM station_vehicle_availability_data
WHERE batch_id IN (SELECT batch_id FROM publications FINAL WHERE feed = 'station_status');

CREATE VIEW IF NOT EXISTS regions AS
SELECT * EXCEPT batch_id FROM regions_data
WHERE batch_id IN (SELECT batch_id FROM publications FINAL WHERE feed = 'system_regions')
ORDER BY observed_at DESC LIMIT 1 BY region_code;

CREATE VIEW IF NOT EXISTS gbfs_vehicle_types AS
SELECT * EXCEPT batch_id FROM gbfs_vehicle_types_data
WHERE batch_id IN (SELECT batch_id FROM publications FINAL WHERE feed = 'vehicle_types')
ORDER BY observed_at DESC LIMIT 1 BY vehicle_type_id;

CREATE VIEW IF NOT EXISTS station_flow_15m AS
SELECT station_code, slot, countIf(is_start) AS departures, countIf(NOT is_start) AS arrivals
FROM (
    SELECT start_station_code AS station_code, toStartOfFifteenMinutes(started_at) AS slot, true AS is_start FROM trips
    UNION ALL
    SELECT end_station_code, toStartOfFifteenMinutes(ended_at), false FROM trips
)
WHERE station_code IS NOT NULL GROUP BY station_code, slot;

CREATE VIEW IF NOT EXISTS station_code_coverage AS
WITH station_codes AS (
    SELECT station_code, count() AS matches FROM gbfs_stations
    WHERE station_code IS NOT NULL GROUP BY station_code
)
SELECT source_month,
       multiIf(code IS NULL, 'missing_csv_code', matches = 0, 'no_gbfs_match',
               matches = 1, 'unique_match', 'ambiguous_match') AS match_status,
       uniqExact(code) AS distinct_codes, count() AS trip_endpoints
FROM (
    SELECT source_month, arrayJoin([start_station_code, end_station_code]) AS code FROM trips
) AS endpoints
LEFT JOIN station_codes ON endpoints.code = station_codes.station_code
GROUP BY source_month, match_status;

CREATE VIEW IF NOT EXISTS station_hour_forecast AS
WITH
    toStartOfFifteenMinutes(parseDateTimeBestEffort(
        formatDateTime(now(), '%F %T', 'America/New_York'), 'UTC')) AS local_slot,
    latest_status AS (
        SELECT * FROM station_status
        WHERE observed_at >= now() - INTERVAL 30 MINUTE
        ORDER BY observed_at DESC LIMIT 1 BY gbfs_id
    ),
    current_stations AS (
        SELECT station_code, any(gbfs_id) AS gbfs_id, any(name) AS name,
               any(latitude) AS latitude, any(longitude) AS longitude
        FROM gbfs_stations WHERE station_code IS NOT NULL GROUP BY station_code HAVING count() = 1
    ),
    historical_days AS (
        SELECT station_code, toDayOfWeek(slot) AS weekday, uniqExact(toDate(slot)) AS sample_days
        FROM station_flow_15m WHERE slot < toStartOfDay(local_slot) GROUP BY station_code, weekday
    ),
    historical_slots AS (
        SELECT station_code, toDayOfWeek(slot) AS weekday, toHour(slot) AS hour,
               toMinute(slot) AS minute, sum(departures) AS departures, sum(arrivals) AS arrivals
        FROM station_flow_15m WHERE slot < toStartOfDay(local_slot)
        GROUP BY station_code, weekday, hour, minute
    ),
    inputs AS (
        SELECT p.gbfs_id AS gbfs_id, p.station_code AS station_code, p.name AS name,
               p.latitude AS latitude, p.longitude AS longitude, s.observed_at AS observed_at,
               s.bikes_available AS bikes_available, s.docks_available AS docks_available,
               step.number AS step, addMinutes(local_slot, 15 * step.number) AS slot
        FROM current_stations AS p INNER JOIN latest_status AS s ON p.gbfs_id = s.gbfs_id
        CROSS JOIN numbers(4) AS step
        WHERE s.is_installed AND s.is_renting AND s.is_returning
            AND s.last_reported >= now() - INTERVAL 30 MINUTE
    ),
    predictions AS (
        SELECT i.*, d.sample_days AS sample_days,
               (toFloat64(h.arrivals) - toFloat64(h.departures)) / d.sample_days AS net
        FROM inputs AS i INNER JOIN historical_days AS d
           ON i.station_code = d.station_code AND toDayOfWeek(i.slot) = d.weekday
        LEFT JOIN historical_slots AS h ON i.station_code = h.station_code AND toDayOfWeek(i.slot) = h.weekday
           AND toHour(i.slot) = h.hour AND toMinute(i.slot) = h.minute
    )
SELECT *, bikes_available + sum(net) OVER (PARTITION BY gbfs_id ORDER BY step) AS predicted_bikes,
          docks_available - sum(net) OVER (PARTITION BY gbfs_id ORDER BY step) AS predicted_docks
FROM predictions;

CREATE VIEW IF NOT EXISTS rebalancing_candidates AS
WITH bounds AS (
    SELECT gbfs_id, any(name) AS name, any(latitude) AS latitude, any(longitude) AS longitude,
           greatest(0, -min(predicted_bikes)) AS shortage,
           greatest(0, least(min(bikes_available), min(predicted_bikes)) - 2) AS surplus,
           greatest(0, least(min(docks_available), min(predicted_docks))) AS receiving_docks
    FROM station_hour_forecast GROUP BY gbfs_id HAVING count() = 4
)
SELECT recipient.gbfs_id AS recipient_id, recipient.name AS recipient_name,
       donor.gbfs_id AS donor_id, donor.name AS donor_name,
       greatCircleDistance(recipient.longitude, recipient.latitude, donor.longitude, donor.latitude) AS distance_m,
       least(ceil(recipient.shortage), floor(recipient.receiving_docks), floor(donor.surplus)) AS bicycles
FROM bounds AS recipient CROSS JOIN bounds AS donor
WHERE recipient.gbfs_id <> donor.gbfs_id AND recipient.shortage > 0
    AND recipient.receiving_docks >= 1 AND donor.surplus >= 1
ORDER BY recipient_id, distance_m LIMIT 3 BY recipient_id;
