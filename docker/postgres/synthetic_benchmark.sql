-- Override the sample size with psql -v benchmark_rows=200000.
\if :{?benchmark_rows}
\else
\set benchmark_rows 100000
\endif

CREATE TEMP TABLE benchmark_trips AS
WITH history AS (
    SELECT i, timestamptz '2012-01-01 07:00 UTC' + (i - 1) * interval '22 minutes' AS started_at
    FROM generate_series(1, :'benchmark_rows'::integer) AS x(i)
)
SELECT i::bigint AS trip_id, (1 + (i - 1) % 995)::bigint AS user_id,
       (1 + (i - 1) % 500)::bigint AS bicycle_id, (1 + i % 2)::bigint AS tariff_id,
       (1 + (i - 1) % 50)::bigint AS start_station_id, (1 + (i + 11) % 50)::bigint AS end_station_id,
       started_at, started_at + interval '1 minute' * (4 + i % 15) AS ended_at
FROM history;
ANALYZE benchmark_trips;

PREPARE benchmark_departures AS SELECT * FROM benchmark_trips
WHERE start_station_id = 7 AND started_at BETWEEN '2013-01-01 UTC' AND '2013-02-01 UTC';
PREPARE benchmark_arrivals AS SELECT * FROM benchmark_trips
WHERE end_station_id = 7 AND ended_at BETWEEN '2013-01-01 UTC' AND '2013-02-01 UTC';
PREPARE benchmark_user_trips AS SELECT * FROM benchmark_trips WHERE user_id = 7
ORDER BY started_at DESC LIMIT 10;

EXPLAIN (ANALYZE, BUFFERS) EXECUTE benchmark_departures;
EXPLAIN (ANALYZE, BUFFERS) EXECUTE benchmark_arrivals;
EXPLAIN (ANALYZE, BUFFERS) EXECUTE benchmark_user_trips;

CREATE INDEX ON benchmark_trips (start_station_id, started_at);
CREATE INDEX ON benchmark_trips (end_station_id, ended_at);
CREATE INDEX ON benchmark_trips (user_id, started_at DESC);
ANALYZE benchmark_trips;

EXPLAIN (ANALYZE, BUFFERS) EXECUTE benchmark_departures;
EXPLAIN (ANALYZE, BUFFERS) EXECUTE benchmark_arrivals;
EXPLAIN (ANALYZE, BUFFERS) EXECUTE benchmark_user_trips;

DEALLOCATE benchmark_departures;
DEALLOCATE benchmark_arrivals;
DEALLOCATE benchmark_user_trips;
