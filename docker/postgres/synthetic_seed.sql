\getenv owner SOURCE_USER
\getenv history_rows RENTAL_HISTORY_ROWS
SET ROLE :"owner";
SET search_path = synthetic, pg_catalog;

SELECT NOT EXISTS (SELECT 1 FROM users) AS seed_needed \gset
\if :seed_needed
INSERT INTO users (email, is_active)
SELECT 'rider' || i || '@example.test', i <= 995 FROM generate_series(1, 1000) AS x(i);

INSERT INTO stations (name, latitude, longitude, capacity)
SELECT 'Station ' || i, 40.7 + i / 1000.0, -74 + i / 1000.0,
       CASE WHEN i = 50 THEN 10 ELSE 25 END
FROM generate_series(1, 50) AS x(i);

INSERT INTO bicycle_types (name) VALUES ('Classic bicycle'), ('Electric bicycle');
INSERT INTO tariffs (type_id, valid_from, unlock_fee, price_per_minute)
VALUES (1, '2010-01-01 UTC', 2, 0.50), (2, '2010-01-01 UTC', 3, 0.70);

INSERT INTO bicycles (type_id, station_id)
SELECT 1 + i % 2, 1 + (i - 1) % 50 FROM generate_series(1, 500) AS x(i);

WITH history AS (
    SELECT i, 1 + (i - 1) % 500 AS bicycle_id,
           timestamptz '2012-01-01 07:00 UTC' + (i - 1) * interval '22 minutes' AS started_at,
           interval '1 minute' * (4 + i % 15) AS duration
    FROM generate_series(1, :history_rows) AS x(i)
), completed AS (
    INSERT INTO trips (user_id, bicycle_id, tariff_id, start_station_id, end_station_id, started_at, ended_at)
    -- Give the first three riders four extra trips each for the repeat-rider report.
    SELECT CASE WHEN i BETWEEN 981 AND 992 THEN 1 + (i - 981) % 3
                ELSE 1 + (i - 1) % 995 END,
           history.bicycle_id, b.type_id, 1 + (i - 1) % 50,
           1 + (i + 11) % 50, started_at, started_at + duration
    FROM history JOIN bicycles AS b USING (bicycle_id)
    RETURNING *
)
INSERT INTO payments (trip_id, amount, paid_at)
SELECT completed.trip_id, trip_price(tariff.unlock_fee, tariff.price_per_minute,
                                    completed.ended_at - completed.started_at), completed.ended_at
FROM completed JOIN tariffs AS tariff USING (tariff_id);

SELECT start_trip(1, 1);
SELECT send_to_maintenance(2, 'Brake inspection');
SELECT refresh_revenue();
\endif
RESET ROLE;
RESET search_path;
