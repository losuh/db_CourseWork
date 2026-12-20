-- 1. Available bicycles and free docks, including empty stations.
SELECT * FROM rental.station_inventory ORDER BY free_docks, station_id;

-- 2. Active rentals with client and departure station.
SELECT * FROM rental.open_trip_details ORDER BY started_at;

-- 3. Clients with at least five paid trips.
SELECT u.user_id, u.email, count(*) AS paid_trips, sum(p.amount) AS spent
FROM rental.users AS u JOIN rental.trips AS t USING (user_id)
JOIN rental.payments AS p USING (trip_id)
GROUP BY u.user_id HAVING count(*) >= 5
ORDER BY spent DESC, u.user_id;

-- 4. Clients eligible to start an additional trip.
SELECT user_id, email FROM rental.users AS u WHERE is_active
AND NOT EXISTS (SELECT 1 FROM rental.trips AS t WHERE t.user_id = u.user_id AND t.ended_at IS NULL)
ORDER BY user_id;

-- 5. Bicycle types with active maintenance and the oldest open job.
SELECT bt.type_id, bt.name,
    (SELECT min(m.opened_at) FROM rental.maintenance AS m JOIN rental.bicycles AS b USING (bicycle_id)
     WHERE b.type_id = bt.type_id AND m.closed_at IS NULL) AS oldest_open_job
FROM rental.bicycle_types AS bt
WHERE EXISTS (SELECT 1 FROM rental.bicycles AS b JOIN rental.maintenance AS m USING (bicycle_id)
              WHERE b.type_id = bt.type_id AND m.closed_at IS NULL);

-- 6. Daily revenue from the refreshable materialized view.
SELECT r.*, s.name FROM rental.station_daily_revenue AS r
JOIN rental.stations AS s USING (station_id)
ORDER BY rental_date DESC, revenue DESC;

-- 7. Hourly throughput and daily station ranking.
WITH events AS (
    SELECT t.start_station_id AS station_id, date_trunc('hour', t.started_at AT TIME ZONE 'America/New_York') AS hour,
           1 AS departures, 0 AS arrivals, coalesce(p.amount, 0) AS revenue
    FROM rental.trips AS t LEFT JOIN rental.payments AS p USING (trip_id)
    UNION ALL
    SELECT t.end_station_id, date_trunc('hour', t.ended_at AT TIME ZONE 'America/New_York'), 0, 1, 0
    FROM rental.trips AS t WHERE t.ended_at IS NOT NULL
), hourly AS (
    SELECT station_id, hour, sum(departures) AS departures, sum(arrivals) AS arrivals, sum(revenue) AS revenue
    FROM events GROUP BY station_id, hour
), ranked AS (
    SELECT hourly.*, sum(revenue) OVER (PARTITION BY station_id, hour::date ORDER BY hour) AS daily_running_revenue,
           rank() OVER (PARTITION BY hour ORDER BY departures + arrivals DESC) AS load_rank
    FROM hourly
)
SELECT r.*, s.name FROM ranked AS r JOIN rental.stations AS s USING (station_id)
ORDER BY hour DESC, load_rank, station_id;

-- 8. Availability by type, repair backlog and repair share.
WITH fleet AS (
    SELECT type_id, count(*) AS total,
           count(*) FILTER (WHERE status = 'available') AS available,
           count(*) FILTER (WHERE status = 'rented') AS rented
    FROM rental.bicycles GROUP BY type_id
), repairs AS (
    SELECT b.type_id, count(*) AS open_jobs, min(m.opened_at) AS oldest_job
    FROM rental.maintenance AS m JOIN rental.bicycles AS b USING (bicycle_id)
    WHERE m.closed_at IS NULL GROUP BY b.type_id
)
SELECT bt.name, coalesce(f.total, 0) AS fleet_size, coalesce(f.available, 0) AS available,
       coalesce(f.rented, 0) AS rented, coalesce(r.open_jobs, 0) AS open_jobs, r.oldest_job,
       round(100.0 * coalesce(r.open_jobs, 0) / nullif(f.total, 0), 2) AS repair_percent
FROM rental.bicycle_types AS bt LEFT JOIN fleet AS f USING (type_id)
LEFT JOIN repairs AS r USING (type_id) ORDER BY repair_percent DESC NULLS LAST, bt.name;
