-- Run against the reproducibly seeded rental schema as a PostgreSQL administrator.
BEGIN;
SET LOCAL ROLE rental_app;

DO $$
DECLARE t rental.trips%ROWTYPE; repaired bigint;
BEGIN
    IF (SELECT free_docks FROM rental.station_inventory WHERE station_id = 50) <> 0 OR
       (SELECT count(*) FROM rental.open_trip_details) <> 1 OR
       (SELECT sum(paid_trips) FROM rental.station_daily_revenue) <>
           (SELECT count(*) FROM rental.payments) THEN
        RAISE EXCEPTION 'Unexpected seed reports';
    END IF;
    IF rental.trip_price(2, 0.50, interval '12 minutes 10 seconds') <> 8.50 THEN
        RAISE EXCEPTION 'Unexpected price';
    END IF;
    BEGIN
        UPDATE rental.bicycles SET station_id = NULL WHERE bicycle_id = 3;
        RAISE EXCEPTION 'Application may not change bicycle state directly';
    EXCEPTION WHEN insufficient_privilege THEN NULL;
    END;
    BEGIN
        PERFORM rental.start_trip(1000, 3);
        RAISE EXCEPTION 'Blocked client was allowed to rent';
    EXCEPTION WHEN SQLSTATE 'P2001' THEN NULL;
    END;
    t := rental.start_trip(3, 3);
    BEGIN
        PERFORM rental.start_trip(4, 3);
        RAISE EXCEPTION 'Bicycle was rented twice';
    EXCEPTION WHEN SQLSTATE 'P2002' THEN NULL;
    END;
    BEGIN
        PERFORM rental.finish_trip(t.trip_id, 50);
        RAISE EXCEPTION 'Full station accepted a return';
    EXCEPTION WHEN SQLSTATE 'P2004' THEN NULL;
    END;
    IF EXISTS (SELECT 1 FROM rental.payments WHERE trip_id = t.trip_id) THEN
        RAISE EXCEPTION 'Rejected return created a payment';
    END IF;
    PERFORM rental.finish_trip(t.trip_id, 49);
    IF NOT EXISTS (SELECT 1 FROM rental.payments WHERE trip_id = t.trip_id)
       OR NOT EXISTS (SELECT 1 FROM rental.bicycles WHERE bicycle_id = 3 AND status = 'available' AND station_id = 49) THEN
        RAISE EXCEPTION 'Return did not update all entities';
    END IF;
    repaired := rental.send_to_maintenance(3, 'Smoke test');
    IF rental.finish_maintenance(repaired, 49) <> 3 THEN RAISE EXCEPTION 'Wrong repaired bicycle'; END IF;
END
$$;

RESET ROLE;
CREATE FUNCTION pg_temp.reject_test_payment() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'Forced payment failure' USING ERRCODE = 'P2099';
END
$$;
CREATE TRIGGER reject_test_payment BEFORE INSERT ON rental.payments
FOR EACH ROW EXECUTE FUNCTION pg_temp.reject_test_payment();

DO $$
DECLARE t rental.trips%ROWTYPE; n bigint;
BEGIN
    t := rental.start_trip(4, 4);
    SELECT count(*) INTO n FROM rental.audit_log;
    BEGIN
        PERFORM rental.finish_trip(t.trip_id, 49);
        RAISE EXCEPTION 'Test trigger did not fail';
    EXCEPTION WHEN SQLSTATE 'P2099' THEN NULL;
    END;
    IF EXISTS (SELECT 1 FROM rental.trips WHERE trip_id = t.trip_id AND ended_at IS NOT NULL)
       OR EXISTS (SELECT 1 FROM rental.payments WHERE trip_id = t.trip_id)
       OR (SELECT status FROM rental.bicycles WHERE bicycle_id = 4) <> 'rented'
       OR (SELECT count(*) FROM rental.audit_log) <> n THEN
        RAISE EXCEPTION 'Business transaction was not rolled back';
    END IF;
END
$$;
ROLLBACK;
