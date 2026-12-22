-- Run against the seeded baseline in a disposable database before applying version 001.
BEGIN;
DO $$
BEGIN
    IF current_database() NOT LIKE 'citibike_test_%' THEN
        RAISE EXCEPTION 'Use a disposable citibike_test_ database';
    END IF;
    IF EXISTS (SELECT FROM information_schema.columns
               WHERE table_schema = 'synthetic' AND table_name = 'users' AND column_name = 'display_name') THEN
        RAISE EXCEPTION 'Expected the schema before migration 001';
    END IF;
END
$$;

CREATE TEMP TABLE customers_before AS SELECT user_id, email, is_active FROM synthetic.users;
CREATE TEMP TABLE trips_before AS SELECT * FROM synthetic.trips;
\i /migrations/001_user_display_name.sql

DO $$
BEGIN
    IF (SELECT count(*) FROM customers_before) <> 1000 OR EXISTS (
        (SELECT user_id, email, is_active FROM synthetic.users EXCEPT SELECT * FROM customers_before)
        UNION ALL (SELECT * FROM customers_before EXCEPT SELECT user_id, email, is_active FROM synthetic.users)
    ) OR EXISTS (
        (SELECT * FROM synthetic.trips EXCEPT SELECT * FROM trips_before)
        UNION ALL (SELECT * FROM trips_before EXCEPT SELECT * FROM synthetic.trips)
    ) OR EXISTS (SELECT FROM synthetic.users WHERE display_name IS NOT NULL) THEN
        RAISE EXCEPTION 'Migration changed existing customer or rental data';
    END IF;
END
$$;

SET ROLE app_user;
UPDATE synthetic.users SET display_name = 'Migration fixture' WHERE user_id = 1;
RESET ROLE;
\i /migrations/001_user_display_name.sql
DO $$
BEGIN
    IF (SELECT display_name FROM synthetic.users WHERE user_id = 1) IS DISTINCT FROM 'Migration fixture' THEN
        RAISE EXCEPTION 'Reapplying the migration erased the new value';
    END IF;
END
$$;
COMMIT;
