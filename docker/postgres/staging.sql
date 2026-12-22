\getenv owner SOURCE_USER
\getenv loader LOADER_USER

CREATE SCHEMA IF NOT EXISTS staging AUTHORIZATION :"owner";
SET ROLE :"owner";

CREATE TABLE IF NOT EXISTS staging.batches (
    batch_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    feed text NOT NULL CHECK (feed IN (
        'trips', 'station_information', 'station_status', 'system_regions', 'vehicle_types'
    )),
    publication_key text NOT NULL,
    object_key text NOT NULL,
    etag text NOT NULL,
    observed_at timestamptz,
    last_updated bigint CHECK (last_updated >= 0),
    ttl integer CHECK (ttl >= 0),
    version text,
    staged_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    row_count bigint NOT NULL CHECK (row_count >= 0),
    UNIQUE (feed, object_key, etag)
);

CREATE TABLE IF NOT EXISTS staging.citibike_trips (
    batch_id bigint NOT NULL REFERENCES staging.batches,
    csv_name text NOT NULL,
    row_number integer NOT NULL CHECK (row_number > 0),
    ride_id text,
    rideable_type text,
    member_casual text,
    started_at text,
    ended_at text,
    start_station_id text,
    end_station_id text,
    start_station_name text,
    end_station_name text,
    start_lat text,
    start_lng text,
    end_lat text,
    end_lng text,
    malformed boolean NOT NULL,
    PRIMARY KEY (batch_id, csv_name, row_number)
);

CREATE TABLE IF NOT EXISTS staging.gbfs_station_information (
    batch_id bigint NOT NULL REFERENCES staging.batches,
    row_number integer NOT NULL CHECK (row_number > 0),
    station_id text NOT NULL CHECK (station_id <> ''),
    name text NOT NULL CHECK (name <> ''),
    short_name text,
    lat double precision NOT NULL,
    lon double precision NOT NULL,
    region_id text,
    capacity integer,
    is_charging boolean,
    rental_uri_android text,
    rental_uri_ios text,
    rental_uri_web text,
    PRIMARY KEY (batch_id, row_number)
);

CREATE TABLE IF NOT EXISTS staging.gbfs_station_status (
    batch_id bigint NOT NULL REFERENCES staging.batches,
    row_number integer NOT NULL CHECK (row_number > 0),
    station_id text NOT NULL CHECK (station_id <> ''),
    last_reported bigint,
    num_bikes_available integer NOT NULL,
    num_docks_available integer NOT NULL,
    num_ebikes_available integer,
    num_bikes_disabled integer,
    num_docks_disabled integer,
    num_scooters_available integer,
    num_scooters_unavailable integer,
    is_installed smallint NOT NULL CHECK (is_installed IN (0, 1)),
    is_renting smallint NOT NULL CHECK (is_renting IN (0, 1)),
    is_returning smallint NOT NULL CHECK (is_returning IN (0, 1)),
    PRIMARY KEY (batch_id, row_number)
);

CREATE TABLE IF NOT EXISTS staging.gbfs_system_regions (
    batch_id bigint NOT NULL REFERENCES staging.batches,
    row_number integer NOT NULL CHECK (row_number > 0),
    region_id text NOT NULL CHECK (region_id <> ''),
    name text NOT NULL CHECK (name <> ''),
    PRIMARY KEY (batch_id, row_number)
);

CREATE TABLE IF NOT EXISTS staging.gbfs_vehicle_types (
    batch_id bigint NOT NULL REFERENCES staging.batches,
    row_number integer NOT NULL CHECK (row_number > 0),
    vehicle_type_id text NOT NULL CHECK (vehicle_type_id <> ''),
    form_factor text NOT NULL,
    propulsion_type text NOT NULL,
    max_range_meters double precision,
    PRIMARY KEY (batch_id, row_number)
);

GRANT USAGE ON SCHEMA staging TO :"loader";
GRANT SELECT, INSERT ON staging.batches, staging.citibike_trips, staging.gbfs_station_information,
    staging.gbfs_station_status, staging.gbfs_system_regions, staging.gbfs_vehicle_types TO :"loader";
GRANT UPDATE (row_count) ON staging.batches TO :"loader";

RESET ROLE;
