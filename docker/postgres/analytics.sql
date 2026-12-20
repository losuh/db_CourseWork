-- Airflow's publication journal. Analytical facts live in ClickHouse.
\getenv owner SOURCE_USER
\getenv loader LOADER_USER

CREATE SCHEMA IF NOT EXISTS analytics AUTHORIZATION :"owner";
SET ROLE :"owner";

CREATE TABLE IF NOT EXISTS analytics.ingest_files (
    feed text NOT NULL CHECK (feed IN ('trips', 'station_information', 'station_status', 'system_regions', 'vehicle_types')),
    publication_key text NOT NULL,
    object_key text NOT NULL,
    etag text NOT NULL,
    batch_id uuid NOT NULL UNIQUE,
    row_count bigint NOT NULL CHECK (row_count > 0),
    published_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (feed, publication_key)
);

GRANT USAGE ON SCHEMA analytics TO :"loader";
GRANT SELECT, INSERT, UPDATE ON analytics.ingest_files TO :"loader";
RESET ROLE;
