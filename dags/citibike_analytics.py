"""Publish validated Citi Bike RAW batches to ClickHouse."""

import csv
import io
import json
import logging
import os
import re
import tempfile
import zipfile
from collections import Counter
from contextlib import closing
from datetime import datetime, timezone
from itertools import batched
from uuid import uuid4

from airflow.sdk import Param, dag, get_current_context, task

TRIP_FIELDS = (
    "ride_id", "rideable_type", "member_casual", "started_at", "ended_at",
    "start_station_id", "end_station_id", "start_lat", "start_lng", "end_lat", "end_lng",
)
CSV_RIDER_CATEGORIES = ("member", "casual")
CSV_RIDE_TYPES = ("classic_bike", "electric_bike", "docked_bike")


def objects(client, bucket, prefix):
    paginator = client.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        yield from page.get("Contents", [])


def trip_archive(client, bucket, month):
    archives = {}
    for obj in objects(client, bucket, "raw/trips/"):
        key = obj["Key"]
        match = re.fullmatch(
            r"raw/trips/year=(\d{4})/month=(0[1-9]|1[0-2])/(?:revision=[^/]+/)?(\d{6})-citibike-tripdata\.zip",
            key,
        )
        if match and match[1] + match[2] == match[3]:
            archives.setdefault(f"{match[1]}-{match[2]}", []).append(obj)

    month = month or max(archives, default=None)
    if month not in archives:
        raise ValueError(f"No Citi Bike ZIP in MinIO for {month}. Collect the RAW month first.")
    latest = max(archives[month], key=lambda obj: (obj["LastModified"], obj["Key"]))
    return month, latest["Key"]


def clean_text(value):
    if value is None:
        return None
    value = value.strip()
    if "\x00" in value:
        raise ValueError("Text contains a NUL byte")
    return value or None


def coordinates(lat, lon):
    try:
        lat, lon = float(lat), float(lon)
    except (TypeError, ValueError):
        return None, None
    if not (-90 <= lat <= 90 and -180 <= lon <= 180):
        return None, None
    return lat, lon


def trip_rows(archive, counters):
    names = [name for name in archive.namelist()
             if name.lower().endswith(".csv") and not name.startswith("__MACOSX/")]
    if not names:
        raise ValueError("Archive contains no trip CSV")
    for name in sorted(names):
        with archive.open(name) as raw:
            reader = csv.DictReader(io.TextIOWrapper(raw, encoding="utf-8-sig", newline=""))
            if not set(TRIP_FIELDS).issubset(reader.fieldnames or ()):
                raise ValueError(f"Unsupported Citi Bike CSV headers in {name}")
            for row in reader:
                counters["seen"] += 1
                try:
                    if None in row or any(row[field] is None for field in TRIP_FIELDS):
                        raise ValueError("Malformed CSV row")
                    ride_id, ride_type, category = (clean_text(row[k]) for k in TRIP_FIELDS[:3])
                    if not all((ride_id, ride_type, category)):
                        raise ValueError("Missing ride ID, vehicle type or rider category")
                    if ride_type not in CSV_RIDE_TYPES or category not in CSV_RIDER_CATEGORIES:
                        raise RuntimeError(f"Unapproved CSV codes: rideable_type={ride_type!r}, member_casual={category!r}")
                    started = datetime.fromisoformat(row["started_at"].strip())
                    ended = datetime.fromisoformat(row["ended_at"].strip())
                    if started.tzinfo or ended.tzinfo or ended <= started:
                        raise ValueError("Invalid local time interval")
                    start = clean_text(row["start_station_id"])
                    end = clean_text(row["end_station_id"])
                    start_coords = coordinates(row["start_lat"], row["start_lng"])
                    end_coords = coordinates(row["end_lat"], row["end_lng"])
                    start_name = clean_text(row.get("start_station_name"))
                    end_name = clean_text(row.get("end_station_name"))
                except ValueError as exc:
                    counters[f"rejected: {exc}"] += 1
                    continue
                counters["valid"] += 1
                yield (ride_id, ride_type, category, started, ended, start, end,
                       *start_coords, *end_coords, start_name, end_name)


def required_text(value):
    value = clean_text(value)
    if value is None:
        raise ValueError("Missing required GBFS identifier or name")
    return value


def nonnegative(value):
    if value is None:
        return None
    if type(value) is not int or value < 0:
        raise ValueError("Invalid GBFS count")
    return value


def flag(value):
    if value not in (0, 1):
        raise ValueError("Invalid GBFS switch")
    return bool(value)


def profile_values(row, observed):
    return (
        required_text(row["station_id"]), observed, clean_text(row.get("short_name")),
        clean_text(row.get("region_id")), required_text(row["name"]),
        *coordinates(row["lat"], row["lon"]), nonnegative(row.get("capacity")),
    )


def status_values(row, observed):
    last_reported = nonnegative(row.get("last_reported"))
    return (
        required_text(row["station_id"]), observed,
        datetime.fromtimestamp(last_reported, timezone.utc) if last_reported else None,
        nonnegative(row["num_bikes_available"]), nonnegative(row["num_docks_available"]),
        nonnegative(row.get("num_ebikes_available")), nonnegative(row.get("num_bikes_disabled")),
        nonnegative(row.get("num_docks_disabled")), flag(row["is_installed"]),
        flag(row["is_renting"]), flag(row["is_returning"]),
    )


class ClickHouse:
    def __init__(self):
        import requests

        config = json.loads(os.environ["AIRFLOW_CONN_CLICKHOUSE"])
        self.url = f"{config['schema']}://{config['host']}:{config['port']}/"
        self.database = config["extra"]["X-ClickHouse-Database"]
        self.session = requests.Session()
        self.session.auth = config["login"], config["password"]

    def close(self):
        self.session.close()

    def query(self, sql, data=None, **params):
        parameters = {f"param_{name}": value for name, value in params.items()}
        parameters.update(database=self.database, wait_end_of_query=1)
        if data is None:
            data = sql.encode()
        else:
            parameters["query"] = sql
        response = self.session.post(self.url, params=parameters, data=data, timeout=(10, 180))
        if not response.ok:
            raise RuntimeError(f"ClickHouse {response.status_code}: {response.text[:2000]}")
        return response.text

    def rows(self, sql, **params):
        return [json.loads(line) for line in self.query(sql + " FORMAT JSONEachRow", **params).splitlines()]

    def insert(self, table, columns, rows):
        for batch in batched(rows, 50000):
            payload = "\n".join(json_row(row) for row in batch).encode("utf-8")
            self.query(f"INSERT INTO {table} ({columns}) FORMAT JSONCompactEachRow", payload)


def json_row(row):
    def encode(value):
        if isinstance(value, datetime):
            if value.tzinfo is not None:
                value = value.astimezone(timezone.utc).replace(tzinfo=None)
            return value.isoformat(sep=" ", timespec="milliseconds")
        raise TypeError(type(value))

    return json.dumps(row, default=encode, allow_nan=False, separators=(",", ":"))


TRIPS_COLUMNS = (
    "source_month, batch_id, ride_id, ride_type, rider_category, started_at, ended_at, "
    "start_station_code, end_station_code, start_lat, start_lon, end_lat, end_lon, "
    "start_station_name, end_station_name"
)


def published_batch(ch, feed, publication_key):
    rows = ch.rows("""SELECT batch_id, object_key, etag, row_count FROM publications FINAL
                    WHERE feed = {feed:String} AND publication_key = {key:String}""",
                   feed=feed, key=publication_key)
    return rows[0] if rows else None


def publish(ch, feed, key, batch_id, object_key, etag, count):
    ch.insert("publications", "feed, publication_key, batch_id, object_key, etag, row_count",
              [(feed, key, batch_id, object_key, etag, count)])


def record_publication(cursor, feed, key, batch_id, object_key, etag, count):
    cursor.execute("""
        INSERT INTO analytics.ingest_files
            (feed, publication_key, object_key, etag, batch_id, row_count)
        VALUES (%s, %s, %s, %s, %s, %s)
        ON CONFLICT (feed, publication_key) DO UPDATE SET
            object_key = EXCLUDED.object_key, etag = EXCLUDED.etag, batch_id = EXCLUDED.batch_id,
            row_count = EXCLUDED.row_count, published_at = clock_timestamp()
        WHERE ingest_files.batch_id <> EXCLUDED.batch_id
    """, (feed, key, object_key, etag, batch_id, count))


def lock_publication(cursor, feed, key):
    cursor.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))", (f"{feed}:{key}",))


def transfer_trips(connection, ch, partition, batch_id, archive, counters):
    # Keep one validated PostgreSQL archive batch at a time in this transaction.
    # Airflow streams rows out of PostgreSQL rather than loading from S3 into ClickHouse.
    with connection.cursor() as cursor:
        cursor.execute("""
            CREATE TEMP TABLE transfer_trips (
                ride_id text NOT NULL,
                ride_type text NOT NULL CHECK (ride_type IN ('classic_bike', 'electric_bike', 'docked_bike')),
                rider_category text NOT NULL CHECK (rider_category IN ('member', 'casual')),
                started_at timestamp NOT NULL,
                ended_at timestamp NOT NULL CHECK (ended_at > started_at),
                start_station_code text,
                end_station_code text,
                start_lat double precision,
                start_lon double precision,
                end_lat double precision,
                end_lon double precision,
                start_station_name text,
                end_station_name text
            ) ON COMMIT DROP
        """)
        with cursor.copy("COPY transfer_trips FROM STDIN") as copy:
            for row in trip_rows(archive, counters):
                copy.write_row(row)
    with connection.cursor("export_trips") as rows:
        rows.itersize = 10000
        rows.execute("SELECT * FROM transfer_trips")
        ch.insert("trips_data", TRIPS_COLUMNS, ((partition, batch_id, *row) for row in rows))


def transfer_gbfs(connection, ch, table, columns, entries):
    # Use one PostgreSQL buffer for the small, feed-specific arrays.
    with connection.cursor() as cursor:
        cursor.execute("""
            CREATE TEMP TABLE IF NOT EXISTS transfer_gbfs_rows (
                payload jsonb NOT NULL CHECK (jsonb_typeof(payload) = 'array')
            ) ON COMMIT DROP
        """)
        cursor.execute("TRUNCATE transfer_gbfs_rows")
        with cursor.copy("COPY transfer_gbfs_rows (payload) FROM STDIN") as copy:
            for entry in entries:
                copy.write_row((json_row(entry),))
    with connection.cursor("export_gbfs") as rows:
        rows.itersize = 10000
        rows.execute("SELECT payload FROM transfer_gbfs_rows")
        ch.insert(table, columns, (payload for payload, in rows))


def ingest_month(connection, ch, client, bucket, month, object_key):
    partition = month + "-01"
    with connection.transaction(), connection.cursor() as cursor:
        lock_publication(cursor, "trips", partition)
        etag = client.head_object(Bucket=bucket, Key=object_key)["ETag"]
        previous = published_batch(ch, "trips", partition)
        if previous and (previous["object_key"], previous["etag"]) == (object_key, etag):
            record_publication(cursor, "trips", partition, previous["batch_id"], object_key, etag,
                               int(previous["row_count"]))
            return

        batch_id = str(uuid4())
        counters = Counter()
        with tempfile.TemporaryFile() as raw:
            client.download_fileobj(bucket, object_key, raw)
            if client.head_object(Bucket=bucket, Key=object_key)["ETag"] != etag:
                raise ValueError(f"Source object changed during download: {object_key}")
            with zipfile.ZipFile(raw) as archive:
                transfer_trips(connection, ch, partition, batch_id, archive, counters)
        counts = ch.rows("""
            SELECT count() AS rows, uniqExact(ride_id) AS unique_ids FROM trips_data FINAL
            WHERE source_month = {month:Date} AND batch_id = {batch:UUID}
        """, month=partition, batch=batch_id)[0]
        count = int(counts["rows"])
        if count != int(counts["unique_ids"]):
            raise ValueError(f"Conflicting rows for the same ride ID in {month}")
        if not count or previous and count < int(previous["row_count"]):
            raise ValueError(f"Missing or incomplete replacement for {month}: {count} trips")
        publish(ch, "trips", partition, batch_id, object_key, etag, count)
        record_publication(cursor, "trips", partition, batch_id, object_key, etag, count)
        logging.info("Published %s: %s (%d distinct trips)", month, dict(counters), count)


def unique_keys(rows, index):
    if len({row[index] for row in rows}) != len(rows):
        raise ValueError("Duplicate ID in GBFS snapshot")


def write_gbfs(connection, ch, feed, batch, entries, observed):
    if feed == "station_information":
        rows = [profile_values(row, observed) for row in entries]
        unique_keys(rows, 0)
        transfer_gbfs(connection, ch, "station_profiles_data",
                  "batch_id, gbfs_id, observed_at, station_code, region_code, name, latitude, longitude, capacity",
                  ((batch, *row) for row in rows))
    elif feed == "station_status":
        rows = [status_values(row, observed) for row in entries]
        unique_keys(rows, 0)
        availability = []
        mismatches = 0
        for station, status in zip(entries, rows, strict=True):
            if status[5] is not None and status[5] > status[3]:
                raise ValueError("GBFS electric bicycle count exceeds total")
            types = station.get("vehicle_types_available", [])
            typed = [(required_text(row["vehicle_type_id"]), nonnegative(row["count"])) for row in types]
            unique_keys(typed, 0)
            if typed and sum(count for _, count in typed) != status[3]:
                mismatches += 1
            availability.extend((batch, status[0], observed, vehicle_id, count)
                                for vehicle_id, count in typed)
        if mismatches:
            logging.warning("GBFS %s: per-type counts differ from the reported total at %d stations",
                            observed, mismatches)
        transfer_gbfs(connection, ch, "station_status_data",
                  "batch_id, gbfs_id, observed_at, last_reported, bikes_available, docks_available, "
                  "ebikes_available, bikes_disabled, docks_disabled, is_installed, is_renting, is_returning",
                  ((batch, *row) for row in rows))
        transfer_gbfs(connection, ch, "station_vehicle_availability_data",
                  "batch_id, gbfs_id, observed_at, vehicle_type_id, available_count", availability)
    elif feed == "system_regions":
        rows = [(required_text(row["region_id"]), required_text(row["name"])) for row in entries]
        unique_keys(rows, 0)
        transfer_gbfs(connection, ch, "regions_data", "batch_id, region_code, name, observed_at",
                  ((batch, *row, observed) for row in rows))
    elif feed == "vehicle_types":
        rows = [(required_text(row["vehicle_type_id"]), required_text(row["form_factor"]),
                 required_text(row["propulsion_type"]), row.get("max_range_meters")) for row in entries]
        unique_keys(rows, 0)
        transfer_gbfs(connection, ch, "gbfs_vehicle_types_data", "batch_id, vehicle_type_id, form_factor, propulsion_type, "
                  "max_range_meters, observed_at", ((batch, *row, observed) for row in rows))
    else:
        raise ValueError(f"Unsupported GBFS feed: {feed}")


GBFS_COLLECTIONS = {
    "system_regions": "regions", "vehicle_types": "vehicle_types",
    "station_information": "stations", "station_status": "stations",
}


def ingest_gbfs(connection, ch, client, bucket, feed, key):
    with connection.transaction(), connection.cursor() as cursor:
        lock_publication(cursor, feed, key)
        etag = client.head_object(Bucket=bucket, Key=key)["ETag"]
        previous = published_batch(ch, feed, key)
        if previous and previous["etag"] == etag:
            record_publication(cursor, feed, key, previous["batch_id"], key, etag, int(previous["row_count"]))
            return
        response = client.get_object(Bucket=bucket, Key=key, IfMatch=etag)
        with response["Body"] as body:
            entries = json.load(body)["data"][GBFS_COLLECTIONS[feed]]
        observed = datetime.fromisoformat(response["Metadata"]["ingested_at"])
        if not entries or observed.tzinfo is None:
            raise ValueError(f"Invalid GBFS object: {key}")
        batch_id = str(uuid4())
        write_gbfs(connection, ch, feed, batch_id, entries, observed)
        publish(ch, feed, key, batch_id, key, etag, len(entries))
        record_publication(cursor, feed, key, batch_id, key, etag, len(entries))
        logging.info("Published %s: %d rows", key, len(entries))


def minio_client():
    from airflow.providers.amazon.aws.hooks.s3 import S3Hook

    return S3Hook(aws_conn_id="minio").get_conn()


def postgres_connection():
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    return PostgresHook(postgres_conn_id="source_postgres").get_conn()


def publish_gbfs_keys(keys):
    client = minio_client()
    bucket = os.environ["MINIO_BUCKET"]
    with closing(postgres_connection()) as connection, closing(ClickHouse()) as ch:
        for feed, key in keys:
            ingest_gbfs(connection, ch, client, bucket, feed, key)


@dag(schedule=None, start_date=datetime(2025, 1, 1, tzinfo=timezone.utc), catchup=False,
     max_active_runs=1, params={"month": Param(None, type=["null", "string"],
                                               pattern=r"^\d{4}-(0[1-9]|1[0-2])$")},
     tags=["citibike", "analytics", "clickhouse"])
def citibike_analytics():
    @task
    def load_trips():
        client = minio_client()
        bucket = os.environ["MINIO_BUCKET"]
        month, key = trip_archive(client, bucket, get_current_context()["params"]["month"])
        with closing(postgres_connection()) as connection, closing(ClickHouse()) as ch:
            ingest_month(connection, ch, client, bucket, month, key)

    @task
    def load_gbfs():
        client = minio_client()
        bucket = os.environ["MINIO_BUCKET"]
        keys = [(feed, item["Key"]) for feed in GBFS_COLLECTIONS
                for item in objects(client, bucket, f"raw/gbfs/{feed}/") if item["Key"].endswith(".json")]
        publish_gbfs_keys(keys)

    load_trips()
    load_gbfs()


citibike_analytics()


