"""Clean committed PostgreSQL staging batches and publish them to ClickHouse."""

import json
import logging
import os
import re
from collections import Counter
from contextlib import closing
from datetime import date, datetime, timezone
from itertools import batched
from uuid import uuid4

from airflow.sdk import Param, dag, get_current_context, task

from psycopg import sql
from psycopg.rows import dict_row

from citibike_staging import (
    GBFS_COLLECTIONS, lock_batch, stage_gbfs, stage_month,
)

CSV_RIDER_CATEGORIES = ("member", "casual")
CSV_RIDE_TYPES = ("classic_bike", "electric_bike", "docked_bike")


def objects(client, bucket, prefix):
    paginator = client.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        yield from page.get("Contents", [])


def trip_archive(client, bucket, month):
    prefix = "raw/trips/"
    if month:
        year, month_number = month.split("-")
        prefix += f"year={year}/month={month_number}/"
    latest = None
    for obj in objects(client, bucket, prefix):
        key = obj["Key"]
        match = re.fullmatch(
            r"raw/trips/year=(\d{4})/month=(0[1-9]|1[0-2])/(?:revision=[^/]+/)?(\d{6})-citibike-tripdata\.zip",
            key,
        )
        if match and match[1] + match[2] == match[3]:
            archive = (f"{match[1]}-{match[2]}", obj["LastModified"], key)
            if latest is None or archive > latest:
                latest = archive

    if latest is None:
        raise ValueError(f"No Citi Bike ZIP in MinIO for {month}. Collect the RAW month first.")
    selected_month, _, key = latest
    return selected_month, key


def gbfs_period(start, end):
    if start is None and end is None:
        return None
    if start is None or end is None:
        raise ValueError("Set both gbfs_date_from and gbfs_date_to")
    first, last = date.fromisoformat(start), date.fromisoformat(end)
    if first > last:
        raise ValueError("gbfs_date_from must be on or before gbfs_date_to")
    return first, last


def gbfs_object_keys(client, bucket, feed, period):
    prefix = f"raw/gbfs/{feed}/"
    for item in objects(client, bucket, prefix):
        key = item["Key"]
        if not key.endswith(".json"):
            continue
        if period is None:
            yield key
            continue

        match = re.fullmatch(r"(?:version=[^/]+/)?date=(\d{4}-\d{2}-\d{2})/[^/]+\.json",
                             key.removeprefix(prefix))
        if match:
            try:
                day = date.fromisoformat(match[1])
            except ValueError:
                continue
            if period[0] <= day <= period[1]:
                yield key


def clean_text(value):
    if value is None:
        return None
    return value.strip() or None


def coordinates(lat, lon):
    try:
        lat, lon = float(lat), float(lon)
    except (TypeError, ValueError):
        return None, None
    if not (-90 <= lat <= 90 and -180 <= lon <= 180):
        return None, None
    return lat, lon


def trip_rows(entries, counters):
    for row in entries:
        counters["seen"] += 1
        try:
            if row["malformed"]:
                raise ValueError("Malformed CSV row")
            ride_id = clean_text(row["ride_id"])
            ride_type = clean_text(row["rideable_type"])
            category = clean_text(row["member_casual"])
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
            start_coords = coordinates(row.get("start_lat"), row.get("start_lng"))
            end_coords = coordinates(row.get("end_lat"), row.get("end_lng"))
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
    if value is not None and value < 0:
        raise ValueError("Invalid GBFS count")
    return value


def profile_values(row, observed):
    station_id = required_text(row["station_id"])
    lat, lon = coordinates(row["lat"], row["lon"])
    if lat is None:
        raise ValueError(f"Invalid GBFS coordinates for station {station_id}")
    return (
        station_id, observed, clean_text(row.get("short_name")),
        clean_text(row.get("region_id")), required_text(row["name"]),
        lat, lon, nonnegative(row.get("capacity")),
    )


def status_values(row, observed):
    last_reported = nonnegative(row.get("last_reported"))
    bikes_available = nonnegative(row["num_bikes_available"])
    ebikes_available = nonnegative(row.get("num_ebikes_available"))
    if ebikes_available is not None and ebikes_available > bikes_available:
        raise ValueError("GBFS electric bicycle count exceeds total")
    return (
        required_text(row["station_id"]), observed,
        datetime.fromtimestamp(last_reported, timezone.utc) if last_reported else None,
        bikes_available, nonnegative(row["num_docks_available"]),
        ebikes_available, nonnegative(row.get("num_bikes_disabled")),
        nonnegative(row.get("num_docks_disabled")), bool(row["is_installed"]),
        bool(row["is_renting"]), bool(row["is_returning"]),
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
    rows = ch.rows("""
        SELECT row_count, staging_batch_id
        FROM publications FINAL
        WHERE feed = {feed:String} AND publication_key = {key:String}
    """, feed=feed, key=publication_key)
    return rows[0] if rows else None


def build_station_flow(ch, partition, batch_id):
    ch.query("""
        INSERT INTO station_flow_15m
            (source_month, batch_id, station_code, slot, departures, arrivals)
        SELECT {month:Date}, {batch:UUID}, assumeNotNull(endpoint.1) AS station_code,
               toStartOfFifteenMinutes(endpoint.2) AS slot,
               countIf(endpoint.3) AS departures, countIf(NOT endpoint.3) AS arrivals
        FROM (
            SELECT start_station_code, started_at, end_station_code, ended_at
            FROM trips_data FINAL
            WHERE source_month = {month:Date} AND batch_id = {batch:UUID}
        )
        ARRAY JOIN [(start_station_code, started_at, true), (end_station_code, ended_at, false)] AS endpoint
        WHERE endpoint.1 IS NOT NULL
        GROUP BY station_code, slot
    """, month=partition, batch=batch_id)


def publish_trips(connection, ch, partition, batch_id, stage_id, staged_count, previous):
    counters = Counter()
    with connection.cursor("export_trips", row_factory=dict_row) as rows:
        rows.itersize = 10000
        rows.execute("SELECT * FROM staging.citibike_trips WHERE batch_id = %s", (stage_id,))
        ch.insert("trips_data", TRIPS_COLUMNS,
                  ((partition, batch_id, *row) for row in trip_rows(rows, counters)))
    if counters["seen"] != staged_count:
        raise ValueError(f"Incomplete staging batch {stage_id}")
    counts = ch.rows("""
        SELECT count() AS rows, uniqExact(ride_id) AS unique_ids FROM trips_data FINAL
        WHERE source_month = {month:Date} AND batch_id = {batch:UUID}
    """, month=partition, batch=batch_id)[0]
    count = int(counts["rows"])
    if count != int(counts["unique_ids"]):
        raise ValueError(f"Conflicting rows for the same ride ID in {partition}")
    if not count or previous and count < int(previous["row_count"]):
        raise ValueError(f"Missing or incomplete replacement for {partition}: {count} trips")
    build_station_flow(ch, partition, batch_id)
    logging.info("Prepared trips from staging batch %d: %s (%d distinct trips)", stage_id, counters, count)
    return count


def unique_keys(rows):
    if len({row[0] for row in rows}) != len(rows):
        raise ValueError("Duplicate ID in GBFS snapshot")


def write_gbfs(ch, feed, batch, entries, observed):
    if feed == "station_information":
        rows = [profile_values(row, observed) for row in entries]
        unique_keys(rows)
        ch.insert("station_profiles_data",
                  "batch_id, gbfs_id, observed_at, station_code, region_code, name, latitude, longitude, capacity",
                  ((batch, *row) for row in rows))
    elif feed == "station_status":
        rows = [status_values(row, observed) for row in entries]
        unique_keys(rows)
        ch.insert("station_status_data",
                  "batch_id, gbfs_id, observed_at, last_reported, bikes_available, docks_available, "
                  "ebikes_available, bikes_disabled, docks_disabled, is_installed, is_renting, is_returning",
                  ((batch, *row) for row in rows))
    elif feed == "system_regions":
        rows = [(required_text(row["region_id"]), required_text(row["name"])) for row in entries]
        unique_keys(rows)
        ch.insert("regions_data", "batch_id, region_code, name, observed_at",
                  ((batch, *row, observed) for row in rows))
    elif feed == "vehicle_types":
        rows = [(required_text(row["vehicle_type_id"]), required_text(row["form_factor"]),
                 required_text(row["propulsion_type"]), row.get("max_range_meters")) for row in entries]
        unique_keys(rows)
        ch.insert("gbfs_vehicle_types_data", "batch_id, vehicle_type_id, form_factor, propulsion_type, "
                  "max_range_meters, observed_at", ((batch, *row, observed) for row in rows))
    else:
        raise ValueError(f"Unsupported GBFS feed: {feed}")


def publish_staged_batch(connection, ch, stage_id):
    with connection.transaction(), connection.cursor() as cursor:
        cursor.execute("""
            SELECT feed, publication_key, object_key, observed_at, row_count
            FROM staging.batches WHERE batch_id = %s
        """, (stage_id,))
        batch = cursor.fetchone()
        if batch is None:
            raise ValueError(f"Staging batch {stage_id} does not exist")
        feed, key, object_key, observed, staged_count = batch
        lock_batch(cursor, feed, key)
        previous = published_batch(ch, feed, key)
        if previous:
            published_stage_id = int(previous["staging_batch_id"])
            if published_stage_id > stage_id:
                logging.info("Staging batch %d superseded by published batch %d", stage_id, published_stage_id)
                return
            if published_stage_id == stage_id:
                return

        # A failed write may leave invisible rows in ClickHouse. Each new attempt gets its own ID.
        batch_id = str(uuid4())
        if feed == "trips":
            count = publish_trips(connection, ch, key, batch_id, stage_id, staged_count, previous)
        else:
            table = sql.Identifier(f"gbfs_{feed}")
            with connection.cursor(row_factory=dict_row) as rows:
                rows.execute(sql.SQL("SELECT * FROM staging.{} WHERE batch_id = %s").format(table), (stage_id,))
                entries = rows.fetchall()
            if len(entries) != staged_count:
                raise ValueError(f"Incomplete staging batch {stage_id}")

            write_gbfs(ch, feed, batch_id, entries, observed)
            count = len(entries)

        ch.insert("publications", "feed, publication_key, batch_id, object_key, row_count, staging_batch_id",
                  [(feed, key, batch_id, object_key, count, stage_id)])
        logging.info("Published %s from staging batch %d: %d rows", key, stage_id, count)


def minio_client():
    from airflow.providers.amazon.aws.hooks.s3 import S3Hook

    return S3Hook(aws_conn_id="minio").get_conn()


def postgres_connection():
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    return PostgresHook(postgres_conn_id="source_postgres").get_conn()


def publish_staged_batches(batch_ids):
    with closing(postgres_connection()) as connection, closing(ClickHouse()) as ch:
        for batch_id in batch_ids:
            publish_staged_batch(connection, ch, batch_id)


@dag(schedule=None, start_date=datetime(2025, 1, 1, tzinfo=timezone.utc), catchup=False,
     max_active_runs=1,
     params={
         "month": Param(None, type=["null", "string"], pattern=r"^\d{4}-(0[1-9]|1[0-2])$"),
         "gbfs_date_from": Param(None, type=["null", "string"], format="date",
                                 description="First GBFS snapshot date in UTC, inclusive."),
         "gbfs_date_to": Param(None, type=["null", "string"], format="date",
                               description="Last GBFS snapshot date in UTC, inclusive."),
     },
     tags=["citibike", "analytics", "clickhouse"])
def citibike_analytics():
    @task
    def load_trips():
        bucket = os.environ["MINIO_BUCKET"]
        with closing(minio_client()) as client, closing(postgres_connection()) as connection:
            month, key = trip_archive(client, bucket, get_current_context()["params"]["month"])
            batch_id = stage_month(connection, client, bucket, month, key)
        publish_staged_batches([batch_id])

    @task
    def load_gbfs():
        params = get_current_context()["params"]
        period = gbfs_period(params["gbfs_date_from"], params["gbfs_date_to"])
        bucket = os.environ["MINIO_BUCKET"]
        with closing(minio_client()) as client, closing(postgres_connection()) as connection, closing(ClickHouse()) as ch:
            for feed in GBFS_COLLECTIONS:
                for key in gbfs_object_keys(client, bucket, feed, period):
                    batch_id = stage_gbfs(connection, client, bucket, feed, key)
                    publish_staged_batch(connection, ch, batch_id)

    load_trips()
    load_gbfs()


citibike_analytics()


