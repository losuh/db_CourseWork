"""Load Citi Bike source objects into durable PostgreSQL staging batches."""

import csv
import io
import json
import logging
import tempfile
import zipfile
from contextlib import closing
from datetime import datetime
from pathlib import PurePosixPath
from shutil import copyfileobj

from psycopg import sql

TRIP_FIELDS = (
    "ride_id", "rideable_type", "member_casual", "started_at", "ended_at",
    "start_station_id", "end_station_id",
)
CSV_FIELDS = TRIP_FIELDS + (
    "start_station_name", "end_station_name", "start_lat", "start_lng", "end_lat", "end_lng",
)
GBFS_COLLECTIONS = {
    "station_information": "stations",
    "station_status": "stations",
    "system_regions": "regions",
    "vehicle_types": "vehicle_types",
}

GBFS_FIELDS = {
    "station_information": (
        "station_id", "name", "short_name", "lat", "lon", "region_id", "capacity", "is_charging",
        "rental_uri_android", "rental_uri_ios", "rental_uri_web",
    ),
    "station_status": (
        "station_id", "last_reported", "num_bikes_available", "num_docks_available",
        "num_ebikes_available", "num_bikes_disabled", "num_docks_disabled",
        "num_scooters_available", "num_scooters_unavailable", "is_installed", "is_renting", "is_returning",
    ),
    "system_regions": ("region_id", "name"),
    "vehicle_types": ("vehicle_type_id", "form_factor", "propulsion_type", "max_range_meters"),
}


def lock_batch(cursor, feed, publication_key):
    cursor.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))",
                   (f"{feed}:{publication_key}",))


def existing_batch(cursor, feed, key, etag):
    cursor.execute("""
        SELECT batch_id FROM staging.batches WHERE feed = %s AND object_key = %s AND etag = %s
    """, (feed, key, etag))
    row = cursor.fetchone()
    return row[0] if row else None


def start_batch(cursor, feed, publication_key, key, etag, observed=None, last_updated=None, ttl=None, version=None):
    cursor.execute("""
        INSERT INTO staging.batches
            (feed, publication_key, object_key, etag, observed_at, last_updated, ttl, version, row_count)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, 0)
        RETURNING batch_id
    """, (feed, publication_key, key, etag, observed, last_updated, ttl, version))
    return cursor.fetchone()[0]


def finish_batch(cursor, batch_id, count):
    if not count:
        raise ValueError(f"No source rows in staging batch {batch_id}")
    cursor.execute("UPDATE staging.batches SET row_count = %s WHERE batch_id = %s",
                   (count, batch_id))
    logging.info("Staged batch %d: %d source rows", batch_id, count)


def copy_into(cursor, table, columns):
    return cursor.copy(sql.SQL("COPY staging.{} ({}) FROM STDIN").format(
        sql.Identifier(table), sql.SQL(", ").join(map(sql.Identifier, columns))
    ))


def copy_archive(cursor, stream, batch_id):
    count = 0
    with zipfile.ZipFile(stream) as archive:
        files = [info for info in archive.infolist() if not info.is_dir()
                 and info.filename.lower().endswith(".csv")
                 and "__MACOSX" not in PurePosixPath(info.filename).parts]
        if not files:
            raise ValueError("Archive contains no trip CSV")
        columns = ("batch_id", "csv_name", "row_number", *CSV_FIELDS, "malformed")
        with copy_into(cursor, "citibike_trips", columns) as copy:
            for info in files:
                with archive.open(info) as raw:
                    reader = csv.reader(io.TextIOWrapper(raw, encoding="utf-8-sig", newline=""),
                                        strict=True)
                    header = next(reader, [])
                    if (not set(TRIP_FIELDS).issubset(header)
                            or len(header) != len(set(header)) or not set(header).issubset(CSV_FIELDS)):
                        raise ValueError(f"Unsupported Citi Bike CSV headers in {info.filename}")
                    positions = {name: index for index, name in enumerate(header)}
                    columns_in_file = [positions.get(name) for name in CSV_FIELDS]
                    for row_number, fields in enumerate(reader, 1):
                        if not fields:
                            continue
                        malformed = len(fields) != len(header)
                        values = []
                        for index in columns_in_file:
                            value = fields[index] if index is not None and index < len(fields) else None
                            if value is not None and "\x00" in value:
                                malformed = True
                                value = None
                            values.append(value)
                        copy.write_row((batch_id, info.filename, row_number, *values, malformed))
                        count += 1
    return count


def stage_month(connection, client, bucket, month, key, expected_source_etag=None):
    publication_key = f"{month}-01"
    with connection.transaction(), connection.cursor() as cursor:
        lock_batch(cursor, "trips", publication_key)
        head = client.head_object(Bucket=bucket, Key=key)
        etag = head["ETag"]
        if expected_source_etag is not None and head["Metadata"].get("source_etag") != expected_source_etag:
            raise ValueError(f"Unexpected source ZIP revision in MinIO: {key}")
        batch_id = existing_batch(cursor, "trips", key, etag)
        if batch_id is not None:
            return batch_id

        batch_id = start_batch(cursor, "trips", publication_key, key, etag)
        response = client.get_object(Bucket=bucket, Key=key, IfMatch=etag)
        with closing(response["Body"]) as body, tempfile.TemporaryFile() as raw:
            copyfileobj(body, raw, 1024 * 1024)
            if raw.tell() != head["ContentLength"]:
                raise ValueError(f"Incomplete ZIP in MinIO: {key}")
            raw.seek(0)
            count = copy_archive(cursor, raw, batch_id)
        finish_batch(cursor, batch_id, count)
        return batch_id


def gbfs_fields(feed, entry):
    if feed == "station_information":
        uris = entry.get("rental_uris") or {}
        entry = {**entry, **{f"rental_uri_{platform}": uris.get(platform)
                             for platform in ("android", "ios", "web")}}
    elif feed == "station_status":
        entry = {**entry, **{key: int(entry[key]) if isinstance(entry.get(key), bool) else entry.get(key)
                             for key in ("is_installed", "is_renting", "is_returning")}}
    return (entry.get(field) for field in GBFS_FIELDS[feed])


def stage_gbfs(connection, client, bucket, feed, key):
    collection = GBFS_COLLECTIONS[feed]
    with connection.transaction(), connection.cursor() as cursor:
        lock_batch(cursor, feed, key)
        etag = client.head_object(Bucket=bucket, Key=key)["ETag"]
        batch_id = existing_batch(cursor, feed, key, etag)
        if batch_id is not None:
            return batch_id

        response = client.get_object(Bucket=bucket, Key=key, IfMatch=etag)
        with closing(response["Body"]) as body:
            snapshot = json.load(body)
        entries = snapshot["data"][collection]
        observed = datetime.fromisoformat(response["Metadata"]["ingested_at"])
        if not isinstance(entries, list) or not entries or observed.tzinfo is None:
            raise ValueError(f"Invalid GBFS object: {key}")
        last_updated = snapshot.get("last_updated", response["Metadata"].get("source_last_updated"))
        batch_id = start_batch(cursor, feed, key, key, etag, observed, last_updated,
                               snapshot.get("ttl"), snapshot.get("version"))
        columns = ("batch_id", "row_number", *GBFS_FIELDS[feed])
        with copy_into(cursor, f"gbfs_{feed}", columns) as copy:
            for row_number, entry in enumerate(entries, 1):
                copy.write_row((batch_id, row_number, *gbfs_fields(feed, entry)))
        finish_batch(cursor, batch_id, len(entries))
        return batch_id
