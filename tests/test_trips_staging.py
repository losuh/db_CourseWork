"""Exercise the trip loader with the Airflow loader role in a disposable database."""

import csv
import io
import json
import os
import sys
import unittest
from pathlib import Path
from zipfile import ZipFile

import psycopg

sys.path.insert(0, str(Path("/opt/airflow/dags") if Path("/opt/airflow/dags").is_dir()
                       else Path(__file__).resolve().parents[1] / "dags"))
from citibike_staging import stage_month

MONTH = "2024-01"
HEADER = ("ride_id", "rideable_type", "started_at", "ended_at", "start_station_name",
          "start_station_id", "end_station_name", "end_station_id", "member_casual")


def trip(ride_id, *, start="A.01", end="B", ended="2024-01-02 09:10:30.123", bike="classic_bike"):
    return (ride_id, bike, "2024-01-02 09:00:00", ended,
            "First, Station", start, "Second Station", end, "member")


def archive(*parts):
    buffer = io.BytesIO()
    with ZipFile(buffer, "w") as fixture:
        for name, rows in parts:
            data = io.StringIO(newline="")
            csv.writer(data).writerows(rows)
            fixture.writestr(name, data.getvalue().encode("utf-8-sig"))
    return buffer


class ArchiveSource:
    def __init__(self, stream, etag):
        self.data = stream.getvalue()
        self.etag = etag
        self.downloads = 0

    def head_object(self, **kwargs):
        return {"ETag": self.etag, "ContentLength": len(self.data)}

    def get_object(self, **kwargs):
        assert kwargs["IfMatch"] == self.etag
        self.downloads += 1
        return {"Body": io.BytesIO(self.data)}


class TripsPostgresTest(unittest.TestCase):
    def setUp(self):
        test_db = os.environ.get("ANALYTICS_TEST_DB", "")
        self.assertTrue(test_db.startswith("citibike_test_"))
        config = json.loads(os.environ["AIRFLOW_CONN_SOURCE_POSTGRES"])
        self.connection = psycopg.connect(
            host=config["host"], port=config["port"], dbname=test_db,
            user=config["login"], password=config["password"],
        )
        self.addCleanup(self.connection.close)

    def test_two_parts_and_replay(self):
        first = [HEADER, trip("a", start=" 001 "), trip("a", start=" 001 "),
                 trip("a", bike="electric_bike"), trip("bad\x00"), trip("")]
        second = [HEADER, trip("b", start=""), trip("c", end=""), ("short",)]
        fixture = archive(("01.csv", first), ("nested/02.CSV", second))
        source = ArchiveSource(fixture, "fixture")
        batch = stage_month(self.connection, source, "fixture", MONTH, "fixture/trips")
        self.assertEqual(stage_month(self.connection, source, "fixture", MONTH, "fixture/trips"), batch)
        self.assertEqual(source.downloads, 1)

        with self.connection.cursor() as cursor:
            cursor.execute("""
                SELECT csv_name, row_number, start_station_id, rideable_type, ride_id, malformed
                FROM staging.citibike_trips WHERE batch_id = %s
                ORDER BY csv_name, row_number
            """, (batch,))
            rows = cursor.fetchall()
            self.assertEqual(len(rows), 8)
            self.assertEqual(rows[0][:2], ("01.csv", 1))
            self.assertEqual(rows[0][2:], (" 001 ", "classic_bike", "a", False))
            self.assertEqual(rows[0][2:], rows[1][2:])
            self.assertEqual(rows[2][3], "electric_bike")
            self.assertEqual(rows[3][4:], (None, True))
            self.assertEqual(rows[-1], ("nested/02.CSV", 3, None, None, "short", True))

    def test_later_part_failure_rolls_back_first_part(self):
        month = "2024-02"
        key = "fixture/rollback"
        first = ("a.csv", [HEADER, trip("rollback"), trip("")])
        broken = ArchiveSource(archive(first, ("b.csv", [("unsupported",)])), "broken")
        with self.assertRaisesRegex(ValueError, "headers in b.csv"):
            stage_month(self.connection, broken, "fixture", month, key)
        with self.connection.transaction(), self.connection.cursor() as cursor:
            cursor.execute("SELECT count(*) FROM staging.batches WHERE object_key = %s", (key,))
            self.assertEqual(cursor.fetchone(), (0,))

        repaired = ArchiveSource(archive(first, ("b.csv", [HEADER, trip("repaired")])), "repaired")
        batch = stage_month(self.connection, repaired, "fixture", month, key)
        self.assertEqual(self.connection.execute(
            "SELECT count(*) FROM staging.citibike_trips WHERE batch_id = %s", (batch,)
        ).fetchone(), (3,))


if __name__ == "__main__":
    unittest.main(verbosity=2)
