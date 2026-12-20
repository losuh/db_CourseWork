"""Tests for archive parsing and publication to a disposable ClickHouse schema."""

import io
import json
import os
import sys
import unittest
import zipfile
from collections import Counter
from contextlib import closing
from pathlib import Path
from uuid import uuid4

sys.path.insert(0, str(Path("/opt/airflow/dags") if Path("/opt/airflow/dags").is_dir()
                       else Path(__file__).resolve().parents[1] / "dags"))
from citibike_analytics import ClickHouse, TRIP_FIELDS, ingest_gbfs, ingest_month, postgres_connection


def archive(ride_types):
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as fixture:
        rows = [",".join(TRIP_FIELDS)]
        for ride_id, kind in ride_types:
            rows.append(f"{ride_id},{kind},member,2026-11-02 09:00:00,"
                        "2026-11-02 09:10:00,A,B,40,-73,41,-74")
        fixture.writestr("trips.csv", "\n".join(rows))
    return buffer.getvalue()


class FixtureSource:
    def __init__(self, rows, etag):
        self.etag = etag
        self.contents = archive(rows)

    def head_object(self, **kwargs):
        return {"ETag": self.etag}

    def download_fileobj(self, bucket, key, stream):
        stream.write(self.contents)


class FixtureGbfs:
    def head_object(self, **kwargs):
        return {"ETag": "gbfs-v1"}

    def get_object(self, **kwargs):
        body = {"data": {"stations": [{
            "station_id": "test-station", "is_installed": 1, "is_renting": 1, "is_returning": 1,
            "num_bikes_available": 4, "num_docks_available": 3,
            "vehicle_types_available": [{"vehicle_type_id": "1", "count": 3},
                                        {"vehicle_type_id": "2", "count": 0}],
        }]}}
        return {"Body": io.BytesIO(json.dumps(body).encode()),
                "Metadata": {"ingested_at": "2026-11-02T09:00:00+00:00"}}


class AnalyticsTest(unittest.TestCase):
    def setUp(self):
        import psycopg

        postgres_db = os.environ.get("ANALYTICS_TEST_DB", "")
        clickhouse_db = os.environ.get("ANALYTICS_TEST_CLICKHOUSE_DB", "")
        self.assertTrue(postgres_db.startswith("citibike_test_"))
        self.assertTrue(clickhouse_db.startswith("analytics_test_"))
        with closing(postgres_connection()) as source:
            params = source.info.get_parameters()
        params["dbname"] = postgres_db
        params["password"] = json.loads(os.environ["AIRFLOW_CONN_SOURCE_POSTGRES"])["password"]
        self.conn = psycopg.connect(**params, autocommit=True)
        self.target = ClickHouse()
        self.target.database = clickhouse_db
        self.addCleanup(self.conn.close)
        self.addCleanup(self.target.close)

    def test_month_publication_and_rejected_replacement(self):
        month = "2026-11"
        object_key = f"fixture/{uuid4()}"
        rows = [("a", "classic_bike"), ("a", "classic_bike"), ("b", "electric_bike")]
        def ingest(rows, version):
            ingest_month(self.conn, self.target, FixtureSource(rows, version), "fixture", month, object_key)

        ingest(rows, "v1")
        ingest(rows, "v1")
        with self.assertRaisesRegex(RuntimeError, "Unapproved CSV codes"):
            ingest([("c", "unknown")], "v2")
        with self.assertRaisesRegex(ValueError, "Conflicting rows"):
            ingest([("d", "classic_bike"), ("d", "electric_bike")], "v3")
        with self.assertRaisesRegex(ValueError, "incomplete replacement"):
            ingest([("a", "classic_bike")], "v4")
        bikes = Counter(row["ride_type"] for row in self.target.rows("SELECT ride_type FROM trips"))
        self.assertEqual(bikes, {"classic_bike": 1, "electric_bike": 1})
        self.assertEqual(self.conn.execute("""
            SELECT etag, row_count FROM analytics.ingest_files WHERE feed = 'trips'
        """).fetchone(), ("v1", 2))

    def test_gbfs_preserves_reported_total_and_per_type_balance(self):
        source = FixtureGbfs()
        for _ in range(2):
            ingest_gbfs(self.conn, self.target, source, "fixture", "station_status", "fixture/status")
        self.assertEqual(self.target.rows("SELECT bikes_available FROM station_status"), [{"bikes_available": 4}])
        self.assertEqual(self.target.rows("""
            SELECT vehicle_type_id, available_count FROM station_vehicle_availability ORDER BY vehicle_type_id
        """), [{"vehicle_type_id": "1", "available_count": 3}, {"vehicle_type_id": "2", "available_count": 0}])


if __name__ == "__main__":
    unittest.main(verbosity=2)
