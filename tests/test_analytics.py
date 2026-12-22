"""Tests for archive parsing and publication to a disposable ClickHouse schema."""

import io
import json
import os
import re
import sys
import unittest
import zipfile
from collections import Counter
from contextlib import closing
from pathlib import Path
from unittest.mock import patch
from uuid import uuid4

from psycopg.errors import UniqueViolation

sys.path.insert(0, str(Path("/opt/airflow/dags") if Path("/opt/airflow/dags").is_dir()
                       else Path(__file__).resolve().parents[1] / "dags"))
from citibike_analytics import (
    ClickHouse, build_station_flow, gbfs_object_keys, gbfs_period, postgres_connection,
    publish_staged_batch, published_batch, trip_archive,
)
from citibike_staging import TRIP_FIELDS, stage_gbfs, stage_month


def archive(ride_types, *, started="2026-11-02 09:00:00", ended="2026-11-02 09:10:00",
            start_station="A", end_station="B"):
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as fixture:
        rows = [",".join((*TRIP_FIELDS, "start_lat", "start_lng", "end_lat", "end_lng"))]
        for ride_id, kind in ride_types:
            rows.append(f"{ride_id},{kind},member,{started},{ended},{start_station},{end_station},40,-73,41,-74")
        fixture.writestr("trips.csv", "\n".join(rows))
    return buffer.getvalue()


class FixtureSource:
    def __init__(self, rows, etag, **trip_fields):
        self.etag = etag
        self.contents = archive(rows, **trip_fields)

    def head_object(self, **kwargs):
        return {"ETag": self.etag, "ContentLength": len(self.contents)}

    def get_object(self, **kwargs):
        return {"Body": io.BytesIO(self.contents)}


class FixtureGbfs:
    def __init__(self, body=None):
        self.body = body
        self.downloads = 0

    def head_object(self, **kwargs):
        return {"ETag": "gbfs-v1"}

    def get_object(self, **kwargs):
        assert kwargs["IfMatch"] == "gbfs-v1"
        self.downloads += 1
        body = self.body or {"data": {"stations": [{
            "station_id": "test-station", "is_installed": 1, "is_renting": 1, "is_returning": 1,
            "num_bikes_available": 4, "num_docks_available": 3, "num_ebikes_available": 1,
        }]}}
        return {"Body": io.BytesIO(json.dumps(body).encode()),
                "Metadata": {"ingested_at": "2026-11-02T09:00:00+00:00"}}


class RecoverySelectionTest(unittest.TestCase):
    def test_selects_latest_month_and_revision(self):
        october = "raw/trips/year=2026/month=10/202610-citibike-tripdata.zip"
        november = "raw/trips/year=2026/month=11/202611-citibike-tripdata.zip"
        revision = november.replace("/202611-", "/revision=second/202611-")
        objects = [{"Key": key, "LastModified": modified}
                   for key, modified in ((october, 3), (revision, 2), (november, 1))]
        with patch("citibike_analytics.objects", side_effect=lambda _, __, prefix: (
            obj for obj in objects if obj["Key"].startswith(prefix)
        )):
            self.assertEqual(trip_archive(None, "fixture", None), ("2026-11", revision))
            self.assertEqual(trip_archive(None, "fixture", "2026-10"), ("2026-10", october))

    def test_selects_both_utc_dates_and_supports_both_key_layouts(self):
        prefix = "raw/gbfs/station_status/"
        keys = (
            "date=2026-12-19/23-45-00.json",
            "date=2026-12-20/00-00-00.json",
            "version=2.3/date=2026-12-21/23-45-00.json",
            "version=2.3/date=2026-12-22/00-00-00.json",
            "date=2026-12-20/notes.txt",
        )
        with patch("citibike_analytics.objects",
                   return_value=[{"Key": prefix + key} for key in keys]) as objects:
            period = gbfs_period("2026-12-20", "2026-12-21")
            self.assertEqual(list(gbfs_object_keys(None, "fixture", "station_status", period)),
                             [prefix + key for key in keys[1:3]])
            period = gbfs_period(None, None)
            self.assertEqual(list(gbfs_object_keys(None, "fixture", "station_status", period)),
                             [prefix + key for key in keys[:4]])
            objects.assert_called_with(None, "fixture", prefix)

    def test_rejects_partial_reversed_and_invalid_periods(self):
        for start, end in ((None, "2026-12-21"), ("2026-12-20", None),
                           ("2026-12-22", "2026-12-21"), ("2026-02-31", "2026-03-01")):
            with self.subTest(start=start, end=end), self.assertRaises(ValueError):
                gbfs_period(start, end)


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
            batch = stage_month(self.conn, FixtureSource(rows, version), "fixture", month, object_key)
            publish_staged_batch(self.conn, self.target, batch)
            return batch

        first = ingest(rows, "v1")
        self.assertEqual(ingest(rows, "v1"), first)
        flow_query = ("SELECT station_code, departures, arrivals FROM station_flow_15m_published ORDER BY station_code")
        initial_flow = [{"station_code": "A", "departures": 2, "arrivals": 0},
                        {"station_code": "B", "departures": 0, "arrivals": 2}]
        self.assertEqual(self.target.rows(flow_query), initial_flow)
        self.assertEqual(self.conn.execute(
            "SELECT count(*) FROM staging.citibike_trips WHERE batch_id = %s", (first,)
        ).fetchone(), (3,))
        with self.assertRaisesRegex(RuntimeError, "Unapproved CSV codes"):
            ingest([("c", "unknown")], "v2")
        with self.assertRaisesRegex(ValueError, "Conflicting rows"):
            ingest([("d", "classic_bike"), ("d", "electric_bike")], "v3")
        with self.assertRaisesRegex(ValueError, "incomplete replacement"):
            ingest([("a", "classic_bike")], "v4")
        bikes = Counter(row["ride_type"] for row in self.target.rows("SELECT ride_type FROM trips"))
        self.assertEqual(bikes, {"classic_bike": 1, "electric_bike": 1})
        published = published_batch(self.target, "trips", month + "-01")
        self.assertEqual((int(published["row_count"]), int(published["staging_batch_id"])), (2, first))
        new_rows = [("a", "classic_bike"), ("b", "electric_bike"), ("c", "classic_bike")]

        def lose_flow_response(ch, partition, batch_id):
            build_station_flow(ch, partition, batch_id)
            raise RuntimeError("lost flow response")

        with patch("citibike_analytics.build_station_flow", side_effect=lose_flow_response):
            with self.assertRaisesRegex(RuntimeError, "lost flow response"):
                ingest(new_rows, "v5")
        self.assertEqual(self.target.rows(flow_query), initial_flow)

        revised = ingest(new_rows, "v5")
        self.assertEqual(ingest(new_rows, "v5"), revised)
        publish_staged_batch(self.conn, self.target, first)
        self.assertEqual(int(self.target.rows("SELECT count() AS total FROM trips")[0]["total"]), 3)
        published = published_batch(self.target, "trips", month + "-01")
        self.assertEqual(int(published["staging_batch_id"]), revised)
        self.assertEqual(self.target.rows(flow_query), [
            {"station_code": "A", "departures": 3, "arrivals": 0},
            {"station_code": "B", "departures": 0, "arrivals": 3},
        ])

    def test_trip_flow_uses_start_and_end_slots_and_skips_missing_codes(self):
        source = FixtureSource([("extra", "classic_bike")], "v1",
                               started="2026-10-02 09:07:00", ended="2026-10-02 09:23:00",
                               start_station="", end_station="X")
        batch = stage_month(self.conn, source, "fixture", "2026-10", "fixture/flow")
        publish_staged_batch(self.conn, self.target, batch)
        self.assertEqual(self.target.rows("""
            SELECT station_code, slot, departures, arrivals
            FROM station_flow_15m_published WHERE toDate(slot) = toDate('2026-10-02')
        """), [{"station_code": "X", "slot": "2026-10-02 09:15:00", "departures": 0, "arrivals": 1}])

    def test_gbfs_station_status_preserves_counts_and_reuses_publication(self):
        source = FixtureGbfs()
        batch = stage_gbfs(self.conn, source, "fixture", "station_status", "fixture/status")
        self.assertEqual(self.conn.execute("""
            SELECT num_bikes_available, num_docks_available, num_ebikes_available
            FROM staging.gbfs_station_status WHERE batch_id = %s
        """, (batch,)).fetchall(), [(4, 3, 1)])
        self.assertEqual(stage_gbfs(self.conn, source, "fixture", "station_status", "fixture/status"), batch)
        insert = self.target.insert

        def lose_publication_response(table, columns, rows):
            insert(table, columns, rows)
            if table == "publications":
                raise RuntimeError("lost publication response")

        with patch.object(self.target, "insert", side_effect=lose_publication_response):
            with self.assertRaisesRegex(RuntimeError, "lost publication response"):
                publish_staged_batch(self.conn, self.target, batch)
        for _ in range(2):
            publish_staged_batch(self.conn, self.target, batch)
        self.assertEqual(int(self.target.rows("SELECT count() AS total FROM station_status_data")[0]["total"]), 1)
        published = published_batch(self.target, "station_status", "fixture/status")
        self.assertEqual(int(published["staging_batch_id"]), batch)
        self.assertEqual(self.target.rows("""
            SELECT bikes_available, docks_available, ebikes_available FROM station_status
        """), [{"bikes_available": 4, "docks_available": 3, "ebikes_available": 1}])

    def test_gbfs_vehicle_types_catalog_is_published(self):
        source = FixtureGbfs({"data": {"vehicle_types": [
            {"vehicle_type_id": "type-1", "form_factor": "bicycle", "propulsion_type": "electric_assist",
             "max_range_meters": 40000},
        ]}})
        batch = stage_gbfs(self.conn, source, "fixture", "vehicle_types", "fixture/vehicle-types")
        self.assertEqual(self.conn.execute("""
            SELECT vehicle_type_id, form_factor, propulsion_type, max_range_meters
            FROM staging.gbfs_vehicle_types WHERE batch_id = %s
        """, (batch,)).fetchall(), [("type-1", "bicycle", "electric_assist", 40000)])
        publish_staged_batch(self.conn, self.target, batch)
        self.assertEqual(self.target.rows("""
            SELECT vehicle_type_id, form_factor, propulsion_type, max_range_meters FROM gbfs_vehicle_types
        """), [{"vehicle_type_id": "type-1", "form_factor": "bicycle", "propulsion_type": "electric_assist",
                 "max_range_meters": 40000}])

    def test_regions_have_source_columns_and_batch_metadata(self):
        regions = [("70", "JC District"), ("71", "NYC District"), ("158", "8D"), ("185", "Bronx"),
                   ("189", "IC HQ"), ("190", "testzone"), ("311", "Hoboken District")]
        source = FixtureGbfs({"data": {"regions": [{"region_id": code, "name": name} for code, name in regions]},
                              "last_updated": 1797928099, "ttl": 60, "version": "2.3"})
        key = f"fixture/regions/{uuid4()}"
        batch = stage_gbfs(self.conn, source, "fixture", "system_regions", key)
        self.assertEqual(stage_gbfs(self.conn, source, "fixture", "system_regions", key), batch)
        self.assertEqual(source.downloads, 1)
        self.assertEqual(self.conn.execute("""
            SELECT last_updated, ttl, version, row_count FROM staging.batches WHERE object_key = %s
        """, (key,)).fetchall(), [(1797928099, 60, "2.3", 7)])
        self.assertEqual(self.conn.execute("""
            SELECT region_id, name, pg_typeof(region_id)::text
            FROM staging.gbfs_system_regions WHERE batch_id = %s ORDER BY row_number
        """, (batch,)).fetchall(), [(code, name, "text") for code, name in regions])
        with self.assertRaises(UniqueViolation):
            self.conn.execute("INSERT INTO staging.gbfs_system_regions VALUES (%s, 1, 'other', 'Other')",
                              (batch,))
        publish_staged_batch(self.conn, self.target, batch)
        self.assertEqual(self.target.rows("SELECT count() AS n FROM regions")[0]["n"], 7)

    def test_invalid_station_coordinates_prevent_publication(self):
        source = FixtureGbfs({"data": {"stations": [
            {"station_id": "bad-lat", "name": "Bad station", "lat": 100, "lon": -74},
        ]}})
        key = f"fixture/station/{uuid4()}"
        batch = stage_gbfs(self.conn, source, "fixture", "station_information", key)
        with self.assertRaisesRegex(ValueError, "Invalid GBFS coordinates for station bad-lat"):
            publish_staged_batch(self.conn, self.target, batch)
        self.assertEqual(self.target.rows("""
            SELECT count() AS n FROM publications FINAL WHERE publication_key = {key:String}
        """, key=key)[0]["n"], 0)

    def test_station_forecast_counts_missing_quarters_as_zero(self):
        profile = FixtureGbfs({"data": {"stations": [
            {"station_id": "forecast-station", "short_name": "FC", "name": "Forecast station",
             "lat": 40.7, "lon": -74},
        ]}})
        status = FixtureGbfs({"data": {"stations": [
            {"station_id": "forecast-station", "num_bikes_available": 4, "num_docks_available": 3,
             "is_installed": 1, "is_renting": 1, "is_returning": 1, "last_reported": 1793610000},
        ]}})
        for feed, source in (("station_information", profile), ("station_status", status)):
            batch = stage_gbfs(self.conn, source, "fixture", feed, f"fixture/forecast/{feed}")
            publish_staged_batch(self.conn, self.target, batch)

        flow_batch = str(uuid4())
        month = "2026-09-01"
        self.target.insert("station_flow_15m", "source_month, batch_id, station_code, slot, departures, arrivals", [
            (month, flow_batch, "FC", "2026-09-21 04:00:00", 4, 0),
            (month, flow_batch, "FC", "2026-09-28 04:30:00", 0, 2),
        ])
        self.target.insert("publications", "feed, publication_key, batch_id, object_key, row_count, staging_batch_id",
                           [("trips", month, flow_batch, "fixture/forecast/flow", 6, 1000000)])
        ddl = self.target.rows("SHOW CREATE VIEW station_hour_forecast")[0]["statement"]
        start = re.search(r"\bAS\s+(?=WITH\b)", ddl).end()
        forecast = ddl[start:]
        forecast = forecast.replace("now()", "toDateTime('2026-11-02 09:00:00', 'UTC')")
        rows = self.target.rows(f"""
            SELECT sample_days, net, predicted_bikes, predicted_docks
            FROM ({forecast}) WHERE gbfs_id = 'forecast-station' ORDER BY step
        """)
        self.assertEqual([(int(row["sample_days"]), row["net"], row["predicted_bikes"], row["predicted_docks"])
                          for row in rows], [(2, -2, 2, 5), (2, 0, 2, 5), (2, 1, 3, 4), (2, 0, 3, 4)])


if __name__ == "__main__":
    unittest.main(verbosity=2)
