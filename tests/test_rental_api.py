"""Exercise the API over HTTP using the database role used at runtime."""

import json
import os
import subprocess
import sys
import time
import unittest
from decimal import Decimal
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

import psycopg

BASE = "http://127.0.0.1:8083"


def request(method, path, body=None):
    data = json.dumps(body).encode() if body is not None else None
    req = Request(BASE + path, method=method, data=data, headers={"Content-Type": "application/json"})
    try:
        response = urlopen(req, timeout=10)
    except HTTPError as error:
        response = error
    with response:
        payload = response.read()
        return response.status, json.loads(payload) if payload else None


class RentalApiTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        if not os.environ.get("PGDATABASE", "").startswith("citibike_test_") or os.environ.get("PGUSER") != "app_user":
            raise RuntimeError("Run as app_user against a disposable citibike_test_ database")
        server = subprocess.Popen([sys.executable, "-m", "uvicorn", "main:app",
                                   "--host", "127.0.0.1", "--port", "8083", "--log-level", "warning"])
        cls.addClassCleanup(server.wait, 10)
        cls.addClassCleanup(server.terminate)
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline and server.poll() is None:
            try:
                if request("GET", "/health") == (200, {"status": "ok"}):
                    return
            except URLError:
                pass
            time.sleep(0.1)
        raise RuntimeError("The test API did not become ready")

    def call(self, method, path, expected, body=None):
        status, payload = request(method, path, body)
        self.assertEqual(status, expected, payload)
        return payload

    def test_control_reports_and_openapi(self):
        spec = self.call("GET", "/openapi.json", 200)
        self.assertIn("/rentals/{trip_id}/return", spec["paths"])
        self.assertIn("Customer", spec["components"]["schemas"])

        station = self.call("GET", "/reports/inventory?limit=1", 200)[0]
        self.assertEqual((station["station_id"], station["parked_bikes"], station["free_docks"]), (50, 10, 0))
        rentals = self.call("GET", "/reports/open-rentals", 200)
        self.assertEqual([(row["user_id"], row["bicycle_id"]) for row in rentals], [(1, 1)])
        revenue = []
        for offset in range(0, 1000, 100):
            page = self.call("GET", f"/reports/revenue?limit=100&offset={offset}", 200)
            revenue.extend(page)
            if len(page) < 100:
                break
        self.assertEqual(sum(row["paid_trips"] for row in revenue), 999)
        self.assertEqual(sum(Decimal(str(row["revenue"])) for row in revenue), Decimal("9081.50"))

    def test_crud_filters_sorting_and_validation(self):
        for path, key, initial, changed in (
            ("/customers", "user_id", {"email": "new-client@example.test", "display_name": "Новый клиент"},
             {"email": "edited-client@example.test", "display_name": "Клиент", "is_active": False}),
            ("/stations", "station_id", {"name": "Test station", "capacity": 20},
             {"name": "Updated station", "capacity": 30}),
            ("/bicycle-types", "type_id", {"name": "Test type"}, {"name": "Updated type"}),
        ):
            with self.subTest(path=path):
                row = self.call("POST", path, 201, initial)
                item_path = f"{path}/{row[key]}"
                self.assertEqual(self.call("GET", item_path, 200), row)
                updated = self.call("PUT", item_path, 200, changed)
                self.assertEqual(updated[key], row[key])
                self.assertEqual({name: updated[name] for name in changed}, changed)
                self.call("DELETE", item_path, 204)
                self.call("GET", item_path, 404)

        page = self.call("GET", "/customers?active=false&sort=user_id&direction=desc&limit=2&offset=1", 200)
        self.assertEqual([row["user_id"] for row in page], [999, 998])
        self.call("GET", "/customers?limit=0", 422)
        self.call("GET", "/customers?sort=capacity", 422)
        self.call("POST", "/customers", 422, {"email": "broken"})
        self.call("POST", "/stations", 422, {"name": "Test", "capacity": 2, "latitude": 40})
        duplicate = self.call("POST", "/customers", 409, {"email": "rider1@example.test"})
        self.assertEqual(duplicate["code"], "23505")
        self.assertEqual(self.call("DELETE", "/customers/1", 409)["code"], "23503")

    def test_rental_return_and_repair(self):
        trip = self.call("POST", "/rentals", 201, {"user_id": 3, "bicycle_id": 3})
        trip_id = trip["trip_id"]
        self.assertIsNone(self.call("GET", f"/rentals/{trip_id}", 200)["ended_at"])
        duplicate = self.call("POST", "/rentals", 409, {"user_id": 4, "bicycle_id": 3})
        self.assertEqual(duplicate["code"], "P2002")
        failure = self.call("POST", f"/rentals/{trip_id}/return", 409, {"station_id": 50})
        self.assertEqual(failure["code"], "P2004")
        self.call("GET", f"/rentals/{trip_id}/payment", 404)
        receipt = self.call("POST", f"/rentals/{trip_id}/return", 200, {"station_id": 49})
        payment = self.call("GET", f"/rentals/{trip_id}/payment", 200)
        self.assertEqual(receipt["amount"], payment["amount"])
        self.assertEqual(self.call("GET", f"/rentals/{trip_id}", 200)["end_station_id"], 49)

        repair = self.call("POST", "/repairs", 201, {"bicycle_id": 3, "reason": "Brake service"})
        repair_id = repair["maintenance_id"]
        self.assertEqual(self.call("GET", "/bicycles/3", 200)["status"], "maintenance")
        self.assertIsNone(self.call("GET", f"/repairs/{repair_id}", 200)["closed_at"])
        self.call("POST", f"/repairs/{repair_id}/close", 200, {"station_id": 49})
        self.assertEqual(self.call("GET", "/bicycles/3", 200)["status"], "available")
        self.assertIsNotNone(self.call("GET", f"/repairs/{repair_id}", 200)["closed_at"])

    def test_role_cannot_bypass_business_operations(self):
        with self.assertRaises(psycopg.errors.InsufficientPrivilege):
            with psycopg.connect() as conn:
                conn.execute("UPDATE synthetic.trips SET ended_at = now() WHERE false")


if __name__ == "__main__":
    unittest.main(verbosity=2)
