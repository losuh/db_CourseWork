"""Use two real connections to prove that PostgreSQL prevents double checkout."""

import os
import time
import unittest
from concurrent.futures import ThreadPoolExecutor

import psycopg


class ConcurrentCheckoutTest(unittest.TestCase):
    def test_second_checkout_waits_and_is_rejected(self):
        if not os.environ.get("PGDATABASE", "").startswith("citibike_test_") or os.environ.get("PGUSER") != "app_user":
            raise RuntimeError("Run as app_user against a disposable citibike_test_ database")

        with psycopg.connect() as first, psycopg.connect(options="-c statement_timeout=8000") as second:
            bike, customer_a, customer_b = 23, 21, 22
            trip_id = first.execute("SELECT trip_id FROM synthetic.start_trip(%s, %s)",
                                    (customer_a, bike)).fetchone()[0]

            def competing_checkout():
                try:
                    second.execute("SELECT trip_id FROM synthetic.start_trip(%s, %s)", (customer_b, bike))
                except psycopg.Error as error:
                    second.rollback()
                    return error.sqlstate
                second.rollback()
                return None

            with ThreadPoolExecutor(max_workers=1) as pool:
                pending = pool.submit(competing_checkout)
                try:
                    deadline = time.monotonic() + 5
                    while time.monotonic() < deadline and not pending.done():
                        blockers = first.execute("SELECT pg_blocking_pids(%s)",
                                                 (second.info.backend_pid,)).fetchone()[0]
                        if first.info.backend_pid in blockers:
                            break
                        time.sleep(0.05)
                    else:
                        self.fail("The second session did not wait for the first session's lock")
                    print(f"Session B ({second.info.backend_pid}) waited for session A ({first.info.backend_pid})",
                          flush=True)
                    first.commit()
                    self.assertEqual(pending.result(timeout=10), "P2002")
                finally:
                    first.rollback()

            open_rentals = first.execute("""
                SELECT trip_id, user_id FROM synthetic.trips WHERE bicycle_id = %s AND ended_at IS NULL
            """, (bike,)).fetchall()
            self.assertEqual(open_rentals, [(trip_id, customer_a)])
            print(f"Session B returned P2002; checkout {trip_id} is the only open rental for bicycle {bike}",
                  flush=True)


if __name__ == "__main__":
    unittest.main(verbosity=2)
