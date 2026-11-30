"""Web UI: JSON conversion, the child command, input checks and the HTTP guards (offline),
plus optional live PostgreSQL reads (ETL_TEST_POSTGRES=1)."""
import datetime as dt
import http.client
import json
import os
import tempfile
import threading
import unittest
from decimal import Decimal
from http.server import ThreadingHTTPServer
from pathlib import Path

from nasa_etl import web
from nasa_etl.paths import DEFAULT_CONFIG


class FakeStore:
    cfg_path = DEFAULT_CONFIG

    def status(self):
        return {"connected": True, "runs": 0, "newest": None}

    def table(self, run_id, name, limit):
        return {"sql": web.TABLE_SQL[name], "counts": {}, "columns": [], "rows": []}


class OfflineTests(unittest.TestCase):
    def test_plain_values(self):
        self.assertEqual(web._plain(Decimal("1.250")), 1.25)
        self.assertEqual(web._plain(dt.date(1995, 7, 1)), "1995-07-01")
        self.assertEqual(web._plain(dt.datetime(1995, 7, 1, 13, 5, 9)), "1995-07-01 13:05:09")
        self.assertEqual(web._plain(("a", Decimal("2"))), ["a", 2.0])

    def test_pipeline_command_matches_cli(self):
        cmd = web.pipeline_command("hive", 5000, ["/x/a.log", "/x/b.log"], 3, "cfg.yaml")
        self.assertEqual(cmd[1:], ["-m", "nasa_etl", "-p", "hive", "-b", "5000", "--config", "cfg.yaml",
                                   "--no-report", "-i", "/x/a.log", "-i", "/x/b.log", "--max-batches", "3"])
        self.assertNotIn("--max-batches", web.pipeline_command("pig", 10, ["/x/a.log"]))

    def test_estimate_batches(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "log"
            path.write_bytes(b"0123456789\n" * 1000)
            self.assertEqual(web.estimate_batches([str(path)], 100), 10)
            self.assertEqual(web.estimate_batches([str(path)], 300), 4)

    def test_table_sql_reads_only_whitelisted_tables(self):
        self.assertEqual(set(web.TABLE_SQL), {"runs", "batches", "q1", "q2", "q3"})
        for sql in web.TABLE_SQL.values():
            self.assertTrue(sql.startswith("SELECT ") and sql.count("%s") == 1)
        self.assertIn("result_scope='final'", web.TABLE_SQL["q2"])

    def test_rejects_unknown_engine_and_file(self):
        jobs = web.Jobs(FakeStore(), DEFAULT_CONFIG)
        with self.assertRaises(ValueError):
            jobs.start_pipeline(["spark"], 10, [], None)
        with self.assertRaises(ValueError):
            jobs.start_pipeline(["pig"], 10, ["/etc/passwd"], None)
        self.assertEqual(jobs.snapshot(), {"state": "idle"})


class HttpGuardTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        store = FakeStore()
        handler = type("H", (web.Handler,), {"store": store, "jobs": web.Jobs(store, DEFAULT_CONFIG)})
        cls.httpd = ThreadingHTTPServer(("127.0.0.1", 0), handler)
        cls.port = cls.httpd.server_address[1]
        threading.Thread(target=cls.httpd.serve_forever, daemon=True).start()

    @classmethod
    def tearDownClass(cls):
        cls.httpd.shutdown()
        cls.httpd.server_close()

    def request(self, method, path, body=None, headers=None):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        try:
            conn.request(method, path, body=body, headers=headers or {})
            resp = conn.getresponse()
            return resp.status, resp.getheader("Content-Type"), resp.read()
        finally:
            conn.close()

    def test_page_and_status(self):
        status, ctype, body = self.request("GET", "/")
        self.assertEqual((status, ctype), (200, "text/html; charset=utf-8"))
        self.assertIn(b"NASA Log ETL", body)
        status, _, body = self.request("GET", "/api/status")
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body)["busy"], False)

    def test_unknown_table_is_refused(self):
        self.assertEqual(self.request("GET", "/api/runs/1/table/pg_shadow")[0], 400)
        self.assertEqual(self.request("GET", "/api/runs/1/table/q1")[0], 200)

    def test_foreign_host_is_refused(self):
        self.assertEqual(self.request("GET", "/api/status", headers={"Host": "evil.example:8765"})[0], 403)

    def test_post_needs_json(self):
        status = self.request("POST", "/api/jobs/cancel", body="x=1",
                              headers={"Content-Type": "application/x-www-form-urlencoded"})[0]
        self.assertEqual(status, 415)
        status = self.request("POST", "/api/jobs/cancel", body="{}", headers={"Content-Type": "application/json"})[0]
        self.assertEqual(status, 200)


@unittest.skipUnless(os.environ.get("ETL_TEST_POSTGRES") == "1", "set ETL_TEST_POSTGRES=1 for database checks")
class LiveTests(unittest.TestCase):
    def test_reads_runs_from_postgres(self):
        store = web.Store(DEFAULT_CONFIG)
        self.assertTrue(store.status()["connected"])
        runs = store.runs(5)
        self.assertEqual(runs["columns"][:3], ["run_id", "engine", "status"])
        if runs["rows"]:
            run_id = runs["rows"][0][0]
            report = store.run(run_id, "final")
            self.assertEqual(report["run"]["run_id"], run_id)
            self.assertEqual(set(report) >= {"q1", "q2", "q3", "batches"}, True)
            self.assertIn(f"run_id={run_id}", store.table(run_id, "q1", 5)["sql"])

    def test_batch_size_points_are_medians_within_one_dataset(self):
        for ds in web.Store(DEFAULT_CONFIG).batch_sizes()["datasets"]:
            self.assertEqual(sum(p["runs"] for p in ds["points"]), ds["runs"])
            self.assertEqual(len({p["batch_size"] for p in ds["points"]}), ds["sizes"])
            for p in ds["points"]:
                self.assertTrue(p["min_s"] <= p["median_s"] <= p["max_s"])
                self.assertEqual(len(p["run_ids"]), p["runs"])
