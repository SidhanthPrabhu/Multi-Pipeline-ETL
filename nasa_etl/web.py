"""Browser front end: the same actions as the menu application, served on http://localhost:8765.

Start it with `bash run.sh ui` (prepares Java, the virtualenv and the databases first) or
`python -m nasa_etl.web [--port N] [--host H]`. Standard library only: http.server + JSON API,
one static page (nasa_etl/static/index.html). Pipelines run as the same child command a user
would type (`python -m nasa_etl -p ENGINE ...`), so timing and run bookkeeping are unchanged.
"""
import argparse
import datetime as dt
import json
import os
import re
import signal
import subprocess
import sys
import threading
import time
from collections import deque
from contextlib import closing
from decimal import Decimal
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

from . import config as cfgmod, db, report, ui
from .compare_runs import compare
from .paths import DEFAULT_CONFIG, ROOT

PAGE = Path(__file__).resolve().parent / "static" / "index.html"
PDF = ROOT / "docs" / "PHASE2_REPORT.pdf"
ENGINES = [name for name, _, _ in ui.MENU]
ANSI = re.compile(r"\x1b\[[0-9;?]*[A-Za-z]")
RUN_ID_LINE = re.compile(r"run_id=(\d+) pipeline=")

# The stored tables a user may browse, and the SQL shown beside the rows (run_id is the only parameter).
_Q = {tbl: (cols, order) for _, tbl, cols, order in report.QUERIES}
TABLE_SQL = {
    "runs": "SELECT * FROM runs WHERE run_id=%s",
    "batches": ("SELECT batch_id, batch_size, malformed_count, process_seconds, recorded_at "
                "FROM batches WHERE run_id=%s ORDER BY batch_id"),
    **{key: (f"SELECT pipeline_name, run_id, batch_id, {_Q[tbl][0]} FROM {tbl} "
             f"WHERE run_id=%s AND result_scope='final' ORDER BY {_Q[tbl][1]}")
       for key, tbl in (("q1", "q1_daily_traffic"), ("q2", "q2_top_resources"), ("q3", "q3_hourly_errors"))},
}

RECENT_SQL = ("SELECT run_id, pipeline_name AS engine, status, batch_size_config AS batch_size, "
              "non_empty_batches AS batches, total_processed_records AS records, malformed_count AS malformed, "
              "runtime_seconds, final_seconds, to_char(started_at, 'YYYY-MM-DD HH24:MI') AS started, "
              "input_files FROM runs ORDER BY run_id DESC LIMIT %s")

_COMPLETED = ("SELECT run_id, pipeline_name, batch_size_config, runtime_seconds, "
              "COALESCE(input_files, '') AS inputs, total_processed_records AS records FROM runs "
              "WHERE status='completed' AND runtime_seconds IS NOT NULL AND total_processed_records > 0")
# Datasets with the most (engine, batch size) points first, then the newest.
BATCH_DATASETS_SQL = (f"WITH c AS ({_COMPLETED}) SELECT inputs, records, count(*) AS runs, "
                      "count(DISTINCT batch_size_config) AS sizes, count(DISTINCT pipeline_name) AS engines, "
                      "max(run_id) AS newest FROM c GROUP BY inputs, records "
                      "ORDER BY count(DISTINCT (pipeline_name, batch_size_config)) DESC, max(run_id) DESC")
# The median of repeated runs, so one slow outlier does not set the point.
BATCH_POINTS_SQL = (f"WITH c AS ({_COMPLETED}) SELECT inputs, records, pipeline_name AS engine, "
                    "batch_size_config AS batch_size, "
                    "percentile_cont(0.5) WITHIN GROUP (ORDER BY runtime_seconds) AS median_s, "
                    "min(runtime_seconds) AS min_s, max(runtime_seconds) AS max_s, count(*) AS runs, "
                    "array_agg(run_id ORDER BY run_id) AS run_ids FROM c "
                    "GROUP BY inputs, records, pipeline_name, batch_size_config "
                    "ORDER BY batch_size_config, pipeline_name")


# ----------------------------------------------------------------------------- database helpers

def _plain(v):
    """Make a PostgreSQL value JSON friendly."""
    if isinstance(v, Decimal):
        return float(v)
    if isinstance(v, dt.datetime):
        return v.strftime("%Y-%m-%d %H:%M:%S")
    if isinstance(v, dt.date):
        return v.isoformat()
    if isinstance(v, (list, tuple)):
        return [_plain(x) for x in v]
    return v


def _query(conn, sql, params=()):
    with conn.cursor() as cur:
        cur.execute(sql, params)
        return {"columns": [d[0] for d in cur.description], "rows": [[_plain(v) for v in r] for r in cur.fetchall()]}


class Store:
    """Short-lived PostgreSQL connections, one per request."""

    def __init__(self, cfg_path):
        self.cfg_path = cfg_path

    def conn(self):
        return closing(db.connect(cfgmod.load_config(self.cfg_path)))

    def status(self):
        try:
            with self.conn() as conn:
                count, latest = _query(conn, "SELECT count(*), max(run_id) FROM runs")["rows"][0]
                newest = None
                if latest is not None:
                    engine, status = _query(conn, "SELECT pipeline_name, status FROM runs WHERE run_id=%s",
                                            (latest,))["rows"][0]
                    newest = {"run_id": latest, "engine": engine, "status": status}
                return {"connected": True, "runs": count, "newest": newest}
        except Exception as exc:
            return {"connected": False, "error": str(exc).strip()}

    def runs(self, limit):
        with self.conn() as conn:
            return _query(conn, RECENT_SQL, (limit,))

    def run(self, run_id, scope):
        with self.conn() as conn:
            meta = _query(conn, "SELECT * FROM runs WHERE run_id=%s", (run_id,))
            if not meta["rows"]:
                raise LookupError(f"run {run_id} not found")
            out = {"run": dict(zip(meta["columns"], meta["rows"][0])),
                   "batches": _query(conn, TABLE_SQL["batches"], (run_id,)), "scope": scope}
            if scope == "final":
                where, params = "result_scope='final'", (run_id,)
            else:
                where, params = "result_scope='batch' AND batch_id=%s", (run_id, int(scope))
            for key, (title, tbl, cols, order) in zip(("q1", "q2", "q3"), report.QUERIES):
                out[key] = {"title": title, **_query(conn, f"SELECT {cols} FROM {tbl} WHERE run_id=%s AND {where} "
                                                           f"ORDER BY {order}", params)}
            return out

    def table(self, run_id, name, limit):
        sql = TABLE_SQL[name] + " LIMIT %s"
        with self.conn() as conn:
            counts = {t: _query(conn, f"SELECT count(*) FROM {t} WHERE run_id=%s", (run_id,))["rows"][0][0]
                      for t in ("runs", "batches", "q1_daily_traffic", "q2_top_resources", "q3_hourly_errors")}
            data = _query(conn, sql, (run_id, limit))
        shown = sql.replace("%s", str(run_id), 1).replace("%s", str(limit), 1)
        return {"sql": shown, "counts": counts, **data}

    def suggest(self):
        from .app import _suggest_compare
        with self.conn() as conn:
            return _suggest_compare(conn)

    def compare(self, run_ids):
        with self.conn() as conn:
            lines, ok, error = [], True, None
            try:
                for other in run_ids[1:]:
                    compare(conn, run_ids[0], other)
                    lines.append(f"PASS runs {run_ids[0]}/{other}: metadata, batch counts and all Q1-Q3 rows match")
            except ValueError as exc:
                ok, error = False, str(exc)
            runtimes = _query(conn, "SELECT run_id, pipeline_name AS engine, total_processed_records AS records, "
                                    "malformed_count AS malformed, runtime_seconds, final_seconds FROM runs "
                                    "WHERE run_id = ANY(%s) ORDER BY runtime_seconds NULLS LAST", (run_ids,))
        return {"ok": ok, "lines": lines, "error": error, "runtimes": runtimes}

    def batch_sizes(self):
        """Runtime vs batch size. Runs are comparable only over the same input and record count
        (a --max-batches run reads fewer records), so each such group is one dataset."""
        with self.conn() as conn:
            datasets = _query(conn, BATCH_DATASETS_SQL)
            points = _query(conn, BATCH_POINTS_SQL)
        out = []
        for inputs, records, runs, sizes, engines, newest in datasets["rows"]:
            out.append({"inputs": inputs, "records": records, "runs": runs, "sizes": sizes, "engines": engines,
                        "newest": newest,
                        "points": [dict(zip(points["columns"][2:], p[2:])) for p in points["rows"]
                                   if p[0] == inputs and p[1] == records]})
        return {"datasets": out}

    def batches_done(self, run_id):
        with self.conn() as conn:
            return _query(conn, "SELECT count(*) FROM batches WHERE run_id=%s", (run_id,))["rows"][0][0]


# ----------------------------------------------------------------------------- background jobs

def pipeline_command(engine, batch_size, files, max_batches=None, cfg_path=DEFAULT_CONFIG):
    """The exact command line a user would type for one engine."""
    cmd = [sys.executable, "-m", "nasa_etl", "-p", engine, "-b", str(batch_size), "--config", str(cfg_path),
           "--no-report"]
    for f in files:
        cmd += ["-i", f]
    if max_batches:
        cmd += ["--max-batches", str(max_batches)]
    return cmd


def input_choices(cfg_path):
    """Input files the page may offer: the configured logs (when present) and the samples."""
    cfg = cfgmod.load_config(cfg_path)
    base = Path(cfg["_base_dir"])
    configured = [(base / f).resolve() for f in cfg["input"]["files"]]
    found = [*configured, *sorted((base / "data/samples").glob("*.log"))]
    out, seen = [], set()
    for p in found:
        if p.is_file() and str(p) not in seen:
            seen.add(str(p))
            out.append({"path": str(p), "name": p.name, "size": ui._mb(p), "bytes": p.stat().st_size,
                        "default": p in configured})
    return out, int(cfg["batch"]["size"])


def estimate_batches(files, batch_size):
    """Approximate batch count from the average line length of the first megabyte."""
    total = sum(Path(f).stat().st_size for f in files)
    with open(files[0], "rb") as fh:
        head = fh.read(1_000_000)
    lines = head.count(b"\n") or 1
    return max(1, round(total / (len(head) / lines) / batch_size + 0.4999))


class Jobs:
    """At most one job at a time (the engines take exclusive locks of their own as well)."""

    def __init__(self, store, cfg_path):
        self.store, self.cfg_path = store, cfg_path
        self.lock = threading.Lock()
        self.job = None
        self.proc = None
        self.next_id = 1

    def busy(self):
        return self.job is not None and self.job["state"] == "running"

    def _start(self, kind, title, steps, settings=None, estimate=None):
        with self.lock:
            if self.busy():
                raise RuntimeError("Another job is still running. Wait for it or cancel it first.")
            self.job = {"id": self.next_id, "kind": kind, "title": title, "state": "running",
                        "started": time.time(), "finished": None, "log": deque(maxlen=400),
                        "settings": settings or {}, "steps": [s[0] for s in steps], "step": 0,
                        "run_ids": [], "current_run": None, "estimate": estimate, "compare": None,
                        "cancelled": False, "exit_code": None}
            self.next_id += 1
            job = self.job
        threading.Thread(target=self._work, args=(job, steps), daemon=True).start()
        return self.snapshot()

    def start_pipeline(self, engines, batch_size, files, max_batches):
        allowed = {c["path"] for c in input_choices(self.cfg_path)[0]}
        if not engines or any(e not in ENGINES for e in engines):
            raise ValueError(f"Choose engines from: {', '.join(ENGINES)}")
        if not files or any(f not in allowed for f in files):
            raise ValueError("Choose at least one of the listed input files.")
        if batch_size < 1 or (max_batches is not None and max_batches < 1):
            raise ValueError("Batch size and max batches must be at least 1.")
        estimate = estimate_batches(files, batch_size)
        if max_batches:
            estimate = min(estimate, max_batches)
        steps = [(ui.label_of(e), pipeline_command(e, batch_size, files, max_batches, self.cfg_path))
                 for e in engines]
        title = ("All four engines + compare" if len(engines) == len(ENGINES)
                 else ", ".join(ui.label_of(e) for e in engines))
        return self._start("pipeline", title, steps, {"engines": engines, "batch_size": batch_size,
                                                      "files": files, "max_batches": max_batches}, estimate)

    def start_tool(self, name):
        commands = {"check": ["bash", str(ROOT / "run.sh"), "check"],
                    "tests": [sys.executable, "-m", "unittest", "discover", "-v"]}
        if name not in commands:
            raise ValueError("Unknown tool")
        title = {"check": "System check", "tests": "Offline tests"}[name]
        return self._start(name, title, [(title, commands[name])])

    def cancel(self):
        with self.lock:
            if not self.busy():
                return self.snapshot()
            self.job["cancelled"] = True
            proc = self.proc
        if proc and proc.poll() is None:
            # SIGINT: the run loop sees KeyboardInterrupt and marks the run 'failed' itself.
            try:
                os.killpg(proc.pid, signal.SIGINT)
            except (ProcessLookupError, PermissionError):
                pass
            threading.Timer(30, self._kill_if_alive, args=(proc,)).start()
        return self.snapshot()

    @staticmethod
    def _kill_if_alive(proc):
        if proc.poll() is None:
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except (ProcessLookupError, PermissionError):
                pass

    def _work(self, job, steps):
        log = job["log"]
        ok, finished = True, 0
        for number, (label, cmd) in enumerate(steps):
            if job["cancelled"]:
                break
            job["step"], job["current_run"] = number, None
            if len(steps) > 1:
                log.append(f"===== {number + 1}/{len(steps)}: {label} =====")
            try:
                proc = subprocess.Popen(cmd, cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                        stdin=subprocess.DEVNULL, text=True, errors="replace", bufsize=1,
                                        start_new_session=True,
                                        env={**os.environ, "NASA_NO_COPY": "1", "NO_COLOR": "1"})
            except OSError as exc:
                log.append(f"Could not start: {exc}")
                ok = False
                break
            with self.lock:
                self.proc = proc
            for line in proc.stdout:
                line = ANSI.sub("", line.rstrip("\n")).replace("\r", "")
                log.append(line)
                found = RUN_ID_LINE.search(line)
                if found and job["kind"] == "pipeline":
                    job["current_run"] = int(found.group(1))
                    job["run_ids"].append(job["current_run"])
            code = proc.wait()
            job["exit_code"] = code
            if code != 0:
                ok = False
                log.append("Cancelled: the run is marked 'failed' in PostgreSQL." if job["cancelled"]
                           else f"[exit code {code}]")
                break
            finished += 1
        # A cancel that arrives after the last step already finished leaves a completed job.
        ok = ok and finished == len(steps)
        if ok and job["kind"] == "pipeline" and len(job["run_ids"]) >= 2:
            log.append("Comparing the runs: metadata, batch counts and every Q1-Q3 row ...")
            try:
                job["compare"] = self.store.compare(job["run_ids"])
            except Exception as exc:
                job["compare"] = {"ok": False, "lines": [], "error": str(exc), "runtimes": None}
        with self.lock:
            job["state"] = "done" if ok else ("cancelled" if job["cancelled"] else "failed")
            job["finished"] = time.time()
            self.proc = None

    def snapshot(self):
        job = self.job
        if job is None:
            return {"state": "idle"}
        out = {k: v for k, v in job.items() if k != "log"}
        out["log"] = list(job["log"])[-200:]
        out["elapsed"] = round((job["finished"] or time.time()) - job["started"], 1)
        out["batches_done"] = None
        if job["current_run"] is not None:
            try:
                out["batches_done"] = self.store.batches_done(job["current_run"])
            except Exception:
                pass
        return out


# ----------------------------------------------------------------------------- HTTP

LOCAL_HOSTS = ("localhost", "127.0.0.1", "[::1]")


class Handler(BaseHTTPRequestHandler):
    store: Store = None
    jobs: Jobs = None
    server_version = "NasaEtlWeb/1.0"

    def log_message(self, fmt, *args):  # keep the console quiet: the page shows what matters
        pass

    # -- responses
    def _send(self, code, body, ctype):
        data = body if isinstance(body, bytes) else body.encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.end_headers()
        self.wfile.write(data)

    def _json(self, obj, code=200):
        self._send(code, json.dumps(obj, default=_plain), "application/json")

    def _error(self, code, message):
        self._json({"error": message}, code)

    def _host_ok(self):
        # Refuse requests that reach the server under a foreign host name (DNS rebinding).
        host = (self.headers.get("Host") or "").rsplit(":", 1)[0]
        bound = self.server.server_address[0]
        return host in LOCAL_HOSTS or bound not in ("127.0.0.1", "::1", "localhost")

    # -- routing
    def do_GET(self):
        if not self._host_ok():
            return self._error(403, "forbidden host")
        url = urlparse(self.path)
        q = parse_qs(url.query)
        parts = [p for p in url.path.split("/") if p]
        try:
            if not parts:
                return self._send(200, PAGE.read_bytes(), "text/html; charset=utf-8")
            if parts == ["report.pdf"]:
                if not PDF.is_file():
                    return self._error(404, "docs/PHASE2_REPORT.pdf not found")
                return self._send(200, PDF.read_bytes(), "application/pdf")
            if parts[0] != "api":
                return self._error(404, "not found")
            api = parts[1:]
            if api == ["status"]:
                return self._json({**self.store.status(), "busy": self.jobs.busy()})
            if api == ["defaults"]:
                files, batch = input_choices(self.store.cfg_path)
                return self._json({"engines": [{"name": n, "label": l, "note": d} for n, l, d in ui.MENU],
                                   "files": files, "batch_size": batch})
            if api == ["runs"]:
                limit = min(int(q.get("limit", ["50"])[0]), 500)
                return self._json(self.store.runs(limit))
            if len(api) == 2 and api[0] == "runs":
                scope = q.get("scope", ["final"])[0]
                if scope != "final" and not scope.isdigit():
                    return self._error(400, "scope must be 'final' or a batch number")
                return self._json(self.store.run(int(api[1]), scope))
            if len(api) == 4 and api[0] == "runs" and api[2] == "table":
                if api[3] not in TABLE_SQL:
                    return self._error(400, f"table must be one of {', '.join(TABLE_SQL)}")
                limit = max(1, min(int(q.get("limit", ["20"])[0]), 1000))
                return self._json(self.store.table(int(api[1]), api[3], limit))
            if api == ["batch-sizes"]:
                return self._json(self.store.batch_sizes())
            if api == ["compare", "suggest"]:
                return self._json({"run_ids": self.store.suggest()})
            if api == ["jobs", "current"]:
                return self._json(self.jobs.snapshot())
            return self._error(404, "not found")
        except LookupError as exc:
            return self._error(404, str(exc))
        except ValueError as exc:
            return self._error(400, str(exc))
        except Exception as exc:
            return self._error(500, str(exc).strip() or type(exc).__name__)

    def do_POST(self):
        if not self._host_ok():
            return self._error(403, "forbidden host")
        # JSON only: a cross-site form cannot send this content type without a CORS preflight.
        if not (self.headers.get("Content-Type") or "").startswith("application/json"):
            return self._error(415, "send application/json")
        try:
            length = int(self.headers.get("Content-Length") or 0)
            body = json.loads(self.rfile.read(length) or b"{}") if length else {}
        except ValueError:
            return self._error(400, "invalid JSON")
        api = [p for p in urlparse(self.path).path.split("/") if p][1:]
        try:
            if api == ["jobs"]:
                mb = body.get("max_batches")
                return self._json(self.jobs.start_pipeline(
                    list(body.get("engines") or []), int(body.get("batch_size") or 0),
                    list(body.get("files") or []), int(mb) if mb else None))
            if api == ["jobs", "cancel"]:
                return self._json(self.jobs.cancel())
            if len(api) == 2 and api[0] == "tools":
                return self._json(self.jobs.start_tool(api[1]))
            if api == ["compare"]:
                ids = [int(x) for x in body.get("run_ids") or []]
                if len(ids) < 2:
                    return self._error(400, "choose at least two runs")
                return self._json(self.store.compare(ids))
            return self._error(404, "not found")
        except RuntimeError as exc:
            return self._error(409, str(exc))
        except (ValueError, TypeError) as exc:
            return self._error(400, str(exc))
        except Exception as exc:
            return self._error(500, str(exc).strip() or type(exc).__name__)


def serve(cfg_path=DEFAULT_CONFIG, host="127.0.0.1", port=8765):
    # Cancel sends SIGINT to the child; a server started in the background inherits SIGINT ignored,
    # which the child would inherit too. Installing the handler resets it to default across exec.
    signal.signal(signal.SIGINT, signal.default_int_handler)
    store = Store(cfg_path)
    handler =type("BoundHandler", (Handler,), {"store": store, "jobs": Jobs(store, cfg_path)})
    httpd = ThreadingHTTPServer((host, port), handler)
    shown = "localhost" if host in ("127.0.0.1", "0.0.0.0") else host
    print(f"NASA Log ETL web UI: open http://{shown}:{port} in your browser (Ctrl+C to stop).", flush=True)
    status = store.status()
    print("PostgreSQL: " + (f"connected, {status['runs']} run(s) stored" if status["connected"]
                            else f"NOT reachable ({status['error']})"), flush=True)
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        print("\nStopped.")
    finally:
        httpd.server_close()


def main():
    ap = argparse.ArgumentParser(description="Browser front end for the NASA log ETL")
    ap.add_argument("--host", default="127.0.0.1", help="address to listen on (default: 127.0.0.1)")
    ap.add_argument("--port", type=int, default=8765)
    ap.add_argument("--config", default=str(DEFAULT_CONFIG))
    a = ap.parse_args()
    serve(a.config, a.host, a.port)


if __name__ == "__main__":
    main()
