"""Menu-driven application: everything the tool does is chosen from menus, no commands to type.

Started by `python -m nasa_etl` with no arguments on a terminal (or `bash run.sh` / double-clicking
run.cmd, which prepare Java, the virtualenv and the databases first). The command-line flags still
work for scripts and tests; this module only adds the interactive front end.
"""
import argparse
import os
import shutil
import subprocess
import sys
from contextlib import closing

from . import config as cfgmod, db, report, ui
from .compare_runs import compare
from .paths import ROOT

ENGINES = [name for name, _, _ in ui.MENU]

MAIN_MENU = (
    ("run", "Run a pipeline", "choose the engine, the data and the batch size"),
    ("all", "Run all four engines and compare", "same settings on Pig, MapReduce, MongoDB and Hive"),
    ("runs", "List recent runs", "what is stored in PostgreSQL"),
    ("report", "Show a run's report", "runtime, batch statistics and the Q1-Q3 results"),
    ("rows", "Look at the rows in PostgreSQL", "the stored tables and the SQL that reads them"),
    ("psql", "Open PostgreSQL (psql)", "the real database prompt: ready-made queries or your own SQL"),
    ("compare", "Compare runs", "check that engines produce identical results"),
)

# Newest run that finished, processed records and has dataset-wide (final) results.
LATEST = ("(SELECT max(run_id) FROM runs WHERE status='completed' AND total_processed_records > 0 "
          "AND final_seconds IS NOT NULL)")
PSQL_MENU = (
    ("shell", "Open the psql prompt", "type your own SQL; \\q returns here"),
    ("tables", "List the tables", "\\dt"),
    ("runs", "Runs", "runtime, batches and records of the latest runs"),
    ("engines", "Engines side by side", "average runtime per engine"),
    ("batches", "Batches of the newest run", "size, malformed count and seconds per batch"),
    ("q1", "Q1 Daily traffic (newest run)", "final rows"),
    ("q2", "Q2 Top resources (newest run)", "final rows"),
    ("q3", "Q3 Hourly errors (newest run)", "final rows"),
)
PSQL_QUERIES = {
    "tables": "\\dt",
    "runs": ("SELECT run_id, pipeline_name, status, batch_size_config AS batch_size, non_empty_batches AS batches, "
             "total_processed_records AS records, runtime_seconds, final_seconds FROM runs "
             "ORDER BY run_id DESC LIMIT 10;"),
    "engines": ("SELECT pipeline_name, count(*) AS runs, round(avg(runtime_seconds), 1) AS avg_runtime_s "
                "FROM runs WHERE status='completed' AND total_processed_records > 0 "
                "GROUP BY pipeline_name ORDER BY avg_runtime_s;"),
    "batches": ("SELECT run_id, pipeline_name, batch_id, batch_size, malformed_count, process_seconds "
                f"FROM batches WHERE run_id = {LATEST} ORDER BY batch_id LIMIT 15;"),
    "q1": ("SELECT pipeline_name, run_id, log_date, status_code, request_count, total_bytes FROM q1_daily_traffic "
           f"WHERE run_id = {LATEST} AND result_scope='final' ORDER BY log_date, status_code LIMIT 15;"),
    "q2": ("SELECT pipeline_name, run_id, resource_path, request_count, total_bytes, distinct_host_count "
           f"FROM q2_top_resources WHERE run_id = {LATEST} AND result_scope='final' "
           "ORDER BY request_count DESC, resource_path COLLATE \"C\" LIMIT 10;"),
    "q3": ("SELECT pipeline_name, run_id, log_date, log_hour, error_request_count, total_request_count, error_rate "
           f"FROM q3_hourly_errors WHERE run_id = {LATEST} AND result_scope='final' "
           "ORDER BY log_date, log_hour LIMIT 15;"),
}
INT_MAX = 2_147_483_647

ROWS_MENU = (
    ("q1", "Q1 Daily traffic", "final rows"),
    ("q2", "Q2 Top 20 resources", "final rows"),
    ("q3", "Q3 Hourly errors", "final rows"),
    ("batches", "Batches", "one row per batch: size, malformed count, seconds"),
    ("runs", "Run", "the run's metadata row"),
)


# ----------------------------------------------------------------------------- small helpers

def _say(text="", out=None):
    print(text, file=out or sys.stdout)


def _menu(title, items, ask, out, back="Back"):
    """Numbered menu; returns the chosen key, or None for back/quit."""
    _say(f"\n{ui.RULE}\n  {ui._style(out, title, '1')}\n{ui.RULE}", out)
    for number, (_, label, note) in enumerate(items, 1):
        _say(f"  {number}) {label:<34} {note}", out)
    _say(f"  q) {back}", out)
    while True:
        answer = ask(f"\nChoose [1-{len(items)} or q]: ").strip().lower()
        if answer in ui.QUIT_WORDS or answer == "":
            if answer:
                return None
            continue
        if answer.isdigit() and 1 <= int(answer) <= len(items):
            return items[int(answer) - 1][0]
        _say(f"Please enter a number from 1 to {len(items)}, or q.", out)


def _yes(ask, prompt, default=True):
    answer = ask(prompt).strip().lower()
    return default if not answer else answer in ("y", "yes")


def _error(message):
    raise SystemExit(message)


def explain(exc):
    """One short, actionable message for any exception, so the application never shows a traceback."""
    name = type(exc).__name__
    first = next((ln.strip() for ln in str(exc).splitlines() if ln.strip()), "")
    try:
        import psycopg2
        if isinstance(exc, psycopg2.OperationalError):
            return ("Cannot reach PostgreSQL. Start it with: bash run.sh check (or: python scripts/manage.py start), "
                    f"then try again.\n  Detail: {first}")
        if isinstance(exc, psycopg2.Error):
            return f"PostgreSQL error: {first or name}. The run, if any, is marked 'failed'; nothing else is affected."
    except ImportError:
        pass
    try:
        from pymongo.errors import PyMongoError
        if isinstance(exc, PyMongoError):
            return ("Cannot use MongoDB. Start it with: bash run.sh check (or: python scripts/manage.py start), "
                    f"then try again.\n  Detail: {first}")
    except ImportError:
        pass
    if isinstance(exc, FileNotFoundError):
        return f"A required file or program was not found: {exc.filename or first}"
    if isinstance(exc, PermissionError):
        return f"Permission denied: {exc.filename or first}"
    if isinstance(exc, subprocess.TimeoutExpired):
        return "The engine took longer than its time limit and was stopped. The run is marked 'failed'."
    lines = [ln for ln in str(exc).splitlines() if ln.strip()]
    detail = "\n  ".join(lines[:8]) + (f"\n  ... ({len(lines) - 8} more lines)" if len(lines) > 8 else "")
    return f"{name}: {detail}" if detail else name


def _connect(cfg_path):
    return closing(db.connect(cfgmod.load_config(cfg_path)))


def _query(conn, sql, params=()):
    with conn.cursor() as cur:
        cur.execute(sql, params)
        return [d[0] for d in cur.description], cur.fetchall()


def _run_args(cfg_path, pipeline=None):
    return argparse.Namespace(pipeline=pipeline, config=cfg_path, input=None, batch_size=None,
                              max_batches=None, init_db=False, no_report=True, yes=False, from_app=True)


RECENT_SQL = ("SELECT run_id, pipeline_name AS engine, status, batch_size_config AS batch_size, "
              "non_empty_batches AS batches, total_processed_records AS records, "
              "runtime_seconds, to_char(started_at, 'YYYY-MM-DD HH24:MI') AS started "
              "FROM runs ORDER BY run_id DESC LIMIT %s")


def _show_recent(conn, limit=10):
    headers, rows = _query(conn, RECENT_SQL, (limit,))
    if not rows:
        _say("\nNo runs stored yet. Choose 'Run a pipeline' first.")
        return []
    report.table(f"Recent runs (newest first, {len(rows)} shown)", headers, rows)
    return rows


def _pick_run(conn, ask, out):
    """Show recent runs and let the user pick one; Enter = newest. Returns run_id or None."""
    rows = _show_recent(conn)
    if not rows:
        return None
    # Default: the newest completed run that actually processed records.
    default = next((r[0] for r in rows if r[2] == "completed" and (r[5] or 0) > 0), rows[0][0])
    while True:
        answer = ask(f"\nRun ID [Enter = {default}, q = back]: ").strip().lower()
        if answer in ui.QUIT_WORDS:
            return None
        if not answer:
            return default
        if answer.isdigit() and _query(conn, "SELECT 1 FROM runs WHERE run_id=%s", (int(answer),))[1]:
            return int(answer)
        _say("That run ID does not exist. Pick one from the table.", out)


# ----------------------------------------------------------------------------- actions

def _show_report(conn, run_id, ask, out):
    """Report for one run: the summary view fits a screen; the full view adds every batch's tables."""
    _say("\nWhat should the report show?", out)
    _say("  1) Summary - runtime, batch statistics and the final Q1-Q3 results", out)
    _say("  2) Everything - also the Q1-Q3 tables of every batch (long)", out)
    pick = ui._choose_number(ask, out, "Report [1]: ", 2, 1)
    report.print_report(conn, run_id, include_batches=(pick == 2))


def _require_database(cfg_path):
    """Fail before asking any question if PostgreSQL cannot be reached."""
    with _connect(cfg_path):
        pass


def do_run(cfg_path, ask, out):
    from .main import launch
    _require_database(cfg_path)
    run_id = launch(_run_args(cfg_path), _error)
    if run_id and _yes(ask, "\nShow the report (runtime, batch statistics, results) now? [Y/n]: "):
        with _connect(cfg_path) as conn:
            _show_report(conn, run_id, ask, out)


def do_all(cfg_path, ask, out):
    from .main import launch
    _require_database(cfg_path)
    settings = _run_args(cfg_path, pipeline="all four engines")
    _say("\nThe same input and batch size will run on every engine, one after the other.", out)
    if not ui.ask_run_options(settings, _default_files(cfg_path), _default_batch(cfg_path), ask, out):
        _say("Cancelled. Nothing was run.", out)
        return
    run_ids, failed = [], []
    for number, engine in enumerate(ENGINES, 1):
        _say(f"\n{ui.RULE}\n  Engine {number}/{len(ENGINES)}: {ui.label_of(engine)}\n{ui.RULE}", out)
        args = argparse.Namespace(**{**vars(settings), "pipeline": engine, "yes": True})
        try:
            run_ids.append(launch(args, _error))
        except Exception as exc:        # one engine failing must not stop the others
            failed.append(engine)
            _say(ui._style(out, f"\n{ui.label_of(engine)} FAILED: {explain(exc)}", "1;31"), out)
            _say("Continuing with the next engine.", out)
        # SystemExit (missing input file, bad configuration) affects every engine: it ends the whole run.
    if failed:
        _say(ui._style(out, f"\nEngines that failed: {', '.join(failed)} (their runs are marked 'failed').", "1;33"), out)
    if not run_ids:
        _say("No engine completed, so there is nothing to compare.", out)
        return
    with _connect(cfg_path) as conn:
        headers, rows = _query(conn, "SELECT run_id, pipeline_name AS engine, total_processed_records AS records, "
                                     "malformed_count AS malformed, runtime_seconds, final_seconds "
                                     "FROM runs WHERE run_id = ANY(%s) ORDER BY runtime_seconds", (run_ids,))
        report.table("Runtime comparison (fastest first)", headers, rows)
        if len(run_ids) >= 2:
            _compare(conn, run_ids, out)
        else:
            _say("Only one engine completed, so there is nothing to compare.", out)


def _default_files(cfg_path):
    cfg = cfgmod.load_config(cfg_path)
    from pathlib import Path
    return [str((Path(cfg["_base_dir"]) / f).resolve()) for f in cfg["input"]["files"]]


def _default_batch(cfg_path):
    return int(cfgmod.load_config(cfg_path)["batch"]["size"])


def do_runs(cfg_path, ask, out):
    with _connect(cfg_path) as conn:
        _show_recent(conn, 20)


def do_report(cfg_path, ask, out):
    with _connect(cfg_path) as conn:
        run_id = _pick_run(conn, ask, out)
        if run_id is not None:
            _show_report(conn, run_id, ask, out)


def do_rows(cfg_path, ask, out):
    with _connect(cfg_path) as conn:
        run_id = _pick_run(conn, ask, out)
        if run_id is None:
            return
        counts = []
        for table in ("runs", "batches", "q1_daily_traffic", "q2_top_resources", "q3_hourly_errors"):
            counts.append((table, _query(conn, f"SELECT count(*) FROM {table} WHERE run_id=%s", (run_id,))[1][0][0]))
        report.table(f"Rows stored in PostgreSQL for run {run_id}", ["table", "rows"], counts)
        queries = {tbl: (title, cols, order) for title, tbl, cols, order in report.QUERIES}
        while True:
            choice = _menu(f"Which table of run {run_id}?", ROWS_MENU, ask, out)
            if choice is None:
                return
            if choice == "runs":
                sql = "SELECT * FROM runs WHERE run_id=%s"
            elif choice == "batches":
                sql = ("SELECT batch_id, batch_size, malformed_count, process_seconds, recorded_at "
                       "FROM batches WHERE run_id=%s ORDER BY batch_id LIMIT 10")
            else:
                tbl = {"q1": "q1_daily_traffic", "q2": "q2_top_resources", "q3": "q3_hourly_errors"}[choice]
                title, cols, order = queries[tbl]
                sql = (f"SELECT pipeline_name, run_id, batch_id, {cols} FROM {tbl} "
                       f"WHERE run_id=%s AND result_scope='final' ORDER BY {order} LIMIT 10")
            _say(f"\nSQL: {sql.replace('%s', str(run_id))}", out)
            headers, rows = _query(conn, sql, (run_id,))
            report.table(f"First {len(rows)} row(s)", headers, rows)


def _suggest_compare(conn):
    """Newest completed run of each engine that used the same input and batch size as the newest run."""
    newest = _query(conn, "SELECT batch_size_config, input_files, total_processed_records FROM runs "
                          "WHERE status='completed' ORDER BY run_id DESC LIMIT 1")[1]
    if not newest:
        return []
    rows = _query(conn, "SELECT DISTINCT ON (pipeline_name) run_id FROM runs WHERE status='completed' "
                        "AND batch_size_config=%s AND input_files IS NOT DISTINCT FROM %s "
                        "AND total_processed_records=%s ORDER BY pipeline_name, run_id DESC", newest[0])[1]
    return sorted(r[0] for r in rows)


def _compare(conn, run_ids, out):
    _say(f"\nComparing runs {', '.join(map(str, run_ids))}: metadata, batch counts and every Q1-Q3 row ...", out)
    try:
        compare(conn, *run_ids)
        _say(ui._style(out, "\nRESULT: PASS - all runs produced identical results.", "1;32"), out)
    except ValueError as exc:
        _say(ui._style(out, f"\nRESULT: FAIL - {exc}", "1;31"), out)
        if "metadata" in str(exc):
            _say("Runs are only comparable when they used the same input files and batch size.", out)


def do_compare(cfg_path, ask, out):
    with _connect(cfg_path) as conn:
        if not _show_recent(conn, 15):
            return
        suggested = _suggest_compare(conn)
        hint = " ".join(map(str, suggested)) if len(suggested) >= 2 else ""
        _say("\nEnter two or more run IDs separated by spaces." +
             (f"\nEnter alone = {hint} (newest run of each engine with the same settings)." if hint else ""), out)
        while True:
            answer = ask("Run IDs [q = back]: ").strip().lower()
            if answer in ui.QUIT_WORDS:
                return
            tokens = answer.replace(",", " ").split()
            bad = [t for t in tokens if not t.isdigit() or int(t) > 9_223_372_036_854_775_807]
            if bad:
                _say(f"These are not run IDs: {', '.join(bad)}. Use numbers from the table, e.g. 9 10.", out)
                continue
            ids = list(dict.fromkeys(int(t) for t in tokens)) if tokens else suggested   # no duplicates
            if len(ids) < 2:
                _say("Please enter at least two different run IDs.", out)
                continue
            states = dict(_query(conn, "SELECT run_id, status FROM runs WHERE run_id = ANY(%s)", (ids,))[1])
            missing = [i for i in ids if i not in states]
            unfinished = [f"{i} ({states[i]})" for i in ids if i in states and states[i] != "completed"]
            if missing:
                _say(f"Run(s) not found: {', '.join(map(str, missing))}. Pick IDs from the table.", out)
            elif unfinished:
                _say(f"Only completed runs can be compared. Not completed: {', '.join(unfinished)}.", out)
            else:
                return _compare(conn, ids, out)


def _run_psql(cfg_path, args, shown_sql, out):
    """Run the real psql client against the project's database. The password goes through the
    environment only: it is never on the command line and never printed."""
    exe = shutil.which("psql")
    if not exe:
        _say("The psql client is not installed here (sudo apt install postgresql-client). "
             "The same data is available under 'Look at the rows in PostgreSQL'.", out)
        return
    pg = cfgmod.load_config(cfg_path)["postgres"]
    env = {**os.environ, "PGHOST": str(pg.get("host") or "localhost"), "PGPORT": str(pg.get("port") or 5432),
           "PGDATABASE": str(pg.get("dbname")), "PGUSER": str(pg.get("user"))}
    if pg.get("password"):
        env["PGPASSWORD"] = str(pg["password"])
    shown = f"psql -h {env['PGHOST']} -p {env['PGPORT']} -U {env['PGUSER']} -d {env['PGDATABASE']}"
    _say(f"\n$ {shown}" + (f' -c "{shown_sql}"' if shown_sql else "") + "\n", out)
    try:
        code = subprocess.run([exe, "-P", "pager=off", *args], env=env).returncode
    except KeyboardInterrupt:
        _say("\nStopped.", out)
        return
    if code:
        _say(ui._style(out, f"\npsql ended with status {code}. If PostgreSQL is down, run: bash run.sh check.", "1;31"), out)


def do_psql(cfg_path, ask, out):
    while True:
        choice = _menu("PostgreSQL (psql)", PSQL_MENU, ask, out)
        if choice is None:
            return
        if choice == "shell":
            _say("\nYou are about to enter psql. Try:  \\dt   SELECT * FROM runs;   \\q  to come back here.", out)
            _run_psql(cfg_path, [], "", out)
        else:
            sql = PSQL_QUERIES[choice]
            _run_psql(cfg_path, ["-c", sql], sql, out)


ACTIONS = {"run": do_run, "all": do_all, "runs": do_runs, "report": do_report,
           "rows": do_rows, "psql": do_psql, "compare": do_compare}


def _status_line(cfg_path):
    try:
        with _connect(cfg_path) as conn:
            count, latest = _query(conn, "SELECT count(*), max(run_id) FROM runs")[1][0]
            if not count:
                return "PostgreSQL: connected, no runs stored yet"
            engine, status = _query(conn, "SELECT pipeline_name, status FROM runs WHERE run_id=%s", (latest,))[1][0]
            return f"PostgreSQL: connected, {count} run(s) stored (newest: run {latest}, {engine}, {status})"
    except Exception:
        return "PostgreSQL: NOT reachable - run: bash run.sh check"


def main_menu(cfg_path, ask=input, out=None):
    out = out or sys.stdout
    while True:
        _say(f"\n{ui.RULE}\n  {ui._style(out, 'NASA Log ETL  -  one tool, four execution engines', '1')}", out)
        _say(f"  {_status_line(cfg_path)}", out)
        try:
            choice = _menu("Main menu - what would you like to do?", MAIN_MENU, ask, out, back="Quit")
        except (EOFError, KeyboardInterrupt):
            choice = None
        if choice is None:
            _say("\nGoodbye.", out)
            return 0
        try:
            ACTIONS[choice](cfg_path, ask, out)
        except KeyboardInterrupt:
            _say("\nStopped. Back to the main menu.", out)
        except EOFError:
            _say("\nCancelled.", out)
        except SystemExit as exc:
            if exc.code not in (None, 0):
                _say(str(exc.code).strip(), out)
        except Exception as exc:  # keep the application open whatever happens
            _say(ui._style(out, f"\nError: {explain(exc)}", "1;31"), out)
        try:
            ask("\n[Enter = back to the main menu] ")
        except EOFError:
            _say("\nGoodbye.", out)
            return 0
        except KeyboardInterrupt:
            pass
