#!/usr/bin/env python3
"""CLI orchestrator: slice raw logs into batches, run a pipeline per batch,
write results to PostgreSQL, time the run, then print the report."""
import argparse
from contextlib import closing
from itertools import chain, islice
import logging
import sys
import time
from pathlib import Path

from . import config as cfgmod, db, report, ui
from .ui import choose_pipeline  # noqa: F401  (re-exported: the pipeline selection menu)
from .pipelines import get_pipeline
from .pipelines.base import FinalResult
from .paths import DEFAULT_CONFIG, SCHEMA

log = logging.getLogger("etl")


def raw_lines(files):
    """Read LF/CRLF records in file order, preserving all other bytes."""
    for path in files:
        with open(path, "rb") as fh:
            for raw in fh:
                if raw.endswith(b"\n"):
                    raw = raw[:-1].removesuffix(b"\r")
                yield raw.decode("latin-1")


def iter_batches(files, batch_size, *, streaming=False):
    """Streaming consumers exhaust each batch before requesting the next."""
    if batch_size < 1:
        raise ValueError("batch size must be >= 1")
    with closing(raw_lines(files)) as lines:
        batch_id = 1
        for first in lines:
            batch = chain((first,), islice(lines, batch_size - 1))
            yield batch_id, batch if streaming else list(batch)
            batch_id += 1


def main():
    ap = argparse.ArgumentParser(description="Multi-pipeline NASA log ETL")
    ap.add_argument("--pipeline", "-p", help="pig | mapreduce | mongo | hive | plugin "
                    "(omit on a terminal to choose from a menu)")
    ap.add_argument("--batch-size", "-b", type=int, help="records per batch (default: config)")
    ap.add_argument("--config", default=str(DEFAULT_CONFIG))
    ap.add_argument("--input", "-i", action="append", help="raw log file (repeatable)")
    ap.add_argument("--max-batches", type=int, help="stop after N batches (testing)")
    ap.add_argument("--init-db", action="store_true", help="apply schema.sql first")
    ap.add_argument("--no-report", action="store_true")
    ap.add_argument("--yes", "-y", action="store_true", help="interactive mode: skip the final 'Start now?' question")
    args = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    if args.batch_size is not None and args.batch_size < 1:
        ap.error("batch size must be >= 1")
    if args.max_batches is not None and args.max_batches < 1:
        ap.error("max batches must be >= 1")
    if len(sys.argv) <= 1 and sys.stdin.isatty():
        # No arguments on a terminal: open the full menu-driven application.
        from . import app
        return app.main_menu(args.config)
    return launch(args, ap.error)


def launch(args, error):
    """Run one pipeline for parsed args; returns the run_id (None when nothing ran).

    Without args.pipeline the user picks it from the menu and answers the remaining questions.
    `error(msg)` must not return (argparse's error, or a function raising SystemExit).
    """
    interactive = not args.pipeline
    if interactive:
        if not sys.stdin.isatty():
            error("--pipeline is required when input is not a terminal")
        try:
            args.pipeline = choose_pipeline()
        except (EOFError, KeyboardInterrupt):
            sys.exit("\nNo pipeline selected.")
    try:
        cfg = cfgmod.load_config(args.config, engine=args.pipeline)
    except ValueError as exc:
        error(str(exc))
    base = Path(cfg["_base_dir"])
    if interactive:
        # Ask only for what was not given as a flag, then show a summary and confirm.
        default_files = [str((base / f).resolve()) for f in cfg["input"]["files"]]
        try:
            go = ui.ask_run_options(args, default_files, int(cfg["batch"]["size"]))
        except (EOFError, KeyboardInterrupt):
            go = False
        if not go:
            sys.exit("\nCancelled. Nothing was run.")
        print()
    batch_size = args.batch_size if args.batch_size is not None else int(cfg["batch"]["size"])
    if batch_size < 1:
        error("batch size must be >= 1")
    input_base = Path.cwd() if args.input else base
    files = [str((input_base / f).resolve()) for f in (args.input or cfg["input"]["files"])]
    for f in files:
        if not Path(f).is_file():
            sys.exit(f"Input file not found: {f}\nDownload the NASA logs first: python -m nasa_etl.download_data")

    pipe = get_pipeline(args.pipeline, cfg)
    conn = db.connect(cfg)
    try:
        return execute(conn, pipe, cfg, args, files, batch_size)
    finally:
        conn.close()


def execute(conn, pipe, cfg, args, files, batch_size):
    """Own one pipeline lifecycle; the caller always closes PostgreSQL."""
    run_id = None
    try:
        if args.init_db:
            db.init_schema(conn, SCHEMA)
        pipe.setup()                              # outside the timed region
        run_id = db.create_run(conn, pipe.name, pipe.query_name, batch_size, files)
        log.info("run_id=%s pipeline=%s batch_size=%s", run_id, pipe.name, batch_size)
        total = nonempty = malformed = 0
        last = None
        progress = ui.BatchProgress(args.max_batches)
        t0 = time.perf_counter()                   # START: beginning of raw input reading
        try:
            for batch_id, lines in iter_batches(files, batch_size, streaming=pipe.stream_input):
                tb = time.perf_counter()
                progress.start_batch(batch_id)
                res = pipe.process_batch(batch_id, lines)
                db.write_batch(conn, run_id, pipe.name, res, time.perf_counter() - tb)
                total += res.record_count
                malformed += res.malformed_count
                last = res
                nonempty += 1 if res.record_count > 0 else 0
                progress.finish_batch(batch_id, res.record_count, res.malformed_count, time.perf_counter() - tb)
                if not progress.live:               # redirected output: keep the timestamped log line
                    log.info("batch %d: %d records, %d malformed", batch_id, res.record_count,
                             res.malformed_count)
                if args.max_batches and batch_id >= args.max_batches:
                    break
        finally:
            progress.close()
        final_seconds = None
        if last is not None:
            # Dataset-wide results, still inside the timed region and computed by the engine.
            # With a single batch the batch result already covers every record, so it is reused.
            tf = time.perf_counter()
            try:
                if nonempty != 1:
                    progress.start_final()
                if nonempty == 1:
                    final = FinalResult(q1=last.q1, q2=last.q2, q3=last.q3)
                else:
                    final = pipe.final_results(last.batch_id)
                if final is not None:
                    db.write_final(conn, run_id, pipe.name, last.batch_id, final)
            finally:
                progress.close()
            final_seconds = time.perf_counter() - tf
            if nonempty != 1:
                progress.finish_final(final_seconds)
        runtime = time.perf_counter() - t0         # STOP: last PostgreSQL result write committed
        db.finish_run(conn, run_id, runtime, nonempty, total, malformed, final_seconds)
        log.info("done: run_id=%s runtime=%.3fs final=%.3fs records=%d malformed=%d", run_id, runtime,
                 final_seconds or 0.0, total, malformed)
        ui.print_finished(run_id, pipe.name, runtime, total, malformed, nonempty,
                          hint=not getattr(args, "from_app", False))
    except BaseException:
        if run_id is not None:
            db.fail_run(conn, run_id)
        raise
    finally:
        try:
            pipe.teardown()
        except Exception:
            log.exception("Pipeline teardown failed")
    # A report failure must not change a successfully persisted run to failed.
    if not args.no_report:
        report.print_report(conn, run_id, max_rows=int(cfg.get("report", {}).get("max_rows", 20)))
    return run_id


if __name__ == "__main__":
    main()
