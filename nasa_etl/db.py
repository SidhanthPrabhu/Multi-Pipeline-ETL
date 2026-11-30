"""PostgreSQL access: run metadata + per-batch result snapshots."""
from pathlib import Path
from decimal import Decimal

import psycopg2
from psycopg2.extras import execute_values

from .pipelines.base import Q1_SCHEMA, Q2_SCHEMA, Q3_SCHEMA

TABLES = {
    "q1": ("q1_daily_traffic", [c for c, _ in Q1_SCHEMA]),
    "q2": ("q2_top_resources", [c for c, _ in Q2_SCHEMA]),
    "q3": ("q3_hourly_errors", [c for c, _ in Q3_SCHEMA]),
}


def connect(cfg):
    return psycopg2.connect(connect_timeout=10, **cfg["postgres"])


def init_schema(conn, schema_path):
    with conn, conn.cursor() as cur:
        cur.execute(Path(schema_path).read_text(encoding="utf-8"))


def create_run(conn, pipeline, query_name, batch_size, input_files):
    paths = [str(path) for path in input_files]
    with conn, conn.cursor() as cur:
        cur.execute(
            "INSERT INTO runs (pipeline_name, query_name, batch_size_config, input_files, input_paths) "
            "VALUES (%s,%s,%s,%s,%s) RETURNING run_id",
            (pipeline, query_name, batch_size, ", ".join(paths), paths),
        )
        return cur.fetchone()[0]


def write_batch(conn, run_id, pipeline, res, process_seconds):
    """One transaction per batch: metadata row + Q1-Q3 snapshot rows."""
    with conn, conn.cursor() as cur:
        cur.execute(
            "INSERT INTO batches (pipeline_name, run_id, batch_id, batch_size, "
            "malformed_count, process_seconds) VALUES (%s,%s,%s,%s,%s,%s)",
            (pipeline, run_id, res.batch_id, res.record_count, res.malformed_count,
             round(process_seconds, 3)),
        )
        for key, rows in (("q1", res.q1), ("q2", res.q2), ("q3", res.q3)):
            if not rows:
                continue
            table, cols = TABLES[key]
            sql = (f"INSERT INTO {table} (pipeline_name, run_id, batch_id, {', '.join(cols)}) "
                   "VALUES %s")
            execute_values(cur, sql,
                           [(pipeline, run_id, res.batch_id, *r) for r in rows],
                           page_size=5000)


def write_final(conn, run_id, pipeline, batch_id, final):
    """Dataset-wide results: one transaction, scope 'final', batch_id = last batch."""
    with conn, conn.cursor() as cur:
        for key, rows in (("q1", final.q1), ("q2", final.q2), ("q3", final.q3)):
            if not rows:
                continue
            table, cols = TABLES[key]
            sql = (f"INSERT INTO {table} (pipeline_name, run_id, batch_id, result_scope, "
                   f"{', '.join(cols)}) VALUES %s")
            execute_values(cur, sql, [(pipeline, run_id, batch_id, "final", *r) for r in rows],
                           page_size=5000)


def finish_run(conn, run_id, runtime, non_empty, total, malformed, final_seconds=None):
    avg = (Decimal(total) / non_empty) if non_empty else Decimal(0)
    with conn, conn.cursor() as cur:
        cur.execute(
            "UPDATE runs SET status='completed', finished_at=CURRENT_TIMESTAMP, "
            "runtime_seconds=%s, non_empty_batches=%s, total_processed_records=%s, "
            "avg_batch_size=%s, malformed_count=%s, final_seconds=%s WHERE run_id=%s",
            (round(runtime, 3), non_empty, total, avg, malformed,
             None if final_seconds is None else round(final_seconds, 3), run_id),
        )


def fail_run(conn, run_id):
    conn.rollback()
    with conn, conn.cursor() as cur:
        cur.execute("UPDATE runs SET status='failed', finished_at=CURRENT_TIMESTAMP "
                    "WHERE run_id=%s", (run_id,))
