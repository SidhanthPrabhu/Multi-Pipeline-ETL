#!/usr/bin/env python3
"""Compare persisted Q1-Q3 snapshots and batching for completed runs."""
import argparse
from collections import Counter
from itertools import islice
from . import config, db
from .paths import DEFAULT_CONFIG


def snapshot(conn, run_id):
    with conn.cursor() as cur:
        cur.execute("SELECT status, batch_size_config, total_processed_records, malformed_count, "
                    "non_empty_batches, avg_batch_size, input_files, to_jsonb(runs)->'input_paths' "
                    "FROM runs WHERE run_id=%s", (run_id,))
        meta = cur.fetchone()
        if not meta or meta[0] != "completed":
            raise ValueError(f"Run {run_id} is missing or not completed")
        cur.execute("SELECT batch_id, batch_size, malformed_count FROM batches WHERE run_id=%s ORDER BY batch_id", (run_id,))
        inputs = meta[-2] if meta[-1] is None else tuple(meta[-1])
        result = {"metadata": (*meta[1:-2], inputs), "batches": cur.fetchall()}
        for key, (table, cols) in db.TABLES.items():
            cur.execute(f"SELECT batch_id, result_scope, {', '.join(cols)} FROM {table} WHERE run_id=%s", (run_id,))
            result[key] = sorted(cur.fetchall())
    return result


def row_diff(expected, actual):
    want, got = Counter(expected), Counter(actual)
    missing = list(islice((want - got).elements(), 5))
    unexpected = list(islice((got - want).elements(), 5))
    return f"missing={missing!r} unexpected={unexpected!r} (up to five of each)"


def compare(conn, left, right, *others):
    a = snapshot(conn, left)
    for run_id in (right, *others):
        b = snapshot(conn, run_id)
        for key in a:
            expected, actual = a[key], b[key]
            if key == "metadata":
                # A legacy run recorded only the joined display string.
                if isinstance(expected[-1], str) or isinstance(actual[-1], str):
                    expected, actual = [
                        (*m[:-1], ", ".join(m[-1]) if isinstance(m[-1], tuple) else m[-1])
                        for m in (expected, actual)
                    ]
                if expected != actual:
                    raise ValueError(f"Runs {left}/{run_id} differ in metadata: {expected!r} != {actual!r}")
            elif expected != actual:
                raise ValueError(f"Runs {left}/{run_id} differ in {key}: {row_diff(expected, actual)}")
        print(f"PASS runs {left}/{run_id}: metadata, batch counts and all Q1-Q3 rows match")
    return a


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("left", type=int)
    ap.add_argument("right", type=int)
    ap.add_argument("others", nargs="*", type=int)
    ap.add_argument("--config", default=str(DEFAULT_CONFIG))
    a = ap.parse_args()
    conn = db.connect(config.load_config(a.config))
    try:
        compare(conn, a.left, a.right, *a.others)
    finally:
        conn.close()
