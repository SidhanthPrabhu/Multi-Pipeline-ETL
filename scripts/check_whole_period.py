#!/usr/bin/env python3
"""Check stored results against the archived whole-period CSVs and the Phase 1 exports.

* final rows of every given run must equal results/full_nasa/whole_period/q1|q2|q3 CSVs
* per-batch rows of Mongo/Hive runs must equal results/full_nasa/exports (data columns only,
  not run_id or recorded_at) when the run used the same batch size as the archive
* --write-q1 regenerates whole_period/q1_daily_traffic.csv from the independent Python reference
"""
import argparse
import csv
from decimal import Decimal
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from nasa_etl import config, db
from nasa_etl.main import raw_lines
from nasa_etl.paths import DEFAULT_CONFIG
from nasa_etl.validate import official_files
from nasa_etl.verification.reference import expected

WHOLE = ROOT / 'results/full_nasa/whole_period'
EXPORTS = ROOT / 'results/full_nasa/exports'
FILES = {'q1': 'q1_daily_traffic', 'q2': 'q2_top_resources', 'q3': 'q3_hourly_errors'}


def read_csv(path):
    with path.open(newline='', encoding='utf-8') as fh:
        return list(csv.DictReader(fh))


def norm(row, cols):
    out = []
    for col in cols:
        value = row[col]
        out.append(Decimal(str(value)).quantize(Decimal('0.000001')) if col == 'error_rate' else
                   value if col in ('log_date', 'resource_path', 'pipeline_name') else int(value))
    return tuple(out)


def db_rows(cur, table, cols, run_id, scope):
    cur.execute(f"SELECT batch_id, {', '.join(cols)} FROM {table} WHERE run_id=%s AND result_scope=%s", (run_id, scope))
    rows = []
    for batch_id, *values in cur.fetchall():
        rows.append((batch_id, *(v.isoformat() if col == 'log_date' else v for col, v in zip(cols, values))))
    return sorted(rows)


def write_q1():
    cfg = config.load_config(DEFAULT_CONFIG)
    ref = expected(raw_lines([str(p) for p in official_files(cfg)]))
    path = WHOLE / 'q1_daily_traffic.csv'
    with path.open('w', newline='', encoding='utf-8') as fh:
        writer = csv.writer(fh, lineterminator='\n')
        writer.writerow(['log_date', 'status_code', 'request_count', 'total_bytes'])
        for date, status, count, size in ref['q1']:
            writer.writerow([date.isoformat(), status, count, size])
    print(f"Wrote {path}: {len(ref['q1'])} date/status groups over {ref['records']:,} records")


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--run-id', type=int, nargs='*', default=[])
    ap.add_argument('--write-q1', action='store_true')
    ap.add_argument('--no-exports', action='store_true', help='skip the Phase 1 per-batch comparison')
    args = ap.parse_args()
    if args.write_q1:
        write_q1()
    if not args.run_id:
        return
    conn = db.connect(config.load_config(DEFAULT_CONFIG))
    failed = False
    try:
        with conn.cursor() as cur:
            for run_id in args.run_id:
                cur.execute('SELECT pipeline_name, batch_size_config FROM runs WHERE run_id=%s', (run_id,))
                pipeline, size = cur.fetchone()
                for key, name in FILES.items():
                    table, cols = db.TABLES[key]
                    path = WHOLE / f'{name}.csv'
                    if not path.exists():
                        print(f'SKIP run {run_id} final {key}: {path.name} missing')
                        continue
                    want = sorted(norm(r, cols) for r in read_csv(path))
                    got = sorted(tuple(r[1:]) for r in db_rows(cur, table, cols, run_id, 'final'))
                    ok = want == got
                    failed |= not ok
                    print(f"{'PASS' if ok else 'FAIL'} run {run_id} ({pipeline}) final {key} == whole_period/{path.name} ({len(got)} rows)")
                if args.no_exports or size != 1000000 or pipeline not in ('mongo', 'hive'):
                    continue
                for key, name in FILES.items():
                    table, cols = db.TABLES[key]
                    archived = [r for r in read_csv(EXPORTS / f'{name}.csv') if r['pipeline_name'] == pipeline]
                    want = sorted((int(r['batch_id']), *norm(r, cols)) for r in archived)
                    got = db_rows(cur, table, cols, run_id, 'batch')
                    ok = want == got
                    failed |= not ok
                    print(f"{'PASS' if ok else 'FAIL'} run {run_id} ({pipeline}) per-batch {key} == Phase 1 export ({len(got)} rows)")
    finally:
        conn.close()
    if failed:
        raise SystemExit(1)


if __name__ == '__main__':
    main()
