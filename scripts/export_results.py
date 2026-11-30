#!/usr/bin/env python3
"""Export complete PostgreSQL run metadata and Q1-Q3 snapshots as readable CSV."""
import argparse
import csv
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from nasa_etl import config, db
from nasa_etl.paths import DEFAULT_CONFIG


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--run-id', type=int, action='append', required=True)
    parser.add_argument('--config', type=Path, default=DEFAULT_CONFIG)
    parser.add_argument('--output', type=Path, default=ROOT / 'results/export')
    args = parser.parse_args()
    conn = db.connect(config.load_config(args.config))
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT run_id FROM runs WHERE run_id=ANY(%s) AND status='completed'", (args.run_id,))
            if {r[0] for r in cur.fetchall()} != set(args.run_id):
                raise ValueError('Every requested run must exist and be completed')
            args.output.mkdir(parents=True, exist_ok=True)
            tables = {'runs': ('*', 'run_id'), 'batches': ('*', 'run_id, batch_id')}
            for table, cols in db.TABLES.values():
                tables[table] = ('pipeline_name, run_id, batch_id, result_scope, recorded_at, ' + ', '.join(cols),
                                 'run_id, batch_id, result_scope, id')
            for table, (columns, order) in tables.items():
                cur.execute(f'SELECT {columns} FROM {table} WHERE run_id=ANY(%s) ORDER BY {order}', (args.run_id,))
                path = args.output / f'{table}.csv'
                with path.open('w', encoding='utf-8', newline='') as fh:
                    writer = csv.writer(fh, lineterminator='\n')
                    headers = [col[0] for col in cur.description]
                    writer.writerow(headers)
                    if table == 'runs' and 'input_paths' in headers:
                        index = headers.index('input_paths')
                        for row in cur:
                            paths = row[index]
                            writer.writerow((*row[:index], json.dumps(paths) if paths is not None else None, *row[index + 1:]))
                    else:
                        writer.writerows(cur)
                print(f'Exported {path}')
    finally:
        conn.close()


if __name__ == '__main__':
    main()
