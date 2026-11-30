#!/usr/bin/env python3
"""Execute selected engines and verify PostgreSQL against an independent oracle."""
import argparse
from datetime import datetime, timezone
from decimal import Decimal, ROUND_HALF_UP
import json
from pathlib import Path
import re
import subprocess
import sys
from urllib.parse import quote

from . import config, db
from .compare_runs import compare, row_diff, snapshot
from .download_data import sha256, TRACES
from .main import iter_batches
from .verification.reference import expected, edge_lines
from .paths import ROOT, DEFAULT_CONFIG


def processed_lines(files, batch_size, max_batches=None):
    """Every line of the batches a run processes, in order (for the dataset-wide oracle)."""
    for bid, lines in iter_batches(files, batch_size, streaming=True):
        yield from lines
        if max_batches and bid >= max_batches:
            return


def check_reference(conn, run_id, files, batch_size, max_batches=None, *, other_runs=()):
    want = {k: [] for k in ('batches', 'q1', 'q2', 'q3')}
    total = malformed = 0
    for bid, lines in iter_batches(files, batch_size, streaming=True):
        ref = expected(lines)
        total += ref['records']
        malformed += ref['malformed']
        want['batches'].append((bid, ref['records'], ref['malformed']))
        for key in ('q1', 'q2', 'q3'):
            want[key].extend((bid, 'batch', *r) for r in ref[key])
        print(f"  reference batch {bid}: {ref['records']:,} records, {ref['malformed']} malformed", flush=True)
        if max_batches and bid >= max_batches:
            break
    count = len(want['batches'])
    if count:
        # Dataset-wide rows: the oracle over every record processed in this run, stored at the last batch id.
        final = expected(processed_lines(files, batch_size, max_batches))
        if final['records'] != total or final['malformed'] != malformed:
            raise AssertionError('Reference totals differ between its batch and final passes')
        for key in ('q1', 'q2', 'q3'):
            want[key].extend((count, 'final', *r) for r in final[key])
    avg = (Decimal(total) / count if count else Decimal(0)).quantize(Decimal('.01'), rounding=ROUND_HALF_UP)
    for current in (run_id, *other_runs):
        actual = snapshot(conn, current)
        for key, rows in want.items():
            if sorted(rows) != actual[key]:
                raise AssertionError(f"Run {current} {key}: {row_diff(rows, actual[key])}")
        if actual['metadata'][:5] != (batch_size, total, malformed, count, avg):
            raise AssertionError(f"Run {current}: bad run metadata {actual['metadata']}")
        print(f"PASS run {current}: every persisted row and batch statistic matches independent reference", flush=True)
    return {'records': total, 'malformed': malformed, 'batches': count,
            'result_rows': {k: len(want[k]) for k in ('q1', 'q2', 'q3')},
            'final_rows': {k: sum(1 for r in want[k] if r[1] == 'final') for k in ('q1', 'q2', 'q3')}}


ENGINES = ('mongo', 'hive', 'pig', 'mapreduce')  # fixed default order


def scenario(name, files, batch_size, cfg_path, out, max_batches=None, engines=ENGINES):
    runs = []
    for engine in engines:
        args = [sys.executable, '-m', 'nasa_etl', '-p', engine, '-b', str(batch_size),
                '--config', str(cfg_path), '--init-db', '--no-report']
        for file in files:
            args += ['-i', str(file)]
        if max_batches:
            args += ['--max-batches', str(max_batches)]
        log = out / f'{name}_{quote(engine, safe="")}.log'
        print(f"Running {name}/{engine}; log: {log}", flush=True)
        with log.open('w') as fh:
            proc = subprocess.run(args, cwd=ROOT, stdout=fh, stderr=subprocess.STDOUT)
        text = log.read_text()
        if proc.returncode:
            raise RuntimeError(f'{name}/{engine} failed; see {log}\n{text[-6000:]}')
        match = re.search(r'done: run_id=(\d+)', text)
        if not match:
            raise RuntimeError(f'No completed run in {log}')
        runs.append(int(match[1]))
    conn = db.connect(config.load_config(cfg_path))
    try:
        if len(runs) > 1:
            compare(conn, *runs)
        result = check_reference(conn, runs[0], files, batch_size, max_batches, other_runs=runs[1:])
        with conn.cursor() as cur:
            cur.execute('SELECT run_id, pipeline_name, runtime_seconds, final_seconds FROM runs WHERE run_id=ANY(%s) ORDER BY run_id', (runs,))
            result['runs'] = [{'run_id': r, 'pipeline': p, 'runtime_seconds': float(t), 'final_seconds': float(f or 0)}
                              for r, p, t, f in cur.fetchall()]
    finally:
        conn.close()
    selection = ['--batch-id', '1'] if name == 'sample' else ['--latest-batch']
    with (out / f'{name}_report.txt').open('w') as fh:
        subprocess.run([sys.executable, '-m', 'nasa_etl.report', '--config', str(cfg_path),
                        '--run-id', str(runs[-1]), *selection, '--max-rows', '20'],
                       stdout=fh, check=True, cwd=ROOT)
    return result


def official_files(cfg):
    files = [(Path(cfg['_base_dir']) / p).resolve() for p in cfg['input']['files']]
    if len(files) != 2:
        raise ValueError('NASA validation requires both official files, July then August')
    for file, info in zip(files, TRACES.values()):
        if not file.is_file() or sha256(file) != info['raw_sha256']:
            raise ValueError(f'Missing, altered or out-of-order NASA input: {file}. Run python -m nasa_etl.download_data')
        archive = file.with_suffix('.gz')
        if archive.is_file() and sha256(archive) != info['gzip_sha256']:
            raise ValueError(f'Archive checksum mismatch: {archive}')
    return files


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    group = ap.add_mutually_exclusive_group(required=True)
    group.add_argument('--sample', action='store_true', help='sample, edge cases and empty inputs')
    group.add_argument('--nasa', action='store_true', help='both official traces, complete by default')
    ap.add_argument('--batch-size', type=int, default=1000000, help='NASA batch size; same for every engine')
    ap.add_argument('--max-batches', type=int, help='optional bounded NASA smoke test')
    ap.add_argument('--config', type=Path, default=DEFAULT_CONFIG)
    ap.add_argument('--engines', nargs='+', default=list(ENGINES), help='pipeline names in execution order')
    a = ap.parse_args()
    if a.batch_size < 1 or (a.max_batches is not None and a.max_batches < 1):
        ap.error('batch size and max batches must be positive')
    cfg_path = a.config.resolve()
    if len(a.engines) != len(set(a.engines)):
        ap.error('engine names must be distinct')
    # Check every requested configuration before the first engine creates a run.
    try:
        for engine in a.engines:
            cfg = config.load_config(cfg_path, engine=engine)
    except ValueError as exc:
        ap.error(str(exc))
    out = ROOT / 'work/validation' / datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')
    out.mkdir(parents=True)
    results = {}
    if a.sample:
        edge = out / 'edge.log'
        edge.write_bytes(('\n'.join(edge_lines()) + '\n').encode('latin-1'))
        # Gregorian century rule: 29 Feb is valid in 1600 and 2000, malformed in 1500 and 1900.
        calendar = out / 'calendar.log'
        calendar.write_text(''.join(
            f'h{year} - - [29/Feb/{year}:00:00:00 -0400] "GET /leap HTTP/1.0" 200 5\n' for year in (1500, 1600, 1900, 2000)))
        empty = out / 'empty.log'
        empty.write_bytes(b'')
        for name, file, size in [('sample', ROOT / 'data/samples/sample.log', 2),
                                 ('edge', edge, 1000), ('edge_batched', edge, 10), ('calendar', calendar, 10), ('empty', empty, 2)]:
            results[name] = scenario(name, [file], size, cfg_path, out, engines=a.engines)
    else:
        files = official_files(cfg)
        results['nasa'] = scenario('nasa', files, a.batch_size, cfg_path, out, a.max_batches, a.engines)
    (out / 'results.json').write_text(json.dumps(results, indent=2) + '\n')
    print(f'ALL CHECKS PASSED. Results: {out / "results.json"}', flush=True)


if __name__ == '__main__':
    main()
