import base64
from contextlib import chdir
from decimal import Decimal
import fcntl
import os
from pathlib import Path
import re
import tarfile
import tempfile
import unittest
import sys
from unittest.mock import MagicMock, patch

from dotenv import dotenv_values

from nasa_etl import config, report
from nasa_etl.compare_runs import row_diff
from nasa_etl.main import iter_batches
from nasa_etl import main as controller
from nasa_etl.pipelines.hive_pipeline import HivePipeline, SEP
from nasa_etl.pipelines.mongo_pipeline import LOG_REGEX, MongoPipeline, cleanup_orphans, staging_directory
from nasa_etl.verification.reference import parse
from scripts import benchmark, manage

ROOT = Path(__file__).resolve().parents[1]


def boundary_records():
    stamp = '[01/Jul/1995:01:02:03 -0400]'
    return [f'host{ch}name id{ch}ent u{ch}ser {stamp} "GET \\N" 404 3'
            for ch in ('\t', '\xa0', '\x1c', '\x1d', '\x1e', '\x1f', '\r')] + [
        f'a - - {stamp} "GET /a\rb" 200 2',
        f'a - - {stamp} "GET /c" 200 2\x85',
        'broken\rrecord', '',
    ]


class ReviewTests(unittest.TestCase):
    def test_reference_uses_ascii_space_between_fields(self):
        parsed = [parse(line) for line in boundary_records()]
        self.assertTrue(all(row is not None for row in parsed[:8]))
        self.assertEqual([row[3] for row in parsed[:7]], [r'\N'] * 7)
        self.assertEqual(parsed[8:], [None] * 3)

    def test_native_regexes_match(self):
        hql = (ROOT / 'nasa_etl/pipelines/queries.hql').read_text()
        pattern = re.search(r"regexp_replace\(raw_line,\s*'([^']+)'", hql)[1]
        self.assertEqual(pattern.replace('\\\\', '\\'), LOG_REGEX)
        pig = (ROOT / 'nasa_etl/pipelines/pig/batch.pig').read_text()
        pattern = re.search(r"REGEX_EXTRACT_ALL\(line,\s*'([^']+)'\)", pig)[1]
        self.assertEqual(pattern.replace('\\\\', '\\'), LOG_REGEX)
        java = (ROOT / 'java/nasa/etl/LogLine.java').read_text()
        literal = re.search(r'REGEX =\s*"(.*)";', java)[1]
        self.assertEqual(re.sub(r'\\(["\\])', r'\1', literal), LOG_REGEX)

    def test_streaming_batch_boundaries_and_hive_transport(self):
        with tempfile.TemporaryDirectory() as tmp:
            a, b = Path(tmp) / 'a', Path(tmp) / 'b'
            a.write_bytes(b'a\rb\n\r\n')
            b.write_bytes(b'\xff\nend\r')
            batches = iter_batches([a, b], 3, streaming=True)
            hive = HivePipeline({})
            hive.work = Path(tmp)
            for (bid, lines), expected in zip(batches, [[b'a\rb', b'', b'\xff'], [b'end\r']], strict=True):
                self.assertEqual(hive.load_batch(bid, lines), len(expected))
                encoded = hive.chunk.read_bytes().split(b'\n')
                self.assertEqual(encoded.pop(), b'')
                self.assertEqual([base64.b64decode(line) for line in encoded], expected)

    def test_hive_result_reader_preserves_literal_null_marker(self):
        with tempfile.TemporaryDirectory() as tmp:
            hive = HivePipeline({})
            hive.out = Path(tmp)
            (hive.out / 'q2').mkdir()
            row = [r'\N', '1', '2', '1']
            (hive.out / 'q2/part-00000').write_text(SEP.join(row) + '\n')
            self.assertEqual(hive._read('q2'), [tuple(row)])

    def test_mongo_batches_consume_one_insert_chunk_at_a_time(self):
        mongo = MongoPipeline({})
        mongo.raw = MagicMock()
        mongo.chunk = 2
        self.assertEqual(mongo.load_batch(7, iter(['a', 'b', 'c'])), 3)
        calls = mongo.raw.insert_many.call_args_list
        self.assertEqual([[d['raw_line'] for d in call.args[0]] for call in calls], [['a', 'b'], ['c']])
        self.assertTrue(all(d['batch_id'] == 7 for call in calls for d in call.args[0]))

    def test_cleanup_skips_active_and_kept_mongo_data(self):
        with tempfile.TemporaryDirectory() as tmp, patch('nasa_etl.pipelines.mongo_pipeline.MongoClient') as client:
            cfg = {'_base_dir': tmp, 'mongo': {'uri': 'mongodb://localhost', 'database': 'test'}}
            directory = staging_directory(cfg)
            directory.mkdir(parents=True)
            active, keep, orphan = (directory / (ch * 32) for ch in 'abc')
            keep.write_text('keep_raw')
            orphan.write_text('drop_raw')
            with active.open('w') as held:
                fcntl.flock(held, fcntl.LOCK_EX)
                held.write('drop_raw')
                held.flush()
                cleanup_orphans(cfg)
            drops = client.return_value.__enter__.return_value['test'].drop_collection
            self.assertCountEqual([c.args[0] for c in drops.call_args_list],
                                  ['parsed_' + keep.name, 'final_' + keep.name, 'parsed_' + orphan.name,
                               'final_' + orphan.name, 'raw_' + orphan.name])
            self.assertEqual(list(directory.iterdir()), [active])

    def test_missing_config_variable_names_only_the_variable(self):
        with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ, {}, clear=True):
            path = Path(tmp) / 'config.yaml'
            path.write_text('cmd: ["secret-prefix-${UNSET_TEST_PATH}/bin"]\n')
            with self.assertRaisesRegex(ValueError, 'UNSET_TEST_PATH') as raised:
                config.load_config(path)
            self.assertNotIn('secret-prefix', str(raised.exception))
            os.environ['UNSET_TEST_PATH'] = 'literal${SECRET_TEXT}'
            self.assertEqual(config.load_config(path)['cmd'], ['secret-prefix-literal${SECRET_TEXT}/bin'])

    def test_setup_generates_private_password_and_preserves_existing(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(manage, 'ROOT', Path(tmp)):
            path = Path(tmp) / '.env'
            (Path(tmp) / '.env.example').write_text('PG_PASSWORD=\n')
            with patch.dict(os.environ, {}, clear=True):
                manage.configure_env()
            first = dotenv_values(path)['PG_PASSWORD']
            self.assertGreaterEqual(len(first), 32)
            self.assertEqual(path.stat().st_mode & 0o777, 0o600)
            with patch.dict(os.environ, {}, clear=True):
                manage.configure_env()
            self.assertEqual(dotenv_values(path)['PG_PASSWORD'], first)

    def test_bad_cached_tool_archive_never_extracts(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(manage, 'ROOT', Path(tmp)):
            target = Path(tmp) / 'work/tools'
            target.mkdir(parents=True)
            (target / 'hadoop-3.3.6.tar.gz').write_bytes(b'bad')
            with patch.dict(os.environ, {}, clear=True), patch.object(tarfile, 'open') as extract:
                with self.assertRaisesRegex(RuntimeError, 'Checksum mismatch'):
                    manage.tool_dir('HADOOP_HOME', 'hadoop-3.3.6', 'unused')
                extract.assert_not_called()
            self.assertFalse((target / 'hadoop-3.3.6').exists())

    def test_report_precision_and_duplicate_diffs(self):
        self.assertEqual(report._fmt(Decimal('0.006732'), 'error_rate'), '0.006732')
        self.assertEqual(report._fmt(Decimal('1.67'), 'avg_batch_size'), '1.67')
        self.assertEqual(report._fmt(Decimal('112.041'), 'runtime_seconds'), '112.041')
        self.assertIn("unexpected=[(1,)]", row_diff([(1,)], [(1,), (1,)]))

    def test_cli_input_uses_cwd_and_config_input_uses_project_root(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            cwd = root / 'caller'
            cwd.mkdir()
            for base in (root, cwd):
                (base / 'log').touch()
            cfg = root / 'config.yaml'
            cfg.write_text('input: {files: [log]}\nbatch: {size: 1}\nhive: {cmd: ["${UNSET_HIVE}"]}\npostgres: {}\n')
            args = ['nasa_etl', '--pipeline', 'mongo', '--config', str(cfg)]
            with (chdir(cwd), patch.object(controller.db, 'connect'), patch.object(controller, 'execute') as execute):
                for flags, expected in [(['-i', 'log'], cwd / 'log'), ([], root / 'log')]:
                    with patch.object(sys, 'argv', [*args, *flags]):
                        controller.main()
                    self.assertEqual(execute.call_args.args[4], [str(expected)])

    def test_benchmark_groups_verified_repeats_and_batch_costs(self):
        trials = [{'batch_size': size, 'runs': [{'pipeline': p, 'runtime_seconds': seconds + delay}
                                                for p, delay in [('mongo', 0), ('hive', 1)]]}
                  for size, seconds in [(2, 10), (2, 12), (5, 6), (5, 8)]]
        summary = benchmark.summarize(trials)
        self.assertEqual(summary[0], {'batch_size': 2, 'pipeline': 'mongo', 'repeats': 2,
                                      'median_seconds': 11, 'min_seconds': 10, 'max_seconds': 12,
                                      'median_batch_only_seconds': 11, 'median_final_seconds': 0})
        costs = benchmark.batch_costs(summary, 5)
        self.assertEqual(costs['mongo'], {'seconds_per_batch': 2, 'seconds_per_record': 1})

    def test_psql_bootstrap_keeps_password_out_of_argv(self):
        password = "quote' slash\\ newline\n dollar$"
        cfg = {'user': 'test', 'dbname': 'test', 'host': 'localhost', 'port': '5432', 'password': password}
        with (patch.dict(os.environ, {'PG_MANAGED': '0'}), patch.object(manage, 'configured_beeline'),
              patch.object(manage, 'ensure_hive_jars'), patch.object(manage, 'pg_config', return_value=cfg),
              patch.object(manage, 'postgres_ready', return_value=True), patch.object(manage, 'mongo_ready', return_value=True),
              patch.object(manage, 'check'), patch.object(manage, 'run') as run,
              patch.object(manage.psycopg2, 'connect', side_effect=[manage.psycopg2.OperationalError(), MagicMock()])):
            manage.start()
        argv = str(run.call_args.args[0])
        self.assertNotIn(password, argv)
        self.assertNotIn(password.encode().hex(), argv)
        self.assertIn(password.encode().hex(), run.call_args.kwargs['input'])
