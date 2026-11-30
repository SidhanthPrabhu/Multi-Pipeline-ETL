import contextlib
import io
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

from nasa_etl.main import iter_batches
from nasa_etl.pipelines import get_pipeline
from nasa_etl.pipelines.base import BasePipeline
from nasa_etl.verification.reference import expected, edge_lines
from nasa_etl import report

ROOT = Path(__file__).resolve().parents[1]


class CoreTests(unittest.TestCase):
    def test_batches_preserve_raw_content_and_span_files(self):
        with tempfile.TemporaryDirectory() as temp:
            a, b = Path(temp) / 'a', Path(temp) / 'b'
            a.write_bytes(b'one\x00\x01\xff\t\r\n\n')
            b.write_bytes(b'three\nfour')
            self.assertEqual(list(iter_batches([a, b], 3)),
                             [(1, ['one\x00\x01\xff\t', '', 'three']), (2, ['four'])])
            self.assertEqual(list(iter_batches([], 2)), [])
            with self.assertRaises(ValueError):
                list(iter_batches([a], 0))

    def test_cli_rejects_invalid_limits_before_connections(self):
        for flag, value in [('-b', '0'), ('-b', '-1'), ('--max-batches', '0')]:
            p = subprocess.run([sys.executable, '-m', 'nasa_etl', '-p', 'mongo', flag, value],
                               capture_output=True, text=True)
            self.assertEqual(p.returncode, 2, p.stderr)
            self.assertIn('must be >= 1', p.stderr)

    def test_menu_selects_each_pipeline_and_reprompts(self):
        from nasa_etl.main import choose_pipeline
        sink = io.StringIO()
        for answer, name in [('1', 'pig'), ('2', 'mapreduce'), ('3', 'mongo'), ('4', 'hive'), (' Hive ', 'hive')]:
            self.assertEqual(choose_pipeline(lambda _: answer, sink), name)
        answers = iter(['0', 'spark', '5', 'mongo'])
        self.assertEqual(choose_pipeline(lambda _: next(answers), sink), 'mongo')
        self.assertIn('Please enter 1-4', sink.getvalue())

    def test_menu_quit_and_descriptions(self):
        from nasa_etl.main import choose_pipeline
        sink = io.StringIO()
        with self.assertRaises(EOFError):
            choose_pipeline(lambda _: 'q', sink)
        self.assertIn('Hadoop MapReduce', sink.getvalue())
        self.assertIn('aggregation pipelines', sink.getvalue())

    def test_wizard_asks_only_for_missing_options(self):
        import argparse
        from nasa_etl import ui
        with tempfile.TemporaryDirectory() as tmp:
            a, b = Path(tmp, 'jul'), Path(tmp, 'aug')
            a.write_text('x\n')
            b.write_text('y\n')
            sink = io.StringIO()
            # nothing given: data=2 (aug only), batch size '5,000', scope=2 (full), confirm=default
            answers = iter(['2', '5,000', '2', ''])
            args = argparse.Namespace(pipeline='mongo', input=None, batch_size=None, max_batches=None, yes=False)
            self.assertTrue(ui.ask_run_options(args, [str(a), str(b)], 100000, lambda _: next(answers), sink))
            self.assertEqual((args.input, args.batch_size, args.max_batches), ([str(a)], 5000, None))
            self.assertIn('Ready to run', sink.getvalue())
            # everything given on the command line + --yes: no question at all
            args = argparse.Namespace(pipeline='pig', input=['x'], batch_size=10, max_batches=2, yes=True)
            self.assertTrue(ui.ask_run_options(args, [str(a), str(b)], 100000, lambda _: self.fail('asked'), sink))
            # defaults on Enter, invalid batch size re-prompts, 'n' declines
            answers = iter(['', 'abc', '', '', 'n'])
            args = argparse.Namespace(pipeline='hive', input=None, batch_size=None, max_batches=None, yes=False)
            self.assertFalse(ui.ask_run_options(args, [str(a), str(b)], 100000, lambda _: next(answers), sink))
            self.assertEqual((args.input, args.batch_size, args.max_batches), (None, 100000, 2))

    def test_batch_progress_silent_when_redirected_and_live_on_terminal(self):
        import time
        from nasa_etl.ui import BatchProgress

        class Tty(io.StringIO):
            def isatty(self):
                return True

        quiet = io.StringIO()
        p = BatchProgress(2, quiet)
        p.start_batch(1)
        p.finish_batch(1, 10, 1, 0.5)
        p.close()
        self.assertFalse(p.live)
        self.assertEqual(quiet.getvalue(), '')            # no control characters in redirected output

        tty = Tty()
        p = BatchProgress(2, tty, interval=0.01)
        p.start_batch(1)
        time.sleep(0.1)
        p.finish_batch(1, 10000, 3, 0.5)
        p.start_batch(2)
        time.sleep(0.05)
        p.close()                                         # error mid-batch: no thread left running
        text = tty.getvalue()
        self.assertIn('processing...', text)
        self.assertIn('[OK] Batch 1/2', text)
        self.assertIn('10,000 records, 3 malformed', text)
        self.assertIsNone(p._thread)

    def test_app_menu_survives_errors_and_quits(self):
        from unittest.mock import patch
        from nasa_etl import app

        def broken(_cfg):
            raise RuntimeError('connection refused')

        sink = io.StringIO()
        # invalid choice, then 'List recent runs' (database down), Enter to return, then quit
        answers = iter(['9', '3', '', 'q'])
        with patch.object(app, '_connect', broken):
            self.assertEqual(app.main_menu('cfg', lambda _: next(answers), sink), 0)
        text = sink.getvalue()
        self.assertIn('Main menu', text)
        self.assertIn('NOT reachable', text)
        self.assertIn('Please enter a number from 1 to', text)
        self.assertIn('Goodbye', text)

    def test_app_cancelled_pipeline_returns_to_menu(self):
        from unittest.mock import patch
        from nasa_etl import app
        sink = io.StringIO()
        answers = iter(['1', '', 'q'])               # Run a pipeline -> cancelled, Enter, quit
        from contextlib import nullcontext
        with (patch.object(app, '_status_line', lambda _c: 'status'),
              patch.object(app, '_connect', lambda c: nullcontext(object())),
              patch('nasa_etl.main.launch', side_effect=SystemExit('Cancelled. Nothing was run.'))):
            self.assertEqual(app.main_menu('cfg', lambda _: next(answers), sink), 0)
        self.assertIn('Cancelled. Nothing was run.', sink.getvalue())

    def test_explain_gives_actionable_messages(self):
        import psycopg2
        from nasa_etl.app import explain
        self.assertIn('Cannot reach PostgreSQL', explain(psycopg2.OperationalError('connection refused\nmore')))
        self.assertIn('connection refused', explain(psycopg2.OperationalError('connection refused\nmore')))
        self.assertIn('not found: x.log', explain(FileNotFoundError(2, 'No such file', 'x.log')))
        long = explain(RuntimeError('\n'.join(f'line {i}' for i in range(30))))
        self.assertTrue(long.startswith('RuntimeError: line 0'))
        self.assertIn('22 more lines', long)
        self.assertEqual(explain(KeyError()), 'KeyError')

    def test_engine_commands_never_read_the_terminal(self):
        from unittest.mock import patch, MagicMock
        from nasa_etl.pipelines import hadoop_common
        done = MagicMock(returncode=0, stdout='out', stderr='')
        with tempfile.TemporaryDirectory() as tmp, patch.object(hadoop_common.subprocess, 'run', return_value=done) as run:
            hadoop_common.run_logged(['echo', 'x'], Path(tmp) / 'log', 5, {}, tmp, 'test')
        self.assertIs(run.call_args.kwargs['stdin'], hadoop_common.subprocess.DEVNULL)

    def test_run_checks_the_database_before_asking_questions(self):
        from unittest.mock import patch
        import psycopg2
        from nasa_etl import app

        def down(_cfg):
            raise psycopg2.OperationalError('connection refused')

        sink = io.StringIO()
        answers = iter(['1', '', 'q'])
        with (patch.object(app, '_status_line', lambda _c: 'status'), patch.object(app, '_connect', down),
              patch('nasa_etl.main.launch', side_effect=AssertionError('asked questions with the database down'))):
            self.assertEqual(app.main_menu('cfg', lambda _: next(answers), sink), 0)
        self.assertIn('Cannot reach PostgreSQL', sink.getvalue())
        self.assertNotIn('AssertionError', sink.getvalue())

    def test_batch_size_prompt_rejects_values_postgres_cannot_store(self):
        from nasa_etl import ui
        answers = iter(['99999999999', '0', '-3', '5'])
        self.assertEqual(ui._ask_positive_int(lambda _: next(answers), io.StringIO(), 'p', 100), 5)

    def test_compare_validates_run_ids(self):
        from contextlib import nullcontext
        from unittest.mock import patch
        from nasa_etl import app
        sink = io.StringIO()
        answers = iter(['9 abc', '5 5', '5 99', '5 7', '5 6', 'q'])
        states = [(5, 'completed'), (6, 'completed'), (7, 'failed')]

        def fake_query(conn, sql, params=()):
            return [], [s for s in states if s[0] in params[0]]

        compared = []
        with (patch.object(app, '_connect', lambda c: nullcontext(object())),
              patch.object(app, '_show_recent', lambda *a, **k: [1]),
              patch.object(app, '_suggest_compare', lambda c: []),
              patch.object(app, '_query', fake_query),
              patch.object(app, '_compare', lambda conn, ids, out: compared.append(ids))):
            app.do_compare('cfg', lambda _: next(answers), sink)
        text = sink.getvalue()
        self.assertIn('not run IDs: abc', text)
        self.assertIn('at least two different', text)
        self.assertIn('not found: 99', text)
        self.assertIn('7 (failed)', text)
        self.assertEqual(compared, [[5, 6]])

    def test_run_all_continues_after_one_engine_fails(self):
        from contextlib import nullcontext
        from unittest.mock import patch
        from nasa_etl import app, ui
        sink = io.StringIO()
        calls = []

        def fake_launch(args, error):
            calls.append(args.pipeline)
            if args.pipeline == 'pig':
                raise RuntimeError('boom')
            return len(calls)

        with (patch('nasa_etl.main.launch', fake_launch),
              patch.object(ui, 'ask_run_options', lambda *a, **k: True),
              patch.object(app, '_default_files', lambda c: []),
              patch.object(app, '_default_batch', lambda c: 10),
              patch.object(app, '_connect', lambda c: nullcontext(object())),
              patch.object(app, '_query', lambda conn, sql, params=(): (['run_id'], [(2,), (3,), (4,)])),
              patch.object(app.report, 'table', lambda *a, **k: None),
              patch.object(app, '_compare', lambda conn, ids, out: sink.write(f'COMPARED {ids}\n'))):
            app.do_all('cfg', lambda _: '', sink)
        self.assertEqual(calls, ['pig', 'mapreduce', 'mongo', 'hive'])
        self.assertIn('Apache Pig FAILED: RuntimeError: boom', sink.getvalue())
        self.assertIn('COMPARED [2, 3, 4]', sink.getvalue())

    def test_psql_menu_keeps_password_off_the_command_line(self):
        from unittest.mock import patch, MagicMock
        from nasa_etl import app
        sink = io.StringIO()
        with patch.object(app.shutil, 'which', lambda _n: None):          # psql not installed
            answers = iter(['3', 'q'])
            app.do_psql('cfg', lambda _: next(answers), sink)
        self.assertIn('psql client is not installed', sink.getvalue())

        cfg = {'postgres': {'host': 'localhost', 'port': '55432', 'dbname': 'db', 'user': 'u', 'password': "S3cret'x"}}
        run = MagicMock(return_value=MagicMock(returncode=0))
        sink = io.StringIO()
        with (patch.object(app.shutil, 'which', lambda _n: '/usr/bin/psql'),
              patch.object(app.cfgmod, 'load_config', lambda _p: cfg),
              patch.object(app.subprocess, 'run', run)):
            answers = iter(['3', '1', 'q'])                               # ready-made query, then the prompt
            app.do_psql('cfg', lambda _: next(answers), sink)
        for call in run.call_args_list:
            self.assertNotIn('S3cret', ' '.join(call.args[0]))
            self.assertEqual(call.kwargs['env']['PGPASSWORD'], "S3cret'x")
            self.assertEqual(call.kwargs['env']['PGPORT'], '55432')
        self.assertNotIn('S3cret', sink.getvalue())
        self.assertIn('SELECT run_id, pipeline_name, status', run.call_args_list[0].args[0][-1])
        self.assertEqual(run.call_args_list[1].args[0], ['/usr/bin/psql', '-P', 'pager=off'])

    def test_no_pipeline_without_terminal_exits_2(self):
        p = subprocess.run([sys.executable, '-m', 'nasa_etl'], stdin=subprocess.DEVNULL,
                           capture_output=True, text=True, cwd=ROOT)
        self.assertEqual(p.returncode, 2, p.stderr)
        self.assertIn('--pipeline is required', p.stderr)

    def test_raw_chunk_round_trips_exact_bytes(self):
        from nasa_etl.pipelines.hadoop_common import write_raw_chunk
        raw = [b'a \xff b', b'cr\rinside', b'', b'\x80\x01 tab\t', b'no final newline']
        lines = [b.decode('latin-1') for b in raw]
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / 'chunk'
            self.assertEqual(write_raw_chunk(path, lines), len(raw))
            self.assertEqual(path.read_bytes(), b'\n'.join(raw) + b'\n')
            self.assertEqual(path.read_bytes().split(b'\n')[:-1], raw)

    def test_hadoop_env_pins_java_conf_and_heap(self):
        from nasa_etl.pipelines.hadoop_common import hadoop_env
        env = hadoop_env({'_base_dir': '/proj'}, 512)
        self.assertEqual(env['HADOOP_CONF_DIR'], '/proj/work/hadoop-conf')
        self.assertEqual((env['TZ'], env['HADOOP_CLIENT_OPTS'], env['PIG_HEAPSIZE']), ('UTC', '-Xmx512m', '512'))

    def test_all_four_pipelines_resolve_to_pipeline_classes(self):
        import importlib
        from nasa_etl.pipelines import REGISTRY, pipeline_target
        self.assertEqual(set(REGISTRY), {'hive', 'mongo', 'pig', 'mapreduce'})
        for name in REGISTRY:
            module, cls = pipeline_target(name, {}).split(':')
            self.assertTrue(issubclass(getattr(importlib.import_module(module), cls), BasePipeline), name)

    def test_config_skips_engine_sections_that_were_not_requested(self):
        from nasa_etl import config
        with mock.patch.dict(os.environ), mock.patch.object(config, 'load_dotenv', None):
            for var in ('HIVE_HOME', 'PIG_HOME', 'HADOOP_HOME'):
                os.environ.pop(var, None)
            cfg = config.load_config(exclude=('postgres',))
            for section in ('hive', 'mongo', 'pig', 'mapreduce'):
                self.assertNotIn(section, cfg)
            self.assertIn('mongo', config.load_config(engine='mongo', exclude=('postgres',)))
            with self.assertRaisesRegex(ValueError, 'PIG_HOME'):
                config.load_config(engine='pig', exclude=('postgres',))
            with mock.patch.dict(os.environ, {'PIG_HOME': '/p', 'HADOOP_HOME': '/h'}):
                cfg = config.load_config(engine='pig', exclude=('postgres',))
            self.assertEqual(cfg['pig']['home'], '/p')
            self.assertNotIn('hive', cfg)
            self.assertNotIn('mapreduce', cfg)

    def test_cleanup_on_query_failure_and_record_loss(self):
        class Broken(BasePipeline):
            cleaned = False
            def load_batch(self, bid, lines): pass
            def parse_and_count(self, bid): return (1, 0)
            def query_q1(self, bid): raise RuntimeError('query failed')
            def query_q2(self, bid): return []
            def query_q3(self, bid): return []
            def cleanup_batch(self, bid): self.cleaned = True
        p = Broken({})
        with self.assertRaisesRegex(RuntimeError, 'query failed'):
            p.process_batch(1, ['x'])
        self.assertTrue(p.cleaned)
        p.cleaned = False
        with self.assertRaisesRegex(ValueError, 'lost records'):
            p.process_batch(1, ['x', 'y'])
        self.assertTrue(p.cleaned)

    def test_reference_has_known_sample_answers(self):
        r = expected((ROOT / 'data/samples/sample.log').read_text().splitlines())
        self.assertEqual(r['malformed'], 1)
        self.assertEqual(sum(row[2] for row in r['q1']), 4)
        self.assertEqual(sum(row[3] for row in r['q1']), 10230)
        self.assertEqual(r['q3'][0][2:], (0, 4, 0, 0))

    def test_reference_edge_cases_and_top_twenty(self):
        r = expected(edge_lines())
        self.assertEqual(len(edge_lines()), 54)
        self.assertEqual(r['malformed'], 16)
        self.assertEqual(len(r['q2']), 20)
        shared = next(row for row in r['q2'] if row[0] == '/shared')
        self.assertEqual(shared[1:], (7, 50, 2))
        hour = next(row for row in r['q3'] if str(row[0]) == '1995-07-01' and row[1] == 0)
        self.assertEqual(hour[2], 2)
        self.assertEqual(hour[-1], 2)

    def test_empty_tables_render(self):
        with contextlib.redirect_stdout(io.StringIO()) as out:
            report.table('Empty', ['a', 'b'], [])
        self.assertIn('Empty', out.getvalue())


if __name__ == '__main__':
    unittest.main()
