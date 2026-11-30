"""Opt-in tests for the installed native engines and PostgreSQL."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from decimal import Decimal
import os
from pathlib import Path
import tempfile
import unittest
from uuid import uuid4

import psycopg2
from psycopg2 import sql

from nasa_etl import config, db
from nasa_etl.main import execute
from nasa_etl.paths import SCHEMA
from nasa_etl.pipelines import get_pipeline
from nasa_etl.pipelines.base import BatchResult
from nasa_etl.verification.reference import expected
from nasa_etl.validate import check_reference
from tests.test_review import boundary_records
from types import SimpleNamespace


@unittest.skipUnless(os.environ.get('ETL_TEST_HIVE') == '1', 'set ETL_TEST_HIVE=1 after configuring Hive')
class HiveTests(unittest.TestCase):
    def test_transport_and_derby_lock(self):
        cfg = config.load_config(engine='hive', exclude=('postgres',))
        with tempfile.TemporaryDirectory() as tmp:
            cfg['work_dir'] = tmp
            engine = get_pipeline('hive', cfg)
            contender = get_pipeline('hive', cfg)
            try:
                engine.setup()
                with self.assertRaisesRegex(RuntimeError, 'Another Hive run'):
                    contender.setup()
                records = boundary_records()
                result = engine.process_batch(1, iter(records))
                ref = expected(records)
                self.assertEqual(result.record_count, len(records))
                self.assertEqual(result.malformed_count, ref['malformed'])
                self.assertEqual(result.q2, ref['q2'])
                self.assertEqual(result.q1, [(str(d), *values) for d, *values in ref['q1']])
                for d, h, errors, total, rate, hosts in result.q3:
                    self.assertIn((d, h, errors, total, Decimal(str(rate)).quantize(Decimal('.000001')), hosts),
                                  [(str(day), *vals) for day, *vals in ref['q3']])
                self.assertEqual(len(result.q3), len(ref['q3']))
            finally:
                contender.teardown()
                engine.teardown()
            self.assertEqual(list((Path(tmp) / 'hive').iterdir()), [])


class ChunkEngineChecks:
    """Boundary records (bare CR, bytes above 0x7F, blank, malformed) through a real engine."""
    engine = ''

    def test_boundary_records_match_reference(self):
        cfg = config.load_config(engine=self.engine, exclude=('postgres',))
        with tempfile.TemporaryDirectory() as tmp:
            cfg['work_dir'] = tmp
            pipe = get_pipeline(self.engine, cfg)
            try:
                pipe.setup()
                records = boundary_records()
                result = pipe.process_batch(1, iter(records))
                ref = expected(records)
                self.assertEqual(result.record_count, len(records))
                self.assertEqual(result.malformed_count, ref['malformed'])
                self.assertEqual(result.q2, ref['q2'])
                self.assertEqual(result.q1, [(str(d), *values) for d, *values in ref['q1']])
                self.assertEqual(len(result.q3), len(ref['q3']))
                for d, h, errors, total, rate, hosts in result.q3:
                    self.assertIn((d, h, errors, total, Decimal(str(rate)).quantize(Decimal('.000001')), hosts),
                                  [(str(day), *vals) for day, *vals in ref['q3']])
            finally:
                pipe.teardown()
            self.assertEqual(list((Path(tmp) / self.engine).iterdir()), [])


@unittest.skipUnless(os.environ.get('ETL_TEST_PIG') == '1', 'set ETL_TEST_PIG=1 after running manage.py configure')
class PigTests(ChunkEngineChecks, unittest.TestCase):
    engine = 'pig'


@unittest.skipUnless(os.environ.get('ETL_TEST_MAPREDUCE') == '1', 'set ETL_TEST_MAPREDUCE=1 after running manage.py configure')
class MapReduceTests(ChunkEngineChecks, unittest.TestCase):
    engine = 'mapreduce'


@unittest.skipUnless(os.environ.get('ETL_TEST_INTEGRATION') == '1', 'set ETL_TEST_INTEGRATION=1 for live MongoDB/PostgreSQL')
class DatabaseIntegrationTests(unittest.TestCase):
    def setUp(self):
        self.cfg = config.load_config(engine='mongo')
        self.schema = 'test_nasa_' + uuid4().hex
        self.conn = db.connect(self.cfg)
        self.addCleanup(self.conn.close)
        with self.conn, self.conn.cursor() as cur:
            cur.execute(sql.SQL('CREATE SCHEMA {}').format(sql.Identifier(self.schema)))
        self.addCleanup(self.drop_schema)
        self.select_schema(self.conn)
        db.init_schema(self.conn, SCHEMA)
        self.cfg['mongo']['database'] = self.schema
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.cfg['work_dir'] = self.temp.name
        self.args = SimpleNamespace(init_db=False, max_batches=None, no_report=True)

    def select_schema(self, conn):
        with conn, conn.cursor() as cur:
            cur.execute(sql.SQL('SET search_path TO {}').format(sql.Identifier(self.schema)))

    def drop_schema(self):
        with self.conn, self.conn.cursor() as cur:
            cur.execute(sql.SQL('DROP SCHEMA {} CASCADE').format(sql.Identifier(self.schema)))

    def test_concurrent_mongo_batches_and_failed_run(self):
        file = Path(self.temp.name) / 'sample, with comma.log'
        file.write_bytes(('\n'.join(boundary_records()) + '\n').encode('latin-1'))
        files = [str(file)]

        def run_size(size):
            with closing(db.connect(self.cfg)) as conn:
                self.select_schema(conn)
                rid = execute(conn, get_pipeline('mongo', self.cfg), self.cfg, self.args, files, size)
                check_reference(conn, rid, files, size)
                return rid

        with ThreadPoolExecutor(max_workers=2) as pool:
            ids = list(pool.map(run_size, [3, 20]))
        self.assertEqual(len(set(ids)), 2)
        with self.assertRaises(FileNotFoundError):
            execute(self.conn, get_pipeline('mongo', self.cfg), self.cfg, self.args, [str(file) + '.missing'], 2)
        with self.conn.cursor() as cur:
            cur.execute("SELECT count(*) FROM runs WHERE status='failed'")
            self.assertEqual(cur.fetchone()[0], 1)

    def test_group_uniqueness_and_cascade(self):
        conn = self.conn
        db.init_schema(conn, SCHEMA)
        paths = ['/one, two', '/three']
        rid = db.create_run(conn, 'fixture', 'Q1,Q2,Q3', 1, paths)
        result = BatchResult(1, 1, 0, [('1995-07-01', 200, 1, 0)], [('/a', 1, 0, 1)],
                             [('1995-07-01', 0, 0, 1, 0, 0)])
        db.write_batch(conn, rid, 'fixture', result, 0)
        with conn.cursor() as cur:
            cur.execute('SELECT input_paths FROM runs WHERE run_id=%s', (rid,))
            self.assertEqual(cur.fetchone()[0], paths)
        for table, cols in db.TABLES.values():
            keys = 'pipeline_name, run_id, batch_id, ' + ', '.join(cols)
            with self.assertRaises(psycopg2.IntegrityError), conn, conn.cursor() as cur:
                cur.execute(f'INSERT INTO {table} ({keys}) SELECT {keys} FROM {table} WHERE run_id=%s', (rid,))
        with self.assertRaises(psycopg2.IntegrityError), conn, conn.cursor() as cur:
            cur.execute("UPDATE runs SET status='invalid' WHERE run_id=%s", (rid,))
        with conn, conn.cursor() as cur:
            cur.execute('DELETE FROM runs WHERE run_id=%s', (rid,))
            for table in ['batches', *(t for t, _ in db.TABLES.values())]:
                cur.execute(f'SELECT count(*) FROM {table} WHERE run_id=%s', (rid,))
                self.assertEqual(cur.fetchone()[0], 0)
