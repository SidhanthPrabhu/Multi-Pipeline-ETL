"""Optional real PostgreSQL regression checks (run after setup)."""
from decimal import Decimal
import os
import unittest

from nasa_etl import config, db


@unittest.skipUnless(os.environ.get('ETL_TEST_POSTGRES') == '1', 'set ETL_TEST_POSTGRES=1 for database checks')
class PostgresTests(unittest.TestCase):
    def test_average_rounds_once_in_postgres(self):
        conn = db.connect(config.load_config())
        run_id = None
        try:
            run_id = db.create_run(conn, 'test_metadata', 'test', 8, [])
            # Seven full batches of 8 plus a final batch of 1: 57/8 = 7.125.
            db.finish_run(conn, run_id, 1, 8, 57, 0)
            with conn.cursor() as cur:
                cur.execute('SELECT avg_batch_size FROM runs WHERE run_id=%s', (run_id,))
                self.assertEqual(cur.fetchone()[0], Decimal('7.13'))
            db.finish_run(conn, run_id, 0, 0, 0, 0)
            with conn.cursor() as cur:
                cur.execute('SELECT avg_batch_size FROM runs WHERE run_id=%s', (run_id,))
                self.assertEqual(cur.fetchone()[0], Decimal('0.00'))
        finally:
            if run_id is not None:
                with conn, conn.cursor() as cur:
                    cur.execute('DELETE FROM runs WHERE run_id=%s', (run_id,))
            conn.close()
