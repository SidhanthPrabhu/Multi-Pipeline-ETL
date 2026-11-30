"""MapReduce optimisations (combiner, composite-key secondary sort): the combiner must never change an answer."""
from decimal import Decimal
import os
import tempfile
import unittest

from nasa_etl import config
from nasa_etl.pipelines import get_pipeline
from nasa_etl.verification.reference import expected


def synthetic_lines():
    """40 paths that all tie on request count (the top 20 is decided by the path tie-break), hosts that repeat
    across paths and hours, errors, '-' bytes, a malformed line, several days and hours."""
    lines = []
    for p in range(40):
        for i in range(60):
            host = f"host{(p * 7 + i) % 23}.example.com"
            day = 1 + (i % 3)
            hour = (i * 5 + p) % 24
            status = (200, 404, 500, 302, 200, 200)[i % 6]
            size = "-" if i % 9 == 0 else str(100 + p + i)
            lines.append(f'{host} - - [0{day}/Jul/1995:{hour:02d}:10:00 -0400] "GET /p/{p:02d}.html HTTP/1.0" {status} {size}')
    lines.insert(500, "this is not a log line")
    return lines


@unittest.skipUnless(os.environ.get('ETL_TEST_MAPREDUCE') == '1', 'set ETL_TEST_MAPREDUCE=1 after running manage.py configure')
class CombinerEquivalenceTests(unittest.TestCase):
    def run_engine(self, combiner, **settings):
        cfg = config.load_config(engine='mapreduce', exclude=('postgres',))
        cfg['mapreduce']['combiner'] = combiner
        cfg['mapreduce'].update(settings)
        lines = synthetic_lines()
        with tempfile.TemporaryDirectory() as tmp:
            cfg['work_dir'] = tmp
            pipe = get_pipeline('mapreduce', cfg)
            try:
                pipe.setup()
                batch = pipe.process_batch(1, iter(lines))
                final = pipe.final_results(1)
            finally:
                pipe.teardown()
        return lines, batch, final

    @staticmethod
    def canon(rows):
        return sorted(tuple(str(Decimal(str(c)).quantize(Decimal('.000001'))) if isinstance(c, float) else str(c) for c in r)
                      for r in rows)

    def test_combiner_on_off_and_reference_agree(self):
        lines, on_batch, on_final = self.run_engine(True)
        _, off_batch, off_final = self.run_engine(False)
        ref = expected(lines)
        self.assertEqual(on_batch.record_count, len(lines))
        self.assertEqual(on_batch.malformed_count, ref['malformed'])
        for name in ('q1', 'q2', 'q3'):
            self.assertEqual(self.canon(getattr(on_batch, name)), self.canon(getattr(off_batch, name)), f'batch {name}')
            self.assertEqual(self.canon(getattr(on_final, name)), self.canon(getattr(off_final, name)), f'final {name}')
        # Q2 order is part of the answer: count descending, then path ascending (20 tied paths cut at rank 20)
        self.assertEqual(on_batch.q2, ref['q2'])
        self.assertEqual([r[0] for r in on_batch.q2], [f'/p/{p:02d}.html' for p in range(20)])
        self.assertEqual(self.canon(on_batch.q1), self.canon([(str(d), *v) for d, *v in ref['q1']]))
        self.assertEqual(len(on_batch.q3), len(ref['q3']))
        self.assertEqual(sorted(str(r[0]) + str(r[1]) + str(r[5]) for r in on_batch.q3),
                         sorted(str(d) + str(h) + str(v[-1]) for d, h, *v in ref['q3']))

    def test_parallel_mappers_on_many_small_splits_agree(self):
        """Seven or so splits (about 50 KB each) cut lines mid-way; LF-only record splitting must keep every line whole,
        and the answer must equal the single-split answer, with and without the combiner."""
        lines, single, single_final = self.run_engine(True, map_tasks=1)
        for combiner in (True, False):
            _, many, many_final = self.run_engine(combiner, map_tasks=4, split_mb=0.05, sort_mb=8)
            self.assertEqual(many.record_count, len(lines))
            self.assertEqual(many.malformed_count, single.malformed_count)
            for name in ('q1', 'q2', 'q3'):
                self.assertEqual(self.canon(getattr(many, name)), self.canon(getattr(single, name)), f'{name} combiner={combiner}')
                self.assertEqual(self.canon(getattr(many_final, name)), self.canon(getattr(single_final, name)))
            self.assertEqual(many.q2, single.q2)


if __name__ == '__main__':
    unittest.main()
