"""Hive pipeline (local mode, embedded Derby). Python only writes raw chunk files,
launches queries.hql, and reads back the result files. Parsing happens in HiveQL."""
import base64
import fcntl
import shutil
from pathlib import Path
from uuid import uuid4

from .base import BasePipeline
from .hadoop_common import SEP, check_java8, hadoop_env, read_delimited, run_logged


class HivePipeline(BasePipeline):
    name = "hive"
    stream_input = True

    def setup(self):
        h = self.cfg["hive"]
        base = Path(self.cfg["_base_dir"])
        root = (base / self.cfg.get("work_dir", "work")).resolve()
        root.mkdir(parents=True, exist_ok=True)
        self.lock = (root / "hive.lock").open("a")
        try:
            fcntl.flock(self.lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise RuntimeError("Another Hive run is using the embedded Derby metastore. Wait for it to finish.")
        self.work = root / "hive" / uuid4().hex
        self.work.mkdir(parents=True, exist_ok=True)
        self.table = f"parsed_{uuid4().hex}"   # run-scoped; dropped at teardown
        self.table_created = False
        self.cmd = list(h["cmd"])
        self.hql = (base / h.get("hql_file", "nasa_etl/pipelines/queries.hql")).resolve()
        if not self.cmd or not shutil.which(self.cmd[0]):
            raise RuntimeError("Hive beeline not found. Run bash scripts/setup_wsl.sh and check HIVE_HOME in .env.")
        self.env = hadoop_env(self.cfg, int(h.get("heap_mb", 768)))
        check_java8(self.env)
        self.timeout = int(h.get("timeout_seconds", 1800))
        self._res = {}
        self.failed = False

    def load_batch(self, batch_id, lines):
        self.chunk = self.work / f"chunk_{batch_id}.txt"
        self.out = self.work / f"out_{batch_id}"
        shutil.rmtree(self.out, ignore_errors=True)
        # Hadoop TextInputFormat splits at bare CR as well as LF. Frame whole
        # records for transport and let Hive decode them before field parsing.
        count = 0
        with self.chunk.open("wb") as fh:
            for line in lines:
                fh.write(base64.b64encode(line.encode("latin-1")) + b"\n")
                count += 1
        return count

    def parse_and_count(self, batch_id):
        hql_content = self.hql.read_text(encoding="utf-8")
        chunk_path_str = self._literal(self.chunk.resolve())
        out_dir_str = self._literal(self.out.resolve())
        hql_content = hql_content.replace("${hivevar:chunk_path}", chunk_path_str)
        hql_content = hql_content.replace("${hivevar:out_dir}", out_dir_str)
        hql_content = hql_content.replace("${hivevar:parsed_table}", self.table)
        hql_content = hql_content.replace("${hivevar:batch_id}", str(int(batch_id)))
        self.table_created = True
        temp_hql = self.work / f"run_{batch_id}.hql"
        temp_hql.write_text(hql_content, encoding="utf-8")
        args = self.cmd + ["-f", str(temp_hql)]
        log_path = self.work / f"batch_{batch_id}.log"
        output = run_logged(args, log_path, self.timeout, self.env, self.work, f"Hive (batch {batch_id})")
        try:
            self._res = {q: self._read(q) for q in ("stats", "q1", "q2", "q3")}
        except RuntimeError as exc:
            raise RuntimeError(f"{exc}; full log: {log_path}\n{output[-5000:]}") from exc
        if len(self._res["stats"]) != 1 or len(self._res["stats"][0]) != 2:
            raise RuntimeError(f"Hive did not produce valid batch counts; see {log_path}")
        total, malformed = self._res["stats"][0]
        return int(total), int(malformed)

    @staticmethod
    def _literal(path):
        return str(path).replace("\\", "\\\\").replace("'", "\\'")

    def _read(self, sub):
        return read_delimited(self.out / sub)

    def finalize(self, last_batch_id):
        try:
            return self._finalize()
        except BaseException:
            self.failed = True  # keep the final.hql diagnostics
            raise

    def _finalize(self):
        """Dataset-wide Q1-Q3 in HiveQL over the partitioned table of every batch."""
        text = (self.hql.parent / "final.hql").read_text(encoding="utf-8")
        final_out = self.work / "out_final"
        shutil.rmtree(final_out, ignore_errors=True)
        text = text.replace("${hivevar:out_dir}", self._literal(final_out.resolve()))
        text = text.replace("${hivevar:parsed_table}", self.table)
        script = self.work / "final.hql"
        script.write_text(text, encoding="utf-8")
        log_path = self.work / "final.log"
        output = run_logged(self.cmd + ["-f", str(script)], log_path, self.timeout, self.env, self.work,
                            "Hive (final)")
        try:
            return tuple(read_delimited(final_out / q) for q in ("q1", "q2", "q3"))
        except RuntimeError as exc:
            raise RuntimeError(f"{exc}; full log: {log_path}\n{output[-5000:]}") from exc

    def query_q1(self, batch_id): return self._res["q1"]
    def query_q2(self, batch_id): return self._res["q2"]
    def query_q3(self, batch_id): return self._res["q3"]

    def cleanup_batch(self, batch_id):
        if hasattr(self, "out"):
            shutil.rmtree(self.out, ignore_errors=True)
        if hasattr(self, "chunk"):
            self.chunk.unlink(missing_ok=True)

    def _drop_table(self):
        script = self.work / "drop.hql"
        script.write_text(f"DROP TABLE IF EXISTS {self.table};\n", encoding="utf-8")
        run_logged(self.cmd + ["-f", str(script)], self.work / "drop.log", self.timeout, self.env,
                   self.work, "Hive (drop)")

    def teardown(self):
        try:
            if getattr(self, "table_created", False) and not getattr(self, "failed", False):
                self._drop_table()
        finally:
            self._remove_work()

    def _remove_work(self):
        try:
            if hasattr(self, "work") and not getattr(self, "failed", False):
                shutil.rmtree(self.work)
        finally:
            if hasattr(self, "lock"):
                self.lock.close()

    def process_batch(self, batch_id, lines):
        try:
            return super().process_batch(batch_id, lines)
        except BaseException:
            self.failed = True  # Preserve the HQL and beeline diagnostics.
            raise
