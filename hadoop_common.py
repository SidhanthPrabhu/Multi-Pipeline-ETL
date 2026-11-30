"""Helpers shared by the Hadoop-family engines (Hive, Pig, MapReduce).

Nothing here parses log fields. It frames input chunks, builds one identical
subprocess environment for all three engines, and reads their delimited output."""
import os
import shutil
import subprocess
from pathlib import Path
from uuid import uuid4

from .base import BasePipeline

SEP = "\x01"  # field delimiter used by Hive, PigStorage and the MapReduce writer


def write_raw_chunk(path, lines):
    """Write the exact original bytes of each line followed by LF. Lines arrive as
    Latin-1 strings (the controller decodes bytes 1:1), so this is lossless. The
    missing final newline of Jul95 is handled because LF is always appended."""
    count = 0
    with Path(path).open("wb") as fh:
        for line in lines:
            fh.write(line.encode("latin-1"))
            fh.write(b"\n")
            count += 1
    return count


def read_delimited(directory):
    """Read non-null result columns verbatim, including literal backslashes."""
    directory = Path(directory)
    if not directory.is_dir():
        raise RuntimeError(f"Missing engine output directory: {directory}")
    rows = []
    for p in sorted(directory.glob("*")):
        if not p.is_file() or p.name.startswith((".", "_")):
            continue
        with open(p, encoding="utf-8", errors="replace", newline="\n") as fh:
            for line in fh:
                line = line.rstrip("\n")
                if line:
                    rows.append(tuple(line.split(SEP)))
    return rows


def hadoop_env(cfg, heap_mb=768):
    """Subprocess environment: Java 8 first, project-owned HADOOP_CONF_DIR, UTC and an
    identical JVM heap for every Hadoop-family engine."""
    env = os.environ.copy()
    java = env.get("JAVA_HOME")
    if java:
        env["PATH"] = f"{java}/bin{os.pathsep}{env.get('PATH', '')}"
    conf = (Path(cfg["_base_dir"]) / cfg.get("hadoop_conf_dir", "work/hadoop-conf")).resolve()
    env["HADOOP_CONF_DIR"] = str(conf)
    env["TZ"] = "UTC"
    env["HADOOP_CLIENT_OPTS"] = f"-Xmx{heap_mb}m"
    env["PIG_HEAPSIZE"] = str(heap_mb)
    return env


def check_java8(env):
    """Fail early with a clear message instead of a Hive/Pig stack trace."""
    java = Path(env.get("JAVA_HOME", "")) / "bin" / "java"
    if not java.is_file():
        raise RuntimeError("JAVA_HOME does not point to a Java 8 installation. Run: source scripts/env.sh")
    out = subprocess.run([str(java), "-version"], capture_output=True, text=True, env=env)
    if 'version "1.8.' not in out.stderr:
        raise RuntimeError("Hive, Pig and MapReduce need Java 8 here. Run: source scripts/env.sh "
                           f"(found: {out.stderr.splitlines()[0] if out.stderr else 'unknown'})")
    conf = Path(env["HADOOP_CONF_DIR"])
    if not (conf / "core-site.xml").is_file():
        raise RuntimeError(f"Hadoop conf dir {conf} is missing. Run: source scripts/env.sh "
                           "or python scripts/manage.py configure")


def run_logged(cmd, log_path, timeout, env, cwd, label):
    """Run an engine command, write its combined output to log_path and raise with the
    log tail on failure. Returns the combined output."""
    # stdin=DEVNULL: an engine (beeline, Pig, Hadoop) must never read or reconfigure the user's terminal,
    # otherwise keys typed during a run are swallowed and the application's prompts break afterwards.
    proc = subprocess.run([str(c) for c in cmd], env=env, capture_output=True, text=True,
                          errors="replace", timeout=timeout, cwd=cwd, stdin=subprocess.DEVNULL)
    output = proc.stdout + "\n" + proc.stderr
    Path(log_path).write_text(output, encoding="utf-8")
    if proc.returncode != 0:
        raise RuntimeError(f"{label} failed; full log: {log_path}\n{output[-5000:]}")
    return output


class ChunkPipeline(BasePipeline):
    """Shared flow of the local-mode Hadoop-family engines that read a raw LF-delimited chunk and
    write stats/q1/q2/q3 as \\x01-delimited text (Pig and MapReduce). Subclasses only set
    `section`, `prepare()` and `command()`."""
    stream_input = True
    section = ""

    def setup(self):
        s = self.cfg[self.section]
        base = Path(self.cfg["_base_dir"])
        root = (base / self.cfg.get("work_dir", "work")).resolve()
        self.work = root / self.name / uuid4().hex
        self.work.mkdir(parents=True, exist_ok=True)
        self.env = hadoop_env(self.cfg, int(s.get("heap_mb", 768)))
        check_java8(self.env)
        self.timeout = int(s.get("timeout_seconds", 1800))
        self._res = {}
        self.failed = False
        self.prepare(s, base)

    def prepare(self, section, base):
        """Resolve engine-specific paths and fail early if something is missing."""

    def command(self, batch_id):
        raise NotImplementedError

    def final_command(self, final_out):
        raise NotImplementedError

    def finalize(self, last_batch_id):
        """Dataset-wide Q1-Q3 by the engine's own final script over every kept batch."""
        final_out = self.work / "out_final"
        shutil.rmtree(final_out, ignore_errors=True)
        log_path = self.work / "final.log"
        try:
            output = run_logged(self.final_command(final_out), log_path, self.timeout, self.env,
                                self.work, f"{self.name} (final)")
            try:
                return tuple(read_delimited(final_out / q) for q in ("q1", "q2", "q3"))
            except RuntimeError as exc:
                raise RuntimeError(f"{exc}; full log: {log_path}\n{output[-5000:]}") from exc
        except BaseException:
            self.failed = True
            raise

    def load_batch(self, batch_id, lines):
        self.chunk = self.work / f"chunk_{batch_id}.txt"
        self.parsed = self.work / "parsed" / f"batch_{batch_id}"
        self.out = self.work / f"out_{batch_id}"
        shutil.rmtree(self.out, ignore_errors=True)
        return write_raw_chunk(self.chunk, lines)

    def parse_and_count(self, batch_id):
        log_path = self.work / f"batch_{batch_id}.log"
        output = run_logged(self.command(batch_id), log_path, self.timeout, self.env, self.work,
                            f"{self.name} (batch {batch_id})")
        try:
            self._res = {q: read_delimited(self.out / q) for q in ("stats", "q1", "q2", "q3")}
        except RuntimeError as exc:
            raise RuntimeError(f"{exc}; full log: {log_path}\n{output[-5000:]}") from exc
        if len(self._res["stats"]) != 1 or len(self._res["stats"][0]) != 2:
            raise RuntimeError(f"{self.name} did not produce valid batch counts; see {log_path}")
        total, malformed = self._res["stats"][0]
        return int(total), int(malformed)

    def query_q1(self, batch_id): return self._res["q1"]
    def query_q2(self, batch_id): return self._res["q2"]
    def query_q3(self, batch_id): return self._res["q3"]

    def cleanup_batch(self, batch_id):
        if hasattr(self, "out"):
            shutil.rmtree(self.out, ignore_errors=True)
        if hasattr(self, "chunk"):
            self.chunk.unlink(missing_ok=True)

    def teardown(self):
        if hasattr(self, "work") and not getattr(self, "failed", False):
            shutil.rmtree(self.work, ignore_errors=True)

    def process_batch(self, batch_id, lines):
        try:
            return super().process_batch(batch_id, lines)
        except BaseException:
            self.failed = True  # keep the chunk's logs for diagnosis
            raise
