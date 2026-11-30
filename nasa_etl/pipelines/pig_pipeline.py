"""Pig pipeline (local mode). Python only writes the raw chunk, launches batch.pig and reads
the result files. Parsing, validation, aggregation and ranking all happen in Pig Latin;
the small Java loader only splits the chunk into lines (LF-only, Latin-1)."""
import shutil
from pathlib import Path

from .hadoop_common import ChunkPipeline


class PigPipeline(ChunkPipeline):
    name = "pig"
    section = "pig"

    def prepare(self, section, base):
        home = Path(section["home"])
        self.pig = home / "bin" / "pig"
        self.script = (base / section["script"]).resolve()
        self.queries = self.script.parent / "queries.pig"
        self.final_script = self.script.parent / "final.pig"
        self.jar = (base / section["jar"]).resolve()
        if not self.pig.is_file():
            raise RuntimeError("Pig not found. Run: python scripts/manage.py configure (check PIG_HOME in .env).")
        if not self.jar.is_file():
            raise RuntimeError(f"Missing {self.jar}. Run: python scripts/manage.py configure (builds the loader jar).")
        self.env["PIG_HOME"] = str(home)

    def command(self, batch_id):
        shutil.rmtree(self.parsed, ignore_errors=True)   # STORE fails if the directory exists
        return [self.pig, "-x", "local", "-param", f"jar={self.jar}", "-param", f"chunk={self.chunk}",
                "-param", f"out={self.out}", "-param", f"parsed={self.parsed}",
                "-param", f"queries={self.queries}", self.script]

    def final_command(self, final_out):
        return [self.pig, "-x", "local", "-param", f"parsed={self.work / 'parsed'}",
                "-param", f"out={final_out}", "-param", f"queries={self.queries}", self.final_script]
