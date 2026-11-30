"""MapReduce pipeline (Java MapReduce API, LocalJobRunner on file:///). Python only writes
the raw chunk, launches the job and reads the result files. The Mapper parses each line, a Combiner
adds up partial counts on the map side and the Reducer aggregates Q1-Q3 (see java/nasa/etl/NasaBatchJob.java).

Settings in the `mapreduce:` config section (the defaults are what the experiments used):
  combiner: true      map-side partial aggregation (false only for the combiner on/off equivalence test)
  poll_ms: 100        how often the client checks whether the job finished; Hadoop's default of 5000 ms makes
                      every job wait up to 5 s, which dominated small batches
  map_tasks: 4        mappers that run at the same time in local mode (1 = a single input split, as before)
  split_mb: 32        input split size when map_tasks > 1
  sort_mb: 32         map sort buffer per mapper in MB (Hadoop default 100); keeps parallel mappers inside the shared heap
The answer never depends on these settings; they only change speed and memory."""
from pathlib import Path

from .hadoop_common import ChunkPipeline


class MapReducePipeline(ChunkPipeline):
    name = "mapreduce"
    section = "mapreduce"

    def prepare(self, section, base):
        self.hadoop = Path(section["hadoop"])
        self.jar = (base / section["jar"]).resolve()
        maps = int(section.get("map_tasks", 4))
        self.tuning = ["-D", f"nasa.etl.combiner={str(bool(section.get('combiner', True))).lower()}",
                       "-D", f"mapreduce.client.completion.pollinterval={int(section.get('poll_ms', 100))}"]
        if maps > 1:
            self.tuning += ["-D", f"mapreduce.local.map.tasks.maximum={maps}",
                            "-D", f"nasa.etl.split.bytes={int(float(section.get('split_mb', 32)) * 1048576)}"]
        if section.get("sort_mb", 32 if maps > 1 else 0):
            self.tuning += ["-D", f"mapreduce.task.io.sort.mb={int(section.get('sort_mb', 32))}"]
        if not self.hadoop.is_file():
            raise RuntimeError("Hadoop not found. Run: source scripts/env.sh (HADOOP_HOME) or manage.py configure.")
        if not self.jar.is_file():
            raise RuntimeError(f"Missing {self.jar}. Run: python scripts/manage.py configure (builds the job jar).")

    def command(self, batch_id):
        return [self.hadoop, "jar", self.jar, "nasa.etl.NasaBatchJob", *self.tuning,
                "-D", "fs.defaultFS=file:///", "-D", "mapreduce.framework.name=local",
                "-D", f"hadoop.tmp.dir={self.work / 'tmp'}", self.chunk, self.out, self.parsed]

    def final_command(self, final_out):
        return [self.hadoop, "jar", self.jar, "nasa.etl.NasaFinalJob", *self.tuning,
                "-D", "fs.defaultFS=file:///", "-D", "mapreduce.framework.name=local",
                "-D", f"hadoop.tmp.dir={self.work / 'tmp_final'}", self.work / "parsed", final_out]
