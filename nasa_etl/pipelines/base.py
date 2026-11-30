"""Abstract pipeline contract. Every engine must return identical result shapes,
so cross-pipeline equivalence is enforced here (schema + type normalisation)."""
from abc import ABC, abstractmethod
from collections.abc import Sized
from dataclasses import dataclass, field

# (column, python type) -- exact output schemas for the mandatory queries
Q1_SCHEMA = [("log_date", str), ("status_code", int), ("request_count", int), ("total_bytes", int)]
Q2_SCHEMA = [("resource_path", str), ("request_count", int), ("total_bytes", int),
             ("distinct_host_count", int)]
Q3_SCHEMA = [("log_date", str), ("log_hour", int), ("error_request_count", int),
             ("total_request_count", int), ("error_rate", float), ("distinct_error_hosts", int)]

TOP_N = 20


@dataclass
class BatchResult:
    batch_id: int
    record_count: int       # raw lines in the batch (valid + malformed)
    malformed_count: int    # lines the engine's regex could not parse
    q1: list = field(default_factory=list)   # lists of tuples in schema column order
    q2: list = field(default_factory=list)
    q3: list = field(default_factory=list)


@dataclass
class FinalResult:
    """Dataset-wide Q1-Q3 over every valid record of the run (same row shapes as BatchResult)."""
    q1: list = field(default_factory=list)
    q2: list = field(default_factory=list)
    q3: list = field(default_factory=list)


def normalize(rows, schema):
    """Cast engine output to schema types. Pure result-set shaping (no log parsing)."""
    out = []
    for row in rows:
        if len(row) != len(schema):
            raise ValueError(f"Row {row!r} does not match schema {[c for c, _ in schema]}")
        out.append(tuple(None if v is None else typ(v) for v, (_, typ) in zip(row, schema)))
    return out


class BasePipeline(ABC):
    name = "base"
    query_name = "Q1,Q2,Q3"
    stream_input = False  # Opt-in engines return their input count from load_batch.

    def __init__(self, cfg):
        self.cfg = cfg

    # lifecycle hooks (optional)
    def setup(self): ...
    def teardown(self): ...
    def cleanup_batch(self, batch_id): ...

    @abstractmethod
    def load_batch(self, batch_id, lines):
        """Stage raw lines. Streaming engines exhaust the iterable and return its size."""

    @abstractmethod
    def parse_and_count(self, batch_id):
        """Run native regex parse/cast/filter. Return (record_count, malformed_count)."""

    @abstractmethod
    def query_q1(self, batch_id): ...
    @abstractmethod
    def query_q2(self, batch_id): ...
    @abstractmethod
    def query_q3(self, batch_id): ...

    def finalize(self, last_batch_id):
        """Optional. Return (q1, q2, q3) raw rows computed INSIDE the engine over every valid
        record parsed in this run (batches 1..last_batch_id). None = engine has no final step."""
        return None

    def final_results(self, last_batch_id):
        out = self.finalize(last_batch_id)
        if out is None:
            return None
        q1, q2, q3 = out
        return FinalResult(q1=normalize(q1, Q1_SCHEMA), q2=normalize(q2, Q2_SCHEMA),
                           q3=normalize(q3, Q3_SCHEMA))

    def process_batch(self, batch_id, lines):
        """Template method: identical flow for every pipeline."""
        try:
            staged = self.load_batch(batch_id, lines)
            input_count = len(lines) if isinstance(lines, Sized) else staged
            records, malformed = self.parse_and_count(batch_id)
            if records != input_count or not 0 <= malformed <= records:
                raise ValueError(f"Engine lost records: input={input_count}, reported={records}, malformed={malformed}")
            return BatchResult(
                batch_id=batch_id, record_count=records, malformed_count=malformed,
                q1=normalize(self.query_q1(batch_id), Q1_SCHEMA),
                q2=normalize(self.query_q2(batch_id), Q2_SCHEMA),
                q3=normalize(self.query_q3(batch_id), Q3_SCHEMA),
            )
        finally:
            self.cleanup_batch(batch_id)
