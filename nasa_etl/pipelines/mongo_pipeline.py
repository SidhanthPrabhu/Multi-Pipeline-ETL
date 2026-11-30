"""MongoDB pipeline. Python inserts {batch_id, raw_line} docs; the aggregation
pipeline ($regexFind, $toLong, $dateFromParts, ...) does ALL parsing and Q1-Q3."""
from pymongo import MongoClient
import fcntl
import hashlib
from itertools import islice
from pathlib import Path
import re
from uuid import uuid4

from .base import BasePipeline

# Same regex as queries.hql (PCRE here, Java there; constructs used are common to both).
LOG_REGEX = (r'^([^ ]+) [^ ]+ [^ ]+ \[(0[1-9]|[12][0-9]|3[01])/'
             r'(Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)/([1-9][0-9]{3}):'
             r'([01][0-9]|2[0-3]):([0-5][0-9]):([0-5][0-9]) [+-][0-9]{4}\] '
             r'"([A-Z]+) ([^"]*?)(?: (HTTP/[0-9.]+))?" ([0-9]{3})(?: ([0-9]{1,15}|-))?[ ]*\z')

MONTHS = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]


def cap(i):
    """i-th (0-based) capture group of the regex match (null if unmatched)."""
    return {"$arrayElemAt": ["$_c", i]}


def parse_pipeline(batch_id, output="parsed_tmp"):
    """raw_logs(batch) -> parsed_tmp (one doc per raw line, incl. malformed with is_valid=false)."""
    return [
        {"$match": {"batch_id": batch_id}},
        {"$addFields": {"_m": {"$regexFind": {"input": "$raw_line", "regex": LOG_REGEX}}}},
        {"$addFields": {"_c": {"$ifNull": ["$_m.captures", []]}}},
        {"$addFields": {
            "_ts": {"$cond": [
                {"$ne": ["$_m", None]},
                {"$dateFromParts": {
                    "year": {"$toInt": cap(3)},
                    "month": {"$add": [{"$indexOfArray": [MONTHS, cap(2)]}, 1]},
                    "day": {"$toInt": cap(1)},
                    "hour": {"$toInt": cap(4)},
                    "minute": {"$toInt": cap(5)},
                    "second": {"$toInt": cap(6)}}},
                None]},
        }},
        {"$project": {
            "_id": 0,
            "batch_id": 1,
            "host": cap(0),
            "ts": {"$dateToString": {"date": "$_ts", "format": "%Y-%m-%d %H:%M:%S"}},
            "log_date": {"$dateToString": {"date": "$_ts", "format": "%Y-%m-%d"}},
            "log_hour": {"$hour": "$_ts"},
            "http_method": cap(7),
            "resource_path": cap(8),
            "protocol_version": {"$ifNull": [cap(9), None]},
            "status_code": {"$toInt": cap(10)},
            # '-' (or null/missing) bytes => 0 explicitly, before any numeric conversion
            "bytes_transferred": {"$cond": [{"$in": [cap(11), ["-", None]]},
                                            0, {"$toLong": cap(11)}]},
            # reject calendar-impossible dates (e.g. 31/Feb) that $dateFromParts would roll over
            "is_valid": {"$and": [
                {"$ne": ["$_m", None]},
                {"$not": [{"$regexMatch": {"input": "$raw_line", "regex": r"[\x00\x01]"}}]},
                {"$eq": [{"$dateToString": {"date": "$_ts", "format": "%d"}}, cap(1)]}]},
        }},
        {"$out": output},
    ]


VALID = {"$match": {"is_valid": True}}


def staging_directory(cfg):
    # Keep collection ownership scoped to this checkout and connection.
    mongo = cfg["mongo"]
    destination = (mongo["uri"] + "\0" + mongo["database"]).encode()
    return (Path(cfg["_base_dir"]) / cfg.get("work_dir", "work") /
            "mongo-staging" / hashlib.sha256(destination).hexdigest())


def cleanup_orphans(cfg):
    """Recover only local, unlocked runs whose collection ownership was recorded."""
    directory = staging_directory(cfg)
    with MongoClient(cfg["mongo"]["uri"], serverSelectionTimeoutMS=5000) as client:
        db = client[cfg["mongo"]["database"]]
        for marker in directory.glob("*"):
            if not re.fullmatch("[0-9a-f]{32}", marker.name):
                continue
            try:
                handle = marker.open()
            except FileNotFoundError:
                continue
            with handle:
                try:
                    fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    continue
                policy = handle.read()
                if policy not in ("keep_raw", "drop_raw") or not marker.exists():
                    continue
                db.drop_collection("parsed_" + marker.name)
                db.drop_collection("final_" + marker.name)
                if policy == "drop_raw":
                    db.drop_collection("raw_" + marker.name)
                marker.unlink()
                print(f"Cleaned interrupted MongoDB staging for {marker.name}")

Q1 = [VALID,
      {"$group": {"_id": {"d": "$log_date", "s": "$status_code"},
                  "request_count": {"$sum": 1},
                  "total_bytes": {"$sum": "$bytes_transferred"}}},
      {"$sort": {"_id.d": 1, "_id.s": 1}}]

Q2 = [VALID,
      {"$group": {"_id": {"p": "$resource_path", "h": "$host"},
                  "c": {"$sum": 1}, "b": {"$sum": "$bytes_transferred"}}},
      {"$group": {"_id": "$_id.p", "request_count": {"$sum": "$c"},
                  "total_bytes": {"$sum": "$b"}, "distinct_host_count": {"$sum": 1}}},
      {"$sort": {"request_count": -1, "_id": 1}},   # same tie-break as Hive
      {"$limit": 20}]

Q3 = [VALID,
      {"$addFields": {"is_err": {"$and": [{"$gte": ["$status_code", 400]},
                                          {"$lte": ["$status_code", 599]}]}}},
      {"$group": {"_id": {"d": "$log_date", "h": "$log_hour", "host": "$host"},
                  "tot": {"$sum": 1}, "err": {"$sum": {"$cond": ["$is_err", 1, 0]}}}},
      {"$group": {"_id": {"d": "$_id.d", "h": "$_id.h"},
                  "total_request_count": {"$sum": "$tot"},
                  "error_request_count": {"$sum": "$err"},
                  "distinct_error_hosts": {"$sum": {"$cond": [{"$gt": ["$err", 0]}, 1, 0]}}}},
      {"$addFields": {"error_rate": {"$divide": ["$error_request_count", "$total_request_count"]}}},
      {"$sort": {"_id.d": 1, "_id.h": 1}}]


class MongoPipeline(BasePipeline):
    name = "mongo"
    stream_input = True

    def setup(self):
        m = self.cfg["mongo"]
        self.client = MongoClient(m["uri"], serverSelectionTimeoutMS=5000)
        self.client.admin.command("ping")
        self.db = self.client[m["database"]]
        self.chunk = int(m.get("insert_chunk", 20000))
        self.keep_raw = bool(m.get("keep_raw", False))
        if self.chunk < 1:
            raise ValueError("mongo.insert_chunk must be >= 1")
        suffix = uuid4().hex
        directory = staging_directory(self.cfg)
        directory.mkdir(parents=True, exist_ok=True)
        self.marker = (directory / suffix).open("x")
        fcntl.flock(self.marker, fcntl.LOCK_EX)
        self.marker.write("keep_raw" if self.keep_raw else "drop_raw")
        self.marker.flush()
        self.raw = self.db[f"raw_{suffix}"]
        self.parsed = self.db[f"parsed_{suffix}"]
        # Valid parsed documents of every batch, kept for the dataset-wide (final) queries.
        self.final = self.db[f"final_{suffix}"]
        self.raw.create_index("batch_id")

    def load_batch(self, batch_id, lines):
        docs = ({"batch_id": batch_id, "raw_line": line} for line in lines)
        count = 0
        while chunk := list(islice(docs, self.chunk)):
            self.raw.insert_many(chunk, ordered=False)
            count += len(chunk)
        return count

    def parse_and_count(self, batch_id):
        list(self.raw.aggregate(parse_pipeline(batch_id, self.parsed.name), allowDiskUse=True))
        parsed = self.parsed
        # Server-side copy of this batch's valid documents (no data passes through Python).
        list(parsed.aggregate([VALID, {"$merge": {"into": self.final.name}}], allowDiskUse=True))
        return parsed.count_documents({}), parsed.count_documents({"is_valid": False})

    def _agg(self, pipeline, source=None):
        source = self.parsed if source is None else source
        return source.aggregate(pipeline, allowDiskUse=True, collation={"locale": "simple"})

    def _q1(self, source=None):
        return [(d["_id"]["d"], d["_id"]["s"], d["request_count"], d["total_bytes"])
                for d in self._agg(Q1, source)]

    def _q2(self, source=None):
        return [(d["_id"], d["request_count"], d["total_bytes"], d["distinct_host_count"])
                for d in self._agg(Q2, source)]

    def _q3(self, source=None):
        return [(d["_id"]["d"], d["_id"]["h"], d["error_request_count"],
                 d["total_request_count"], d["error_rate"], d["distinct_error_hosts"])
                for d in self._agg(Q3, source)]

    def query_q1(self, batch_id): return self._q1()
    def query_q2(self, batch_id): return self._q2()
    def query_q3(self, batch_id): return self._q3()

    def finalize(self, last_batch_id):
        """Same Q1-Q3 pipelines, over the valid documents of every batch."""
        return self._q1(self.final), self._q2(self.final), self._q3(self.final)

    def cleanup_batch(self, batch_id):
        if not self.keep_raw:
            self.raw.delete_many({"batch_id": batch_id})
        self.parsed.drop()

    def teardown(self):
        if hasattr(self, "client"):
            try:
                if hasattr(self, "raw") and not self.keep_raw:
                    self.raw.drop()
                if hasattr(self, "parsed"):
                    self.parsed.drop()
                if hasattr(self, "final"):
                    self.final.drop()
                if hasattr(self, "marker"):
                    Path(self.marker.name).unlink(missing_ok=True)
            finally:
                if hasattr(self, "marker"):
                    self.marker.close()
                self.client.close()
