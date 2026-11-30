#!/usr/bin/env python3
"""Experiment E4: MapReduce baseline (Phase 2 jar, Hadoop defaults) versus the optimised jar and settings.

Runs the real tool for each (batch size, repeat), alternating baseline and optimised so that drift hits both,
reads the runtime of each run from PostgreSQL, and checks every optimised run against the baseline run of the
same size with compare_runs (all Q1-Q3 rows, per batch and final).
The baseline jar is built from git tag phase2-final with:  python scripts/manage.py baseline-jar
Usage: python scripts/mr_opt_bench.py --sizes 1000000:3 500000:1 250000:1 3461613:1 --out results/phase2_mr_opt
"""
import argparse
import json
from pathlib import Path
import re
from statistics import median
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from nasa_etl import config, db  # noqa: E402

CONFIGS = {"baseline": "config/baseline_mr.yaml", "optimised": "config/default.yaml"}


def run_once(label, size):
    cmd = [sys.executable, "-m", "nasa_etl", "-p", "mapreduce", "-b", str(size), "--no-report",
           "--config", str(ROOT / CONFIGS[label])]
    out = subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True)
    text = out.stdout + out.stderr
    m = re.search(r"done: run_id=(\d+)", text)
    if out.returncode != 0 or not m:
        raise SystemExit(f"{label} run failed (size {size}):\n{text[-3000:]}")
    return int(m.group(1))


def runtimes(run_ids):
    cur = db.connect(config.load_config()).cursor()
    cur.execute("select run_id, runtime_seconds, final_seconds, non_empty_batches from runs where run_id = any(%s)", (run_ids,))
    return {r[0]: (float(r[1]), float(r[2] or 0), r[3]) for r in cur.fetchall()}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--sizes", nargs="+", default=["1000000:3"], help="BATCH_SIZE:REPEATS")
    ap.add_argument("--out", default="results/phase2_mr_opt")
    args = ap.parse_args()
    results = []
    for spec in args.sizes:
        size, reps = (int(x) for x in spec.split(":"))
        ids = {"baseline": [], "optimised": []}
        for rep in range(reps):
            for label in ("baseline", "optimised"):
                rid = run_once(label, size)
                ids[label].append(rid)
                print(f"size={size} rep={rep + 1} {label}: run {rid}", flush=True)
        times = runtimes(ids["baseline"] + ids["optimised"])
        same = subprocess.run([sys.executable, "-m", "nasa_etl.compare_runs", str(ids["baseline"][0]), str(ids["optimised"][0])],
                              cwd=ROOT, capture_output=True, text=True)
        row = {"batch_size": size, "repeats": reps, "compare_runs_pass": same.returncode == 0 and "PASS" in same.stdout,
               "compare_runs_output": same.stdout.strip().splitlines()[-1] if same.stdout.strip() else same.stderr[-300:]}
        for label in ("baseline", "optimised"):
            ts = [times[i][0] for i in ids[label]]
            fs = [times[i][1] for i in ids[label]]
            row[label] = {"run_ids": ids[label], "runtime_seconds": ts, "final_seconds": fs,
                          "median_seconds": median(ts), "median_final_seconds": median(fs)}
        row["speedup_percent"] = round(100 * (1 - row["optimised"]["median_seconds"] / row["baseline"]["median_seconds"]), 1)
        results.append(row)
        print(json.dumps({k: row[k] for k in ("batch_size", "speedup_percent", "compare_runs_pass")}), flush=True)
    out = ROOT / args.out
    out.mkdir(parents=True, exist_ok=True)
    (out / "timings.json").write_text(json.dumps(results, indent=2) + "\n")
    lines = ["| batch size | baseline median s | optimised median s | change | rows identical |", "| --- | --- | --- | --- | --- |"]
    for r in results:
        lines.append(f"| {r['batch_size']:,} | {r['baseline']['median_seconds']:.1f} | {r['optimised']['median_seconds']:.1f} | "
                     f"-{r['speedup_percent']}% | {'yes' if r['compare_runs_pass'] else 'NO'} |")
    (out / "timings.md").write_text("\n".join(lines) + "\n")
    print("\n".join(lines))


if __name__ == "__main__":
    main()
