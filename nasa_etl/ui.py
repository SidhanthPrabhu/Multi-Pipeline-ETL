"""Friendly terminal prompts for interactive mode (no -p flag on a terminal).

Every function takes the input and output as arguments, so the prompts are easy to test.
Only questions the user has not already answered on the command line are asked.
"""
import os
import sys
import threading
import time
from pathlib import Path

# (name, label, one-line description)
MENU = (
    ("pig", "Apache Pig", "Pig Latin script, local mode"),
    ("mapreduce", "Hadoop MapReduce", "Java Mapper and Reducer, local runner"),
    ("mongo", "MongoDB", "aggregation pipelines"),
    ("hive", "Apache Hive", "HiveQL (SQL-like), local mode"),
)
QUIT_WORDS = ("q", "quit", "exit")
RULE = "=" * 64


def _style(out, text, code):
    """Bold/colour only on a real terminal (and never when NO_COLOR is set)."""
    if getattr(out, "isatty", lambda: False)() and "NO_COLOR" not in os.environ:
        return f"\033[{code}m{text}\033[0m"
    return text


def _ask(ask, prompt):
    answer = ask(prompt).strip()
    if answer.lower() in QUIT_WORDS:
        raise EOFError("quit")
    return answer


def choose_pipeline(ask=input, out=sys.stdout):
    """Interactive numbered menu: the user selects exactly one of the four pipelines."""
    print(RULE, file=out)
    print(_style(out, "  NASA Log ETL  -  one tool, four execution engines", "1"), file=out)
    print(RULE, file=out)
    print("Select the engine that will process the logs:\n", file=out)
    for number, (name, label, note) in enumerate(MENU, 1):
        print(f"  {number}) {label:<17} {note}  [{name}]", file=out)
    print("\nType a number or a name. Type q to quit.", file=out)
    names = [name for name, _, _ in MENU]
    while True:
        answer = _ask(ask, f"Your choice [1-{len(MENU)}]: ").lower()
        if answer.isdigit() and 1 <= int(answer) <= len(MENU):
            return MENU[int(answer) - 1][0]
        if answer in names:
            return answer
        print(f"Please enter 1-{len(MENU)} or one of: {', '.join(names)}", file=out)


def label_of(name):
    return next((label for n, label, _ in MENU if n == name), name)


def _choose_number(ask, out, prompt, count, default):
    while True:
        answer = _ask(ask, prompt)
        if not answer:
            return default
        if answer.isdigit() and 1 <= int(answer) <= count:
            return int(answer)
        print(f"Please enter a number from 1 to {count} (Enter = {default}).", file=out)


def _ask_positive_int(ask, out, prompt, default):
    while True:
        answer = _ask(ask, prompt).replace(",", "").replace("_", "").replace(" ", "")
        if not answer:
            return default
        if answer.isdigit() and 1 <= int(answer) <= 2_147_483_647:
            return int(answer)
        print("Please enter a whole number from 1 to 2,147,483,647 (Enter = default).", file=out)


def _mb(path):
    return f"{Path(path).stat().st_size / 1_000_000:.1f} MB"


def ask_run_options(args, default_files, default_batch, ask=input, out=sys.stdout):
    """Fill args.input / args.batch_size / args.max_batches for whatever is still unset.

    Returns True to start the run, False if the user declines at the confirmation step.
    """
    print(f"\nEngine: {_style(out, label_of(args.pipeline), '1;36')}", file=out)

    if not args.input:
        files = [f for f in default_files if Path(f).is_file()]
        if len(files) > 1:
            print("\nWhich data should be processed?", file=out)
            print(f"  1) All files ({', '.join(Path(f).name for f in files)})", file=out)
            for number, f in enumerate(files, 2):
                print(f"  {number}) {Path(f).name}  ({_mb(f)})", file=out)
            pick = _choose_number(ask, out, "Data [1]: ", len(files) + 1, 1)
            if pick > 1:
                args.input = [files[pick - 2]]

    if args.batch_size is None:
        print("\nThe input is cut into batches; the engine processes one batch at a time.", file=out)
        args.batch_size = _ask_positive_int(ask, out, f"Records per batch [{default_batch:,}]: ", default_batch)

    if args.max_batches is None:
        print("\nHow much should run?", file=out)
        print("  1) Quick demo - first 2 batches only", file=out)
        print("  2) Full run   - all the data", file=out)
        if _choose_number(ask, out, "Scope [1]: ", 2, 1) == 1:
            args.max_batches = 2

    names = ", ".join(Path(f).name for f in (args.input or default_files))
    scope = ("all batches" if not args.max_batches
             else f"first {args.max_batches} batch(es) = up to {args.max_batches * args.batch_size:,} records")
    print(f"\n{RULE}\n  Ready to run", file=out)
    print(f"    Engine      : {label_of(args.pipeline)}", file=out)
    print(f"    Input       : {names}", file=out)
    print(f"    Batch size  : {args.batch_size:,} records", file=out)
    print(f"    Scope       : {scope}", file=out)
    print(f"    Results go  : PostgreSQL (runs, batches, q1/q2/q3 tables)\n{RULE}", file=out)
    if getattr(args, "yes", False):
        return True
    return _ask(ask, "Start now? [Y/n]: ").lower() in ("", "y", "yes")


class BatchProgress:
    """Live one-line progress per batch.

    On a terminal the current batch shows a spinner and a running timer, then the line is replaced by a
    permanent result line. When output is redirected (logs, rehearsal) nothing is drawn, so no control
    characters end up in files; the caller keeps its normal log lines instead (see `live`).
    """
    FRAMES = "|/-\\"
    BAR = 20

    def __init__(self, total_batches=None, out=None, interval=0.2):
        self.out = out if out is not None else sys.stderr   # same stream as the log lines
        self.total = total_batches
        self.live = getattr(self.out, "isatty", lambda: False)()
        self.interval = interval
        self.records = 0
        self._t0 = time.perf_counter()
        self._label = ""
        self._tb = 0.0
        self._stop = threading.Event()
        self._thread = None

    def _bar(self, done):
        if not self.total:
            return ""
        filled = min(self.BAR, int(self.BAR * done / self.total))
        return f" [{'#' * filled}{'-' * (self.BAR - filled)}]"

    def _tag(self, batch_id):
        return f"Batch {batch_id}" + (f"/{self.total}" if self.total else "")

    def _spin(self, label, bar):
        i = 0
        while not self._stop.wait(self.interval):
            elapsed = time.perf_counter() - self._tb
            self.out.write(f"\r\033[K  {self.FRAMES[i % 4]} {label}{bar}  processing... {elapsed:.0f} s")
            self.out.flush()
            i += 1

    def _begin(self, label, bar=""):
        self._halt()
        self._tb = time.perf_counter()
        if self.live:
            self._stop.clear()
            self._thread = threading.Thread(target=self._spin, args=(label, bar), daemon=True)
            self._thread.start()

    def start_batch(self, batch_id):
        self._begin(self._tag(batch_id), self._bar(batch_id - 1))

    def start_final(self):
        self._begin("Final dataset-wide results")

    def finish_final(self, seconds):
        self._halt()
        if self.live:
            self.out.write(f"\r\033[K  [OK] Final dataset-wide results  {seconds:.1f} s\n")
            self.out.flush()

    def finish_batch(self, batch_id, records, malformed, seconds):
        self._halt()
        self.records += records
        if self.live:
            self.out.write(f"\r\033[K  [OK] {self._tag(batch_id)}{self._bar(batch_id)}  {records:,} records, "
                           f"{malformed:,} malformed, {seconds:.1f} s   (total {self.records:,} records, "
                           f"elapsed {time.perf_counter() - self._t0:.0f} s)\n")
            self.out.flush()

    def _halt(self):
        if self._thread is not None:
            self._stop.set()
            self._thread.join()
            self._thread = None

    def close(self):
        """Stop the spinner and erase a half-drawn line (error or Ctrl-C mid-batch)."""
        was_running = self._thread is not None
        self._halt()
        if self.live and was_running:
            self.out.write("\r\033[K")
            self.out.flush()


def print_finished(run_id, pipeline, runtime, records, malformed, batches, out=sys.stdout, hint=True):
    """Short completion box, printed before the full report."""
    print(f"\n{RULE}", file=out)
    print(_style(out, f"  [OK] Run {run_id} finished: {label_of(pipeline)}", "1;32"), file=out)
    print(f"    Runtime   : {runtime:,.1f} s", file=out)
    print(f"    Records   : {records:,} in {batches} non-empty batch(es), {malformed:,} malformed", file=out)
    print("    Stored in : PostgreSQL (runs, batches, q1_daily_traffic, q2_top_resources, q3_hourly_errors)", file=out)
    if hint:
        print(f"    Show again: python -m nasa_etl.report --run-id {run_id}", file=out)
    print(f"{RULE}\n", file=out)
