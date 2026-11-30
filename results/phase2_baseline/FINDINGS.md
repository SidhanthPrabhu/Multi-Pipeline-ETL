# Phase 2 findings log

Problems found while building and verifying Phase 2, with the fix and its status. "This machine" is the one used for the experiments.

## Setup and baseline (this machine)

| # | Area | Finding | Severity | Fix | Status |
| --- | --- | --- | --- | --- | --- |
| F1 | Setup | Archived CSV exports have CRLF; `eol=lf` would rewrite them | Medium | `*.csv -text` in `.gitattributes` | Mitigated |
| F9 | Setup | `~/.bashrc` exports JDK 11 and the Hadoop in `~/apps` has `JAVA_HOME=jdk11` in `hadoop-env.sh` | High | `scripts/env.sh` selects JDK 8, a project-owned `HADOOP_CONF_DIR`, and the clean Hadoop 3.3.6 under `~/bigdata-tools` | Fixed |
| F12 | Setup | This machine runs newer software than `setup_wsl.sh` supports: Ubuntu 26.04 (the script knows only 22.04/24.04), PostgreSQL 18, MongoDB 9.0.8, Python 3.14 | Medium | Used `--skip-system`; all 26 tests and `validate --sample` pass unchanged | Closed |
| F13 | Setup | `env.sh` hard-coded one machine's Java and Hadoop paths | Low | Paths overridable with NASA_JAVA8, NASA_HADOOP_HOME; NASA_EXTRA_PATH for mongod | Fixed |
| F14 | Setup | Pig and Hive tarballs obtained once; Pig also available in the local download cache with the same pinned digest | Info | Digests and PGP recorded in `toolchain_versions.txt` | Recorded |

Baseline on this machine (unchanged Phase 1 code): 26/26 tests with every live flag, 0 skips; `validate --sample` printed `ALL CHECKS PASSED`; Pig local run read 5, stored 4 with `\x01` delimiters; `hadoop jar wordcount` completed in LocalJobRunner.

## Refactor, Pig and MapReduce (this machine)

| # | Area | Finding | Severity | Fix | Status |
| --- | --- | --- | --- | --- | --- |
| F15 | Pig/MR | A MapReduce batch with no valid record produced no `q1/q2/q3` directories (MultipleOutputs creates them lazily) | Medium | Driver creates all query directories after the job | Fixed |
| F16 | Tooling | `benchmark.py` and `check_q1.awk` hard-coded mongo and hive | Medium | See F20 and F21 | Fixed |
| F17 | Tooling | `validate` default engines were two; now all four in a fixed order | Low | Changed | Fixed |

After the refactor: 29/29 tests with live flags, `validate --sample` and a 100,000-record prefix pass for Mongo and Hive.
After Pig and MapReduce were added: 31/31 tests (Pig and MapReduce live tests included, 0 skips); `validate --sample` and the 100,000-record prefix pass for all four engines (4 engines in 43 s); the regex is identical in HQL, Mongo, Pig and Java.

## Final results, verification and experiments (this machine)

| # | Area | Finding | Severity | Fix | Status |
| --- | --- | --- | --- | --- | --- |
| F18 | Final results | Phase 1 unique indexes ignore `result_scope`, so a final row would collide with its batch row | High | New `*_v2` constraints including the scope; old ones dropped only if present; schema stays re-applicable | Fixed |
| F19 | Final results | Per-batch top-20 lists cannot be merged; the only dataset-wide answer needed a single huge batch | High | Each engine computes the final result itself (`result_scope='final'`, `runs.final_seconds`) | Fixed |
| F20 | Tooling | `check_q1.awk` hard-wired to two engines and fixed columns; needs `LC_ALL=C` because 18 lines are not UTF-8 and it needs GNU awk (found a gawk inside a flatpak runtime; no `apt install` possible) | Medium | Header-driven columns, sums only `batch` rows, strips CR; documented `LC_ALL=C gawk` | Fixed |
| F21 | Tooling | `benchmark.py` hard-wired to two engines | Medium | `--engines`, rotation over all, final-step-aware fit | Fixed |
| F22 | Verification | Century rule for 29 Feb untested | Low | Tested on all four engines (1500 and 1900 malformed, 1600 and 2000 valid); now a `validate --sample` scenario | Closed |
| F23 | Results data | Two archived Phase 1 result files held teammates' home paths | Medium | Replaced with `~` | Mitigated |
| F24 | Experiments | MapReduce, Pig and Hive survived one 3.46M-record batch at a 768 MB heap, so no heap change was needed | Info | - | Closed |
| F25 | Report | Team names and Git URL are unknown to the tooling | Medium | `docs/report_meta.tex` holds both; rebuild the PDF after editing | Fixed (names and GitHub URL on the report cover) |
| F26 | MapReduce | Hadoop's job-completion poll (5 s) made every job wait up to 5 s; a 1,000-line job took 6.7 s | Medium | `poll_ms: 100`; the same job takes about 2 s | Fixed (E4) |
| F27 | MapReduce | One mapper at a time in local mode although 12 cores are free | Medium | Up to 4 parallel mappers (`map_tasks`, `split_mb`, `sort_mb`); answers unchanged | Fixed (E4) |
| F28 | MapReduce | Distinct hosts held in reducer hash sets (memory grows with hosts) | Low | Host in the map-output key (secondary sort), grouping comparator, partitioner; hosts counted by watching the host change | Fixed |
| F29 | MapReduce | No combiner | Low | Combiner over (count, bytes, errors) triples; cuts shuffled records 6.0M to 1.6M per 1M lines; no runtime change, answers unchanged (on/off test) | Fixed |
| F30 | Experiments | E4 was a separate session from E2 and E3 (the baseline jar took 96 s there, 62 s in E2) | Info | E4 compares baseline and optimised within its own session | Closed |
