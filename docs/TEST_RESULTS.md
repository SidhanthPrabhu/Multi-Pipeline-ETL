# Phase 2 results: four pipelines

All Phase 2 numbers come from one machine (Intel Core i5-13420H, 12 logical CPUs, 15 GB RAM, NVMe ext4, Ubuntu 26.04.1), Python 3.14.4, OpenJDK 8u512, Hadoop 3.3.6, Hive 3.1.3, Pig 0.18.0 (all in local mode, no HDFS/YARN), MongoDB 9.0.8 (WiredTiger cache 0.25 GB) and PostgreSQL 18.6. Raw input checksums were verified before and after every experiment (`results/phase2_experiments/download_check_after.log`). Raw logs: 1,891,715 (Jul) + 1,569,898 (Aug) = **3,461,613 records, 48 malformed**.

## Correctness (E0 and E1)

| Check | Result |
| --- | --- |
| Offline and live test suite (all flags, Pig and MapReduce live tests included) | 58 tests (including the menu application, the web UI and the MapReduce combiner and parallel-mapper tests), all passing with every live flag and no skips ([log](../results/phase2_mr_opt/unittest_live.log)); offline (no services) 48 pass and 10 live-only tests are skipped. The experiments themselves ran with the earlier 33-test suite ([log](../results/phase2_experiments/unittest_final.log)) |
| `validate --sample`: sample (5 records, batches 2/2/1), edge fixture (54 records, 16 malformed) at batch size 1000 and 10, a calendar scenario (29 Feb in 1500, 1600, 1900, 2000: the century rule), empty input | All four engines match each other and the independent reference for every batch and final row ([log](../results/phase2_stageD/validate_sample_final.log)) |
| `validate --nasa --batch-size 1000000` (E1), runs 77-80 | All four engines match the reference and each other on every per-batch row (4 batches) and every final row (288 + 20 + 1,369) over 3,461,613 records ([log](../results/phase2_e1/validate_full_1M.log)) |
| Final rows vs archived whole-period CSVs (`scripts/check_whole_period.py`) | Q1, Q2, Q3 equal for all four engines |
| Mongo and Hive per-batch rows vs the Phase 1 exports | Identical data columns (300 + 80 + 1,372 rows each): the final-result change did not alter per-batch results |
| `scripts/check_q1.awk` with GNU awk on the raw traces | PASS: 288 date/status groups, 3,461,565 valid requests (3,461,613 - 48 malformed), 65,524,307,881 bytes, for all four engines |

Exports of the E1 runs: [results/phase2/exports_e1/](../results/phase2/exports_e1/). Q1 whole-period oracle: [results/full_nasa/whole_period/q1_daily_traffic.csv](../results/full_nasa/whole_period/q1_daily_traffic.csv).

## Runtime comparison (E2, headline)

Full dataset, batch size 1,000,000 (4 batches), three repeats per engine with the order rotated each repeat. Every run was verified against the reference. Runtime is the project's window: first read until the last result row is committed, including the dataset-wide final step. [Raw data](../results/phase2_experiments/e2/timings.json)

| Pipeline | Median total (s) | Min (s) | Max (s) | Final step, median (s) | Total without final step (s) |
| --- | ---: | ---: | ---: | ---: | ---: |
| MapReduce | 62.1 | 61.7 | 62.2 | 21.2 | 41.0 |
| MongoDB | 120.7 | 117.7 | 131.4 | 24.1 | 94.7 |
| Pig | 178.3 | 176.9 | 185.3 | 48.2 | 131.2 |
| Hive | 383.7 | 379.4 | 390.3 | 32.4 | 350.9 |

## MapReduce optimisations (E4)

Measured after E1 to E3, with the Phase 2 jar and Hadoop defaults as the baseline (`config/baseline_mr.yaml`) and the optimised jar and settings (`config/default.yaml`), alternately, by `scripts/mr_opt_bench.py` ([timings](../results/phase2_mr_opt/timings.md), [raw](../results/phase2_mr_opt/timings.json)). The changes: a 100 ms job-completion poll (Hadoop default 5 s), up to four parallel mappers, a map-side combiner and a host-in-key secondary sort that removes the in-memory host sets. Only the polling and the parallel mappers changed the runtime; the combiner cut shuffled records from 6.0M to 1.6M for 1M lines but not the time (16.7 s with and without it, one mapper).

| Batch size | Batches | Baseline (s) | Optimised (s) | Change |
| ---: | ---: | ---: | ---: | ---: |
| 250,000 | 14 | 121.7 | 89.9 | -26% |
| 500,000 | 7 | 116.6 | 63.8 | -45% |
| 1,000,000 | 4 | 96.2 (median of 3) | 51.2 (median of 3) | -47% |
| 3,461,613 | 1 | 43.8 | 20.9 | -52% |

Both columns were measured in one session, alternately, so compare them with each other; the times differ from E2 because E2 is a separate session.

Correctness of the optimised MapReduce (all on the final merged code):

| Check | Result |
| --- | --- |
| Combiner on versus off, and 1 versus 4 mappers on about 50 KB splits, synthetic input with 20 tied top-20 paths (`tests/test_mapreduce_opt.py`) | identical rows, equal to the independent reference |
| `compare_runs`, baseline against optimised, at 250k, 500k, 1M and one 3.46M batch | PASS for every size |
| Output files of the old and new jar on 200k and 1M real lines, with the combiner on and off | byte-identical (same sorted md5) |
| `validate --nasa --batch-size 1000000`, MapReduce only ([log](../results/phase2_mr_opt/validate_full_1M_mapreduce.log)) | every per-batch and final row equals the reference |
| `validate --nasa --batch-size 1000000`, all four engines ([log](../results/phase2_mr_opt/validate_full_1M_all_engines.log)) | ALL CHECKS PASSED (21 min) |
| `validate --sample`, all four engines | ALL CHECKS PASSED |

## Effect of the batch size (E3)

One run per cell (single observations, not medians). Total runtime in seconds, with the number of batches. [Raw data](../results/phase2_experiments/e3/timings.json)

| Batch size | Batches | MapReduce | MongoDB | Pig | Hive |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 250,000 | 14 | 112.1 | 103.2 | 283.8 | 642.7 |
| 500,000 | 7 | 81.0 | 111.4 | 229.1 | 509.3 |
| 1,000,000 (E2 median) | 4 | 62.1 | 120.7 | 178.3 | 383.7 |
| 3,461,613 | 1 | 32.5 | 103.8 | 116.1 | 317.0 |

With a single batch the final step is skipped (the batch result already covers every record), so the last row has no final-step cost. A least-squares fit of run time without the final step against the number of batches gives roughly 22 s of fixed cost per batch for Hive, 9 s for Pig and 4.5 s for MapReduce; for MongoDB the fit is within noise (about zero), so we do not claim a per-batch cost for it.

## Fairness and limits

- Same machine, one engine at a time, nothing else from this project running. It is a desktop session with other applications open (about 10 GB of the 15 GB RAM was in use), so the timings carry some noise (visible in MongoDB's 117.7-131.4 s range).
- Hive, Pig and MapReduce use the same JDK 8 and heap (`-Xmx768m`), the same local-mode Hadoop configuration, UTC time zone and the same Latin-1 byte handling. MongoDB keeps its 0.25 GB cache. `mongod` and PostgreSQL stay running in every run, as in Phase 1.
- Setup, downloads and jar building are outside the timed window.
- All engines are in local single-machine mode. This says nothing about cluster performance, where MapReduce, Pig and Hive scale out and MongoDB would need sharding.
- E3 has one repeat per cell and E1 timings (run IDs 77-80: Mongo 113.5 s, Hive 366.4 s, Pig 165.1 s, MapReduce 61.5 s) are one more sample of E2's setting.
- The GitHub Actions workflow (`.github/workflows/tests.yml`) runs the offline tests on every push (no Hadoop on the runners) and, nightly or on manual start, an integration job with MongoDB and PostgreSQL service containers. The Hive, Pig and MapReduce live tests are not part of CI; they were run locally with real Hive, Pig, MapReduce, MongoDB and PostgreSQL.
- Data facts that shaped the design: July has no final newline; 18 lines contain bytes that are not valid UTF-8 (8 of them are valid records, all status 404); 7 lines contain SOH, all malformed anyway. Hence every engine decodes raw bytes as Latin-1 and Hadoop splits only at LF.

## Environment and setup notes

`scripts/env.sh` must be sourced in every shell: a shell start-up file that exports Java 11, or a Hadoop install whose `hadoop-env.sh` sets `JAVA_HOME`, breaks Hive 3.1.3. `manage.py configure` provisions Pig 0.18.0 with a pinned SHA-256 (Apache publishes only an MD5 and a PGP signature for it; the signature was verified against Apache's keys, primary key fingerprint D961 BBE2 8EF3 56AF 8ABD BB89 3A88 5284 EE04 E820), builds the Java jar and writes the project Hadoop configuration. Findings and fixes are logged in [results/phase2_baseline/FINDINGS.md](../results/phase2_baseline/FINDINGS.md).

---

# Phase 1 validation results (archived)

## Submission check, 19 November 2026

A fresh working copy of the submission passed all 26 tests with all live flags enabled in 38.989 seconds. It used preinstalled native tools and temporary local databases. The sample validator then ran both engines on the five-record sample, the 54-record edge fixture and empty input. All six runs matched the independent reference for every PostgreSQL result row and batch statistic. A separate replay against the two checksum-verified NASA traces matched the bundled Q1, Q2 and Q3 CSV exports for all four batches of both engines.

## Live database retry, 19 November 2026

Both loopback TCP and Unix socket listener probes passed. With all three integration flags enabled, PostgreSQL 16.15, MongoDB 8.0.38 and native Hive passed all 26 tests in 39.463 seconds with zero skips. [Suite output](../results/live_verification/integration-retry.log)

The cleanup CLI recovered real MongoDB staging collections after a worker received SIGKILL. Active writers survived cleanup, and both raw-data retention policies and an idempotent retry passed. On the first 100,000 July records, separate MongoDB queries and a single facet returned identical results. Median query times over six alternating pairs after warm-up were 0.616 s and 0.678 s respectively. Timing excluded staging, parsing and PostgreSQL writes. [Live cleanup and individual timings](../results/live_verification/mongo-retry.log)

MongoDB run 5 and Hive run 6 also processed the same 100,000-record prefix. All 70 query rows and batch statistics stored in PostgreSQL matched the independent reference. The end-to-end timings were 5.709 s and 48.582 s respectively. [Paired retry](../results/live_verification/paired-retry.log)

## Live verification, 18 November 2026

**Verified.** All **26 tests passed in 38.217 seconds**, with all three integration flags enabled and zero skips. The suite used PostgreSQL 16.15, MongoDB 8.0.38 and native Hive 3.1.3 on Ubuntu 24.04.2. [Full test output](../results/live_verification/integration.log)

| Live check | What passed |
| --- | --- |
| Concurrent MongoDB runs and failure handling | Both runs processed the same 11 records with three malformed. At batch sizes 3 and 20, every stored Q1–Q3 row and batch statistic matched the Python reference. A missing input produced a failed run. |
| PostgreSQL schema | Exact filenames survived round-trip. PostgreSQL rejected duplicate query groups and an invalid run status. Deleting a run removed rows from all four child tables. |
| PostgreSQL averaging | The Python client read back 7.13 for 57 records in eight batches and 0.00 for an empty run. |
| Native Hive | The transport boundary cases matched the reference, a competing run encountered the Derby lock, and successful staging was cleaned up. |

**Full-trace benchmark stopped.** MongoDB completed the first 10,000-record batch-size run in 135.711 seconds. Hive committed eight of 347 batches before cancellation. **Zero of nine paired trials completed.** Repeated timings, medians and the cross-engine runtime comparison remain unverified. [Benchmark results](../results/live_verification/benchmark.md)

**Outside this run.** Fresh Ubuntu APT installation, the proposed MongoDB `$facet` optimization and the Phase 2 Pig and MapReduce implementations remain unverified.

## Original Phase 1 experiment, 17 November 2026

The original experiment covered **Hive and MongoDB → PostgreSQL**. The following run IDs and runtimes belong to that experiment.

## Verified environment

Ubuntu 26.04.1 / WSL2; Python 3.14.4; PostgreSQL 18.6; MongoDB 7.0.48; Hive 3.1.3; Hadoop 3.3.6; OpenJDK 8u512. `bash scripts/setup_wsl.sh --skip-system` passed twice, including service startup, local metastore initialization, and repeat setup with existing credentials/results retained. The fresh-system APT installation path was not exercised.

## Checks that passed

```bash
ETL_TEST_POSTGRES=1 python -m unittest discover -v
python -m nasa_etl.validate --sample
python -m nasa_etl.download_data --check
python -m nasa_etl.validate --nasa --batch-size 1000000
python -m nasa_etl.download_data --check
```

All **8 regression tests** passed. Sample validation executed both real engines and verified PostgreSQL against an independent test-only reference:

| Case | Raw records | Malformed | Batches | Verified run IDs (Mongo / Hive) |
| --- | ---: | ---: | ---: | --- |
| Original sample | 5 | 1 | 3 (2, 2, 1) | 13 / 14 |
| Edge fixture | 54 | 16 | 1 | 15 / 16 |
| Empty input | 0 | 0 | 0 | 17 / 18 |

The edge fixture covers calendar and leap-date validation, missing/dash byte counts, optional protocols, distinct/case-sensitive hosts, error-code boundaries, zero-error hours, malformed/control characters, tabs, delimiter-like resource paths, and deterministic top-20 ties. PostgreSQL also passed the average-rounding regression: **57 / 8 = 7.125**, stored as **7.13**, and empty input stores **0.00**. A separate real MongoDB run exercised 57 records in eight batches (run 21).

## Complete official NASA experiment

Downloaded both archives from the exact official URLs in the PDF and verified compressed and raw SHA-256 hashes. July has **1,891,715** records and August has **1,569,898** records. Their hashes remained unchanged after both engines ran; see `data/raw/manifest.json` and `results/validation_results.json`.

Both pipelines processed **3,461,613 raw records**, including **48 malformed** and **3,461,565 valid** records. Every persisted Q1–Q3 row, batch statistic, and malformed count matched between engines and against the independent reference.

| Pipeline | Run ID | Observed local runtime (seconds) |
| --- | ---: | ---: |
| mongo | 19 | 286.532 |
| hive | 20 | 781.670 |

Runtime includes raw reading, batching, native processing, result transfer and final result commits. Setup, download, report rendering and final run-metadata updates are excluded.

| Batch ID | Raw records | Malformed |
| --- | ---: | ---: |
| 1 | 1,000,000 | 7 |
| 2 | 1,000,000 | 14 |
| 3 | 1,000,000 | 19 |
| 4 | 461,613 | 8 |

Average batch size: **865,403.25**. Batch 2 spans the July/August file boundary. Each pipeline stored **300 Q1 rows**, **80 Q2 rows**, and **1,372 Q3 rows**, keyed by run and batch. These are per-batch snapshots.

The run IDs in these tables belong to the original experiment. For new runs, use the IDs printed by the demo. The saved CSV exports, full-data report, and sample reports can be inspected locally. [CSV exports](../results/full_nasa/exports/) · [Full-data report](../results/full_nasa/nasa_report.txt) · [Sample reports](../results/samples/) · [Validation summary](../results/validation_results.json)

## Corrections included

- Hive scratch permissions, local execution settings, Guava alignment, and embedded Derby setup.
- Hive month/date conversion, raw-line staging, optional byte counts, and capture delimiters.
- Q3 includes every observed hour, including hours with zero errors.
- Raw source content reaches the chosen engine unchanged; native validation counts malformed controls instead of the controller deleting them.
- MongoDB staging collections are isolated by run; cleanup runs on failed batches as well.
- Invalid CLI limits are rejected, resources close reliably, failed runs are marked, and batch record loss is detected.
- Average sizes use exact decimal division and are rounded once by PostgreSQL.
- Setup, download, validation, comparison and reporting commands are documented in `README.md`.

## Checks on the revised checkout, 18 November 2026

The archive above records the original eight-test experiment. This checkout now has **26 tests**. The offline run passed 22 and skipped four opt-in tests. With native Hive enabled, **23 passed and three live database tests were skipped**. Run `python -m unittest discover -v` for the current suite. Live tests opt in with `ETL_TEST_POSTGRES=1`, `ETL_TEST_INTEGRATION=1` (MongoDB and PostgreSQL) and `ETL_TEST_HIVE=1`. The GitHub Actions workflow runs offline tests on pushes and pull requests and the MongoDB/PostgreSQL tests on a nightly schedule or manual dispatch.

- On Ubuntu 24.04.2 with preinstalled tools, fresh and repeat `manage.py configure` initialized the local Derby metastore and preserved the generated password in a mode-0600 `.env`. The clean APT installation path remains untested.
- A native Hive 3.1.3 run recovered a literal `\N` resource, retained CR inside hosts and paths, and counted a malformed record containing CR exactly once. The Hadoop line-reader probe on the previous staging format read three records from two LF-delimited lines. The native regression also checked the Derby lock and successful-run cleanup.
- On PostgreSQL 16.15, standalone SQL checks applied the schema to legacy rows and reapplied it. A filename containing a comma survived, a 32,000-character path was accepted, a duplicate path and invalid status were rejected, decimal averaging rounded once, and deleting a run removed its snapshots. That sandbox blocked database listener sockets. The later live suite above exercised the client/server path.
- The original `runs.csv` contains absolute filenames from the machine that produced runs 19 and 20. Match the basenames to the manifest. This checkout downloads the same files under `data/raw/`.
- The revised Hive pipeline processed **all 3,461,613 records** locally. The four batches reported **7, 14, 19 and 8 malformed records**. Every Q1, Q2 and Q3 row matched the archived Hive export. The revised Python reference independently matched both engines’ archived exports. This replay used Hive 3.1.3, Hadoop 3.4.3 and Java 8u512 and compared native output directly, without a new PostgreSQL run ID.
- The original runtimes are one observation per engine at one batch size. They include one beeline/JVM startup for every Hive batch. The new benchmark runner records medians and ranges for repeated trials. The later full-trace benchmark above uses both live services. The proposed MongoDB `$facet` optimization awaits measurements on the same input.

### Earlier sandbox run with all integration flags enabled

On 18 November, a second run enabled all three test flags. Of 26 tests, 23 passed, including the native Hive transport and Derby lock test. Three errored during PostgreSQL connection setup, before their assertions ran. The session denied both TCP and Unix socket access. The affected tests were:

- `PostgresTests.test_average_rounds_once_in_postgres`
- `DatabaseIntegrationTests.test_group_uniqueness_and_cascade`
- `DatabaseIntegrationTests.test_concurrent_mongo_batches_and_failed_run`

A separate PostgreSQL 16 standalone run on a fresh cluster verified the stored averages (7.13 and 0.00), preservation of filenames containing commas, duplicate-group rejection in all three query tables, rejection of an invalid run status and cascade deletion across all four child tables. The later live suite above exercised the Python client path and concurrent MongoDB execution.

### Setup and benchmark preflight

On 18 November, APT resolved all 322 packages for the installer on amd64 using an empty installed-package list and the cached Ubuntu 24.04 and MongoDB repository indexes. It selected PostgreSQL 16.15, MongoDB 8.0.38 and OpenJDK 8u512. Package downloads, repository-key installation and package installation on a fresh OS still require a clean runner.

The sample end-to-end validator and default full-trace benchmark were both invoked from an isolated copy. Each reached its first MongoDB pipeline run and exited at the initial PostgreSQL connection. The benchmark produced zero completed trials. Direct probes of the PostgreSQL, MongoDB and Docker sockets returned `Operation not permitted`.

### Independent full-trace Q1 check

GNU awk read both checksum-verified raw logs and independently grouped requests and bytes by date and status. All **288** groups matched the sum of the batch rows in each archived engine export, accounting for **3,461,565 valid requests** and **65,524,307,881 bytes**.

```bash
python -m nasa_etl.download_data --check
LC_ALL=C gawk -f scripts/check_q1.awk results/full_nasa/exports/q1_daily_traffic.csv data/raw/NASA_access_log_{Jul95,Aug95}
```

### Hours covered by Q3

The 1,372 per-batch Q3 rows in each export cover **1,369 distinct hours** of the 1,488 calendar hours in July and August. Three hours cross batch boundaries. July's last observed hour is 28 July at 13:00, leaving 82 complete July hours without observations. Another 37 complete hours fall between the last access on 1 August at 14:52 and the first after the server returned on 3 August at 04:36. The archive attributes the August shutdown to Hurricane Erin. Q3 emits a row for an observed hour even when it has zero errors. [NASA trace description](https://ita.ee.lbl.gov/html/contrib/NASA-HTTP.html)


### Whole-period verification, 19 November 2026

Both official archives and both raw traces passed the pinned SHA-256 checks. The Python reference consumed July and August as one batch of 3,461,613 records, rejected 48 malformed records, and produced 288 date/status groups, 20 top resources and 1,369 observed hours.

Native Hive 3.1.3 ran the same inputs through `HivePipeline.process_batch` as one batch in an isolated work directory. Its record counts, all 288 Q1 groups, all 20 Q2 rows and all 1,369 Q3 rows matched the reference. Q3 rates were compared at the six-decimal storage precision. The comparison used native output directly, without creating a PostgreSQL run.

A separate GNU awk scan under the C locale parsed the two raw files, counted requests and bytes per path, and deduplicated hosts by (path, host). It counted all requests per date/hour and deduplicated error hosts by (date, hour, host) for statuses 400–599. Sorting the full path counts by descending count and ascending path reproduced all 20 reference rows. Calculating each hourly rate from the integer counts and rounding half-up to six decimals reproduced all 1,369 reference rows. The checked CSVs contain the complete two-month answers. [Top resources](../results/full_nasa/whole_period/q2_top_resources.csv) · [Hourly errors](../results/full_nasa/whole_period/q3_hourly_errors.csv)

Request and error totals also agreed with the archived MongoDB and Hive exports in every hour. For the three hours that cross batch boundaries, the directly deduplicated error-host counts were 9 (13 July at 17:00), 6 (4 August at 14:00) and 6 (24 August at 07:00). These happen to equal the sums for those hours in the archived batches.
