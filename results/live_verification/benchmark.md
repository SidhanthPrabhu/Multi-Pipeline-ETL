# Repeated full-trace benchmark

**Stopped on 18 November 2026 at the user's request. Zero of nine paired trials completed.** The sweep called for three repeats at 10,000, 100,000 and 1,000,000 records per batch. The checked July and August inputs contain 3,461,613 records in total.

| Batch size | Repeat | MongoDB | Hive | Paired result |
| ---: | --- | --- | --- | --- |
| 10,000 | 1 | Completed all 347 batches in 135.711 s, with 48 malformed records | Interrupted after 8 committed batches (80,000 records) | Incomplete |
| 10,000 | 2 and 3 | Unrun | Unrun | Unverified |
| 100,000 | 1–3 | Unrun | Unrun | Unverified |
| 1,000,000 | 1–3 | Unrun | Unrun | Unverified |

**Verified after stopping.** The independent Python reference matched all 347 MongoDB batch statistics and all persisted query rows (1,695 Q1, 6,940 Q2 and 1,715 Q3). All eight committed Hive batches matched the corresponding MongoDB rows and counts. The interrupted Hive run was recorded as failed in PostgreSQL. [Verification output](stopped-run.log)

The first MongoDB run overlapped the end of the integration suite by about nine seconds. Median runtimes, ranges, the cross-engine runtime comparison and per-batch cost estimates remain unverified.

## Local database retry, 19 November

One paired run processed the first 100,000 July records in one batch. MongoDB run 5 took 5.709 s and Hive run 6 took 48.582 s. Both stored the same 9 Q1, 20 Q2 and 41 Q3 rows in PostgreSQL. Every row, batch count and run total matched the independent reference. This prefix check is separate from the nine full-trace trials above. [Run and comparison output](paired-retry.log)
