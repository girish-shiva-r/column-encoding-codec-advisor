# BigBench progress

Updated 27 Dec 2026, 20:00 IST. Written automatically about every 30 minutes while the PC is on.

**Cluster:** running

**Timed runs:** 15 of 1800 (1%)

**Last finished:** round 1, spark, `orc_advisor`, at 27 Dec, 20:00 IST

**Expected end:** 29 Dec, 11:32 IST (estimate from the speed so far)

## Layouts finished

| Round | Engine | Layouts (30 queries each) |
| --- | --- | --- |
| 1 | spark | 0 of 10 |
| 1 | hive | 0 of 10 |
| 2 | spark | 0 of 10 |
| 2 | hive | 0 of 10 |
| 3 | spark | 0 of 10 |
| 3 | hive | 0 of 10 |

## Problems

Queries that needed a second try: 0.

No query has failed twice.

## Steps

- 27 Dec, 18:11: Rehearsal started (scale factor 1)
- 27 Dec, 18:58: Rehearsal finished
- 27 Dec, 18:58: Building our layouts at scale factor 30
- 27 Dec, 19:39: All 10 layouts are built and backed up
- 27 Dec, 19:39: Timed rounds started: 3 rounds, 10 layouts, 1800 runs
- 27 Dec, 19:39: round 1 spark

## What is being run

BigBench at scale factor 30, all 30 queries, on Hive and Spark, 3 rounds, 10 layouts: the paper's 6 (replication), our 2 (advisor) and 2 built from statistics only, without the workload (ablation). A paired Wilcoxon signed-rank test per query follows at the end.

Times, sizes and answers are left out here because of the benchmark's licence. Our workloads are derived from TPC-DS and TPCx-BB. The results are not comparable to published TPC Benchmark Results, as they do not follow the full TPC specifications.
