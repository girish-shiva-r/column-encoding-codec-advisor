# BigBench progress

Updated 29 Dec 2026, 08:30 IST. Written automatically about every 30 minutes while the PC is on.

**Cluster:** running

**Timed runs:** 1027 of 1800 (57%)

**Last finished:** round 2, hive, `orc_advisor`, at 29 Dec, 08:29 IST

**Expected end:** 30 Dec, 12:12 IST (estimate from the speed so far)

## Layouts finished

| Round | Engine | Layouts (30 queries each) |
| --- | --- | --- |
| 1 | spark | 10 of 10: `orc_advisor`, `orc_default`, `orc_none`, `orc_snappy`, `orc_stats`, `parquet_advisor`, `parquet_default`, `parquet_none`, `parquet_snappy`, `parquet_stats` |
| 1 | hive | 10 of 10: `orc_advisor`, `orc_default`, `orc_none`, `orc_snappy`, `orc_stats`, `parquet_advisor`, `parquet_default`, `parquet_none`, `parquet_snappy`, `parquet_stats` |
| 2 | spark | 10 of 10: `orc_advisor`, `orc_default`, `orc_none`, `orc_snappy`, `orc_stats`, `parquet_advisor`, `parquet_default`, `parquet_none`, `parquet_snappy`, `parquet_stats` |
| 2 | hive | 4 of 10: `orc_snappy`, `parquet_none`, `parquet_snappy`, `parquet_stats` |
| 3 | spark | 0 of 10 |
| 3 | hive | 0 of 10 |

## Problems

Queries that needed a second try: 30.

- Round 1, hive, `parquet_advisor`: q05 failed or gave a different answer twice
- Round 1, hive, `parquet_default`: q05 failed or gave a different answer twice
- Round 1, hive, `parquet_none`: q05 failed or gave a different answer twice
- Round 1, hive, `parquet_snappy`: q05 failed or gave a different answer twice
- Round 1, hive, `parquet_stats`: q05 failed or gave a different answer twice
- Round 1, spark, `orc_default`: q05 failed or gave a different answer twice
- Round 1, spark, `parquet_advisor`: q05 failed or gave a different answer twice
- Round 1, spark, `parquet_stats`: q05 failed or gave a different answer twice
- Round 2, hive, `parquet_none`: q05 failed or gave a different answer twice
- Round 2, hive, `parquet_snappy`: q05 failed or gave a different answer twice
- Round 2, hive, `parquet_stats`: q05 failed or gave a different answer twice
- Round 2, spark, `orc_default`: q05 failed or gave a different answer twice
- Round 2, spark, `parquet_stats`: q05 failed or gave a different answer twice

## Steps

- 27 Dec, 18:11: Rehearsal started (scale factor 1)
- 27 Dec, 18:58: Rehearsal finished
- 27 Dec, 18:58: Building our layouts at scale factor 30
- 27 Dec, 19:39: All 10 layouts are built and backed up
- 27 Dec, 19:39: Timed rounds started: 3 rounds, 10 layouts, 1800 runs
- 27 Dec, 19:39: round 1 spark
- 27 Dec, 20:19: First Hive layout, ahead of its turn, to test Hive at scale factor 30
- 27 Dec, 21:32: Timed rounds started: 3 rounds, 10 layouts, 1800 runs
- 27 Dec, 21:32: round 1 spark
- 28 Dec, 03:29: round 1 hive
- 28 Dec, 16:07: Round 1 of 3 is finished on both engines 4
- 28 Dec, 16:07: round 2 spark
- 28 Dec, 16:10: Pause: checking q05 inside Hive
- 28 Dec, 16:19: Timed rounds started: 3 rounds, 10 layouts, 1800 runs
- 28 Dec, 16:19: round 1 spark
- 28 Dec, 16:33: round 1 hive
- 28 Dec, 17:48: Round 1 of 3 is finished on both engines 4
- 28 Dec, 17:48: round 2 spark
- 29 Dec, 00:47: round 2 hive

## What is being run

BigBench at scale factor 30, all 30 queries, on Hive and Spark, 3 rounds, 10 layouts: the paper's 6 (replication), our 2 (advisor) and 2 built from statistics only, without the workload (ablation). A paired Wilcoxon signed-rank test per query follows at the end.

Times, sizes and answers are left out here because of the benchmark's licence. Our workloads are derived from TPC-DS and TPCx-BB. The results are not comparable to published TPC Benchmark Results, as they do not follow the full TPC specifications.
