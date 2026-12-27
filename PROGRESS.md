# BigBench progress

Updated 27 Dec 2026, 19:00 IST. Written automatically about every 30 minutes while the PC is on.

**Cluster:** running

**Timed runs:** not started

## Steps

- 27 Dec, 18:11: Rehearsal started (scale factor 1)
- 27 Dec, 18:58: Rehearsal finished
- 27 Dec, 18:58: Building our layouts at scale factor 30

## What is being run

BigBench at scale factor 30, all 30 queries, on Hive and Spark, 3 rounds, 10 layouts: the paper's 6 (replication), our 2 (advisor) and 2 built from statistics only, without the workload (ablation). A paired Wilcoxon signed-rank test per query follows at the end.

Times, sizes and answers are left out here because of the benchmark's licence. Our workloads are derived from TPC-DS and TPCx-BB. The results are not comparable to published TPC Benchmark Results, as they do not follow the full TPC specifications.
