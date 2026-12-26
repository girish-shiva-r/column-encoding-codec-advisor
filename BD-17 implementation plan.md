# BD-17 implementation plan

Updated 26 December 2026. Submission: 31 December 2026. This replaces every earlier plan.

The work is split between two people, each with their own Google Cloud account. Daily tasks, hours and credit are in the two personal plans:

- [Person 1: BigBench](<Plan - Person 1 BigBench.md>)
- [Person 2: TPC-DS](<Plan - Person 2 TPC-DS.md>)

## What we are asked to deliver

BD-17: Column-Level Encoding and Codec Advisor for ORC/Parquet in Hive and Spark SQL. Base paper: Ivanov and Pergolesi, CCPE 2020, https://doi.org/10.1002/cpe.5523. The paper chose one codec for a whole table; we choose per column, using the column's data and the queries that read it.

| Objective | How we meet it |
| --- | --- |
| 1. Replicate the study | The paper's 6 layouts, all 30 BigBench queries, on Hive and Spark |
| 2. Column statistic profiling | `profile_columns.py` on every column |
| 3. Advisor model | `compat_check.py`, `query_columns.py`, `measure_costs.py`, `advise.py` |
| 4. Evaluation on Hive and Spark SQL | Our 2 advisor layouts against the paper's 6, on both engines |

Metrics from the brief: storage size, query time, CPU decode cost.

## Benchmarks

| | BigBench (main) | TPC-DS (second) |
| --- | --- | --- |
| Why | The base paper's only benchmark | Named in our brief |
| Queries | All 30 | 102 of 103 files (q72 left out: it did not finish on Hive) |
| Data size in the cloud | Scale factor 30; drops to 10 if the practice run is too slow | Scale factor 10 |
| Rounds | 3, as in the paper; every round is reported | 1, up to 3 if time allows |
| Layouts | All 8 (replication and advisor) | All 8, the paper's 6 as the comparison; 4 if the practice run is too slow (advisor only) |

The paper used scale factor 1000 on 4 larger machines. Ours is smaller, and the report says so. The file cache is cleared before every timed query, so data left in memory does not help a layout.

## The 8 layouts

| Layout | Codec | Role |
| --- | --- | --- |
| `orc_default` | zlib | Replication |
| `orc_none` | none | Replication |
| `orc_snappy` | Snappy | Replication |
| `parquet_default` | none | Replication |
| `parquet_none` | none | Replication |
| `parquet_snappy` | Snappy | Replication |
| `orc_advisor` | one per table, encoding per text column | Ours |
| `parquet_advisor` | codec and encoding per column | Ours |

On BigBench, the same 6 replication layouts are the baselines for our 2, so nothing is run twice.

## Where the work runs

| On the PC | On Google Cloud |
| --- | --- |
| Making the data (the BigBench generator never leaves the PC) | Building the 8 layouts at the larger size |
| Correctness checks at scale factor 1 | All timed runs, both benchmarks, both engines |
| Results tables and report | |

Cloud: Dataproc 2.2.90 with Spark 3.5.3 and Hive 3.1.3, the PC's versions; 1 master and 3 workers, `n2-standard-2`, one such cluster per account. The layouts are kept in HDFS with 2 copies, and backed up in each person's own bucket. Scripts are in `bd17/cloud/`. Python and Hive's Java and Tez versions differ from the PC, so correctness is checked again there first.

## Status (26 December)

| Work | State |
| --- | --- |
| Both benchmarks give correct answers at scale factor 1, both engines, both formats | Done; BigBench q28 is 3.1% off on Precision (limit 2%) on every layout |
| Profiling, compatibility check, query columns, column costs at scale factor 1 | Done |
| All 8 layouts of both benchmarks at scale factor 1 | Done; codecs, encodings, row counts and file counts checked |
| Correctness of our 2 advisor layouts, both benchmarks, both engines | Done; BigBench q19 failed once on Hive and passed on rerun (see Rules) |
| Data for the cloud: BigBench 30 (763 million rows), TPC-DS 10 (191.5 million rows) | Made, loaded and profiled |
| Timed run script `timed_run.py`: time, CPU time, cache cleared before each query | Works on the PC on a few queries; needs its cloud version |
| Column costs on large tables, from a sample | Works; checked against the full measurement |
| Cloud version of the scripts, practice run, timed runs, report | Not started |

## Schedule

| Date | Person 1: BigBench | Person 2: TPC-DS |
| --- | --- | --- |
| 26 Dec | Account, cloud timed run script, upload, small test | Account, cluster and HDFS scripts, small test |
| 27 Dec, until noon | Build 8 layouts, practice run, decide the size | Build 8 layouts, practice run, decide 8 or 4 layouts |
| 27 Dec, noon, to 29 Dec | 3 timed rounds | 1 timed round, more if time allows |
| 30 Dec | Reruns, delete cluster, report | Reruns, delete cluster, report |
| 31 Dec | Final read and submission | Final read and submission |

No timed run is done twice: each person runs only their own benchmark.

## Rules

- A failed Hive query can make later queries return 0 rows, so Hive restarts after every failure, and the query is run again.
- BigBench q18 and q19 can fail at random when they share one Hive process on the PC (the kit's sentiment helper cannot load its model), so Hive restarts before each. To be checked on the cluster.
- Every query keeps the same settings on every layout. Hive on the PC: `hive.vectorized.input.format.supports.enabled=none`, map joins off, table statistics on; q2 also needs `hive.optimize.shared.work=false`. Map joins are checked again on the cluster.
- Both engines read the same advisor files, so only options both can read are used. Hive 3.1.3 cannot read zstd, or the LZ4 Parquet files PyArrow writes.
- Every script is tried on small data before a long or paid run. Only measured results are reported.
- BigBench is licensed: the kit, its queries, and anything made from them (profiles, costs, results) stay out of this repository.
- The cluster stays on during the tests, is stopped for long breaks, and is deleted only at the end, after the results are saved. Its auto-delete must be turned off first. The trial accounts are never upgraded.

Our workloads are derived from TPC-DS and TPCx-BB. The results are not comparable to published TPC Benchmark Results, as they do not follow the full TPC specifications.

## Known limits of the advisor

- Decode times come from PyArrow, not from the Java readers in Hive and Spark.
- The workload model counts how many queries read a column; it ignores data a filter skips.
- ORC allows one codec per file, so the ORC advisor cannot mix codecs inside a table.
- Large tables are measured on a sample of whole files. On two TPC-DS tables at scale factor 1 (`store_sales`, `inventory`) the sizes were within 0.2% (median), and the sampled plan's predicted read time was 1.4 to 1.6% worse; measuring the full tables twice already gives 0.9 to 1.5%.
- Many columns have options that are nearly equal, so repeated measurements choose differently for some of them, at little cost.
