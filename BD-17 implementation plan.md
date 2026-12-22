# BD-17 implementation plan

Updated 22 December 2026. Submission: 31 December 2026. This replaces every earlier plan.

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
| Data size in the cloud | Scale factor chosen after the practice run, 30 as the starting choice | Scale factor 10 |
| Rounds | 3, as in the paper; every round is reported | 1, more if time allows |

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

The same 6 replication layouts are the baselines for our 2, so nothing is run twice.

## Where the work runs

| On the PC | On Google Cloud |
| --- | --- |
| Making the data (the BigBench generator never leaves the PC) | Building the 8 layouts at the larger size |
| Correctness checks at scale factor 1 | All timed runs, both benchmarks, both engines |
| Results tables and report | |

Cloud: Dataproc 2.2.90 with Spark 3.5.3 and Hive 3.1.3, the PC's versions; 1 master and 3 workers, `n2-standard-2`. Scripts are in `bd17/cloud/`. Python and Hive's Java and Tez versions differ from the PC, so correctness is checked again there first.

## Status

| Work | State |
| --- | --- |
| Both benchmarks give correct answers at scale factor 1, both engines, both formats | Done; BigBench q28 is 3.1% off on Precision (limit 2%) everywhere |
| Profiling, compatibility check, query columns, column costs at scale factor 1 | Done |
| Layouts at scale factor 1 | All 16 built; codecs, encodings, row counts and file counts checked |
| ORC advisor correctness | Done on both engines and both benchmarks; same q28 difference as every other layout |
| Parquet advisor correctness | TPC-DS done on Spark; the rest is running |
| BigBench data for the cloud | Scale factor 30 made and loaded: 23 tables, 763 million rows |
| Cloud account, practice run, timed runs, report | Not started |

## Schedule

| Date | Work |
| --- | --- |
| 22-23 Dec | Check the Parquet advisor answers on both engines, make the larger data, open the Google Cloud trial |
| 24 Dec | Practice run in the cloud: correctness, then real time and cost per run |
| 25 Dec | Upload data, build the 8 layouts |
| 26-28 Dec | BigBench timed runs |
| 29 Dec | TPC-DS timed run, spare time for reruns |
| 30 Dec | Results tables, charts, report |
| 31 Dec | Final read and submission |

If the practice run is too slow for these dates, the BigBench scale factor drops to 10 and the 3 rounds stay. One person carries the work for now; it will be split again when the second member joins.

## Rules

- A failed Hive query can make later queries return 0 rows, so Hive restarts after every failure, and the query is run again.
- Every query keeps the same settings on every layout. Hive on the PC: `hive.vectorized.input.format.supports.enabled=none`, map joins off, table statistics on; q2 also needs `hive.optimize.shared.work=false`. Map joins are checked again on the cluster.
- Both engines read the same advisor files, so only options both can read are used. Hive 3.1.3 cannot read zstd, or the LZ4 Parquet files PyArrow writes.
- Every script is tried on small data before a long or paid run. Only measured results are reported.
- BigBench is licensed: the kit, its queries, and anything made from them (profiles, costs, results) stay out of this repository.
- The cluster is deleted after every session. The trial account is never upgraded.

Our workloads are derived from TPC-DS and TPCx-BB. The results are not comparable to published TPC Benchmark Results, as they do not follow the full TPC specifications.

## Known limits of the advisor

- Decode times come from PyArrow, not from the Java readers in Hive and Spark.
- The workload model counts how many queries read a column; it ignores data a filter skips.
- ORC allows one codec per file, so the ORC advisor cannot mix codecs inside a table.
- `measure_costs.py` loads whole tables into memory, so larger data needs a sample or a bigger machine. This must be settled before the cloud run.
