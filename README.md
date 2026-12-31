# BD-17: Column-Level Encoding and Codec Advisor for ORC/Parquet in Hive and Spark SQL

22AIE312 Big Data Analytics capstone, Amrita Vishwa Vidyapeetham, Chennai.

Base paper: T. Ivanov and M. Pergolesi, "The impact of columnar file formats on SQL-on-Hadoop engine performance:
A study on ORC and Parquet", *Concurrency and Computation: Practice and Experience*, 2020,
[doi:10.1002/cpe.5523](https://doi.org/10.1002/cpe.5523).

The base study picks one codec for a whole table. This project builds an **advisor that picks the encoding and the
codec for each column**, from the column's statistics, the measured size and decode time of every option, and how
many queries read the column. We replicate the base study and evaluate the advisor on **Hive 3.1.3** and
**Spark SQL 3.5.3** on Google Cloud Dataproc.

**Report:** [`docs/BD17_Report.pdf`](docs/BD17_Report.pdf)

## Team

| Person | Part |
|---|---|
| Girish Shiva R | BigBench (TPCx-BB) at scale factor 30: replication, advisor, ablations, 3 rounds |
| Deepak E L | TPC-DS at scale factor 10: cloud setup, advisor, ablation, timed runs, significance tests |

## Headline results

| | BigBench SF30 | TPC-DS SF10 |
|---|---|---|
| Parquet advisor size vs smallest base Parquet layout (Snappy) | **39.2% smaller** | **30.2% smaller** |
| ORC advisor size vs ORC default (zlib) | 26.4% larger | 24.1% larger |
| Spark SQL query time, advisor vs base layouts | 3.1 to 4.2% faster than 4 of the 6 | +6.4% vs ORC default; ties or small losses elsewhere |
| Hive query time | no significant change | +1.8% vs ORC default; small losses vs no codec / Snappy |
| Encoding alone (same codecs) | 17.1% smaller, 3.9% less CPU | not run |

In short: the advisor mainly **saves storage without slowing queries down**. For ORC it trades about 25% more
space for speed. All 3,816 timed runs gave accepted answers. Details, tables and limitations are in the report.

## Repository layout

| Path | What |
|---|---|
| `bd17/` | Source: data generation, layouts, profiling, cost measurement, advisor, answer checks, timed runs, significance test |
| `bd17/cloud/` | Google Cloud / Dataproc scripts: project setup, cluster, HDFS loading, layout builds, unattended run chain with phone alerts |
| `bd17/tpcds_queries/` | The 103 TPC-DS query files used (q72 is skipped in the timed runs) |
| `results/tpcds_sf10/` | TPC-DS SF10 timed results, advisor inputs and plans, storage sizes ([its README](results/tpcds_sf10/README.md)) |
| `results/bucket/` | Every other small file from the project's Cloud Storage bucket: cluster logs, codec checks, reference answers, layout manifests, answer checks, SF1 advisor files ([its README](results/bucket/README.md)) |
| `results/bigbench_sf30/` | BigBench SF30: every timed run, the encoding test, logs, sizes, result tables and figures ([its README](results/bigbench_sf30/README.md)) |
| `results/pc_sf1_logs/` | Logs of the layout builds, correctness checks and cost measurement on the PC |
| `bd17/analysis/` | Scripts that turn the raw runs into the tables and figures of the report |
| `docs/` | Report, BigBench progress log |
| `BD-17 implementation plan.md`, `Plan - Person 1 BigBench.md`, `Plan - Person 2 TPC-DS.md` | The plans the work followed, with progress notes |
| `Paper_Notes.md` | Notes on the base paper |

### Main source files (`bd17/`)

| Step | File |
|---|---|
| Generate TPC-DS data | `gen_tpcds.py`, `tpcds_base.py` |
| Load BigBench data (kit not included, see licence note) | `load_bigbench.py` |
| Write the 6 base layouts and the ORC advisor layout | `make_layout.py` |
| Column statistics | `profile_columns.py` |
| Which codecs and encodings both engines can read | `compat_check.py` |
| Size and decode time of every option per column | `measure_costs.py` |
| Queries that read each column (workload) | `query_columns.py` |
| Advisor decision and Parquet advisor layout | `advise.py` |
| Answer checks on both engines | `tpcds_smoke_spark.py`, `tpcds_smoke_hive.py`, `bigbench_smoke.py`, `compare_results.py` |
| Timed runs (cache emptied before every query) | `timed_run.py` |
| Paired Wilcoxon test per query, Holm-corrected, effect size | `significance.py` |

## How to reproduce (TPC-DS)

On a PC with Docker (Spark and Hive containers, see `Dockerfile.spark`): generate data with `gen_tpcds.py`, build
layouts with `make_layout.py`, run `advise.py`, then `timed_run.py`. Each script explains its use at the top.

On Google Cloud (Dataproc 2.2, 1 master + 3 workers `n2-standard-2`):

```
bash bd17/cloud/setup_gcp.sh            # project, bucket, APIs
bash bd17/cloud/cluster.sh              # create the cluster
bash bd17/cloud/build_all.sh <bucket>   # on the master: codec check, 8 layouts at SF1 and SF10, answer checks
bash bd17/cloud/after_build.sh <bucket> # timed sample, ablation layouts, timed rounds, then stops the cluster
python3 bd17/significance.py --metric query results/tpcds_sf10/timed_runs/*.jsonl
```

`--metric` is `wall`, `query` (engine start-up removed) or `cpu`.

## BigBench licence note

The BigBench (TPCx-BB) kit, its data generator, its queries, the generated data and the query answers are not in this
repository because of the kit's licence. Our own measurements (run times, CPU times, sizes, logs) are in
`results/bigbench_sf30/`, and `docs/bigbench_progress.md` records what was run. Our workloads are derived from TPC-DS and TPCx-BB; the
results are not comparable to published TPC Benchmark Results, as they do not follow the full TPC specifications.
