# TPC-DS SF10 results (Dataproc, 26–30 Dec 2026)

Copied from the bucket `gs://bd-17-518713-bd17/tpcds_sf10/`. Cluster: Dataproc 2.2.90 (Spark 3.5.3, Hive 3.1.3 on Tez),
1 master + 3 workers `n2-standard-2`. One round; file cache emptied on every node before each query.

| Folder | What |
|---|---|
| `timed_runs/` | Round 1. Spark: all 10 layouts (6 paper layouts, `orc/parquet_advisor`, ablation `orc/parquet_stats` in the same session). Hive: the 6 paper layouts and the 2 advisor layouts. One JSON line per query run (`timed_run.py`); logs of each step |
| `timed_sample/` | 6-query sample on the 8 layouts, used to estimate the run time |
| `advisor/` | Advisor inputs and outputs at SF10: `costs.json` (measured size and decode time per column and option), `reads.json` (query reads per column), `plan.json` (the advisor's choice), `reads_stats.json` and `plan_stats.json` (ablation: every column read once), `disk.txt` (measured disk speed), `storage.txt` (files and bytes of the 8 layouts in HDFS) |

Significance (paired Wilcoxon per query, Holm-corrected):

    python3 bd17/significance.py --metric wall|query|cpu results/tpcds_sf10/timed_runs/*.jsonl

`query` removes one engine start-up per engine (the median `start_s`). Sizes of the ablation layouts are not in
`storage.txt` (built later): `orc_stats` 3,067,875,976 bytes, `parquet_stats` 3,069,154,289 bytes (`gcloud storage du`, 28 Dec).
