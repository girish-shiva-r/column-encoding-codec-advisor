# BigBench (TPCx-BB) SF30 results (Dataproc, 27-31 Dec 2026)

Cluster: Dataproc 2.2.90 (Spark 3.5.3, Hive 3.1.3 on Tez), 1 master + 3 workers `n2-standard-8`.
Three rounds of all 30 queries on 10 layouts and 2 engines; the file cache is emptied on every node before each query.

| Path | What |
|---|---|
| `timed_runs/bigbench_sf30_{spark,hive}.jsonl` | Every attempt, one JSON line per query run (`bd17/timed_run.py`), also the ones that were run again |
| `timed_runs/final.jsonl` | The 1,800 accepted runs, made by `bd17/cloud/clean_runs.py` |
| `timed_runs/significance_final.txt` | Paired Wilcoxon tests, Holm-corrected (`bd17/significance.py`) |
| `encoding_test/` | 180 Spark runs: the Parquet advisor against the same codecs with the usual encodings (`parquet_codec_only`) |
| `storage.txt`, `disk.txt` | Layout, files, bytes; the measured disk speed |
| `tables/`, `figures/` | Result tables and figures, made by the scripts in `bd17/analysis/` |
| `logs/` | Logs of the builds, checks and timed runs. The home folder and project id are replaced by `~` and `<project-id>` |

q05 trains a model whose precision changes from run to run. During round 2 its check was changed to the AUC score only
(within 2%), and `clean_runs.py` applies this rule to all rounds. Some lines in the raw files are therefore marked
`"same": false` although they are accepted.

Not here, because of the kit's licence: the kit, its queries, the generated data, the query answers, and the per-column
files (profile, costs, reads, plans), which would show the kit's table definitions.

Our workloads are derived from TPC-DS and TPCx-BB. The results are not comparable to published TPC Benchmark Results,
as they do not follow the full TPC specifications.
