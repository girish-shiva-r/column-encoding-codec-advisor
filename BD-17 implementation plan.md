# BD-17 implementation plan

Dec 21, 2026 · @gsr

BD-17 builds a per-column encoding and codec advisor for ORC and Parquet, and tests it on TPC-DS (all 99 queries) and BigBench (all 30) with Hive 3.1.3 and Spark 3.5.3. SF1 correctness tests and step 1 of the advisor (column profiling) are done. Next come cost estimation, the workload model and SF1 runs on Google Cloud for Review 1, due Dec 24, 2026; SF10 follows as the next stage.

## Status

Correctness testing at SF1 is complete on both engines and both formats; the advisor has one of its five steps done.

| Work item | Owner | Status | Result or next action |
| --- | --- | --- | --- |
| Test stack on the PC (Docker: Hive 3.1.3 on Tez, Spark 3.5.3) | Person 1 | Done | Working; Python 3.9 added to the Hive container |
| TPC-DS SF1 data and Parquet base copy | Person 1 | Done | 24 tables, 19,557,579 rows; counts match in Hive |
| BigBench SF1 data and Parquet base copy | Person 1 | Done | 23 tables, 33,907,536 rows; 1,024 MB text to about 350 MB Parquet |
| TPC-DS SF1 correctness | Person 1 | Done | Spark 103 of 103; Hive 102 of 102 match Spark on Parquet and ORC (q72 excluded) |
| BigBench SF1 correctness | Person 1 | Done | 26 of 30 match the kit’s answers on both engines and formats; 3 k-means queries ran; q28 just outside the 2% limit |
| Step 1: column profiling (`profile_columns.py`) | Person 1 | Done | 769 columns at SF1, 0 mismatches against Spark’s own counts |
| Six uniform layouts (`make_layout.py`) | Person 1 | Done | Paper’s Table 7 settings, checked in the written files |
| Step 2: workload model | Person 2 | In progress | Merge `main`, read `bd17/tpcds_queries/`, all tables |
| Step 3: cost estimation | Person 1 | Not started | Starts with the engine compatibility check |
| Step 4: decision | Person 2 | Not started | Needs steps 1 to 3 |
| Step 5: advisor layout writer | Both | Not started | Parquet per column, ORC per file |
| Timed trial on the PC | Person 1 | Not started | Checks timing, CPU time and cache clearing before the cloud |
| SF1 runs on Google Cloud | Both | Not started | Person 1 BigBench, Person 2 TPC-DS |
| SF10 data | Person 1 | In progress | TPC-DS generated, not yet converted; BigBench not generated |
| Review 1 report (Word) | Both | Not started | Sections 1 to 8; SF10 stated as a limitation |

## The advisor

The advisor chooses a codec and an encoding for each column from the column’s data and the queries that read it. The base paper (Ivanov and Pergolesi, CCPE 2020) chose one codec per table and ignored the queries.

1. **Column profiling** (Person 1, done at SF1). `profile_columns.py` reads every value of the Parquet base copy and records, per column: distinct values, nulls, value size, runs, sort order, dictionary size and fit, and bits per value as offsets and as differences. Output: `profiles/<benchmark>_sf<n>.json`.
2. **Workload analysis** (Person 2). For each query: the columns it reads, filters, joins and groups by, and a weight per column from how often and how expensively it is read.
3. **Cost estimation** (Person 1). The real size and decode time of each column under each option, measured on the PC with nothing else running.
4. **Decision** (Person 2). Per column, the option with the lowest cost = storage size + (reads × decode time), with a weight that sets storage against speed.
5. **Layout writer** (either). Writes the Parquet advisor layout (codec and encoding per column) and the ORC advisor layout (one codec per file, encoding per column), then checks row counts and values against the base copy.

Rules joining the steps:

- Steps join on `table.column` names.
- Hive and Spark read the same advisor files, so the decision uses only options both engines can read.
- Never choose delta encoding for a decimal column: decimals are stored as fixed-length bytes for Hive, and delta takes only 32-bit and 64-bit integers.
- Use `dict_ratio` only together with `dict_fit_share`: a dictionary over 1 MiB in a row group is dropped by the writer.
- ORC takes one codec per file; only its encodings can vary by column.

## Benchmarks and data

Both benchmarks named in the problem statement are used in full; every layout is made from one cleaned Parquet base copy per benchmark and scale factor.

| Benchmark | Queries | Scale factors | Generated with | Preprocessing |
| --- | --- | --- | --- | --- |
| TPC-DS | 99 queries in 103 files (a/b variants), from Apache Spark v3.5.3’s test resources; q30 column name fixed | SF1 done; SF10 generated, not yet converted | DuckDB’s TPC-DS extension (`gen_tpcds.py`) | Parquet with Hive-readable decimals; row counts checked in Hive |
| BigBench (TPCx-BB 1.7.0) | 30: 20 SQL, 5 with Python scripts, 5 ending in Spark ML | SF1 done; SF10 to generate | PDGF from the licensed kit, run locally only | `load_bigbench.py`: reads the kit’s table definitions at run time, checks field counts, types and nulls, writes Parquet |

Our workloads are derived from TPC-DS and TPCx-BB. The results are not comparable to published TPC Benchmark Results, as they do not follow the full TPC specifications.

## Layouts and runs

Each benchmark runs on 8 layouts × 3 rounds × 2 engines = 48 runs. The 6 uniform layouts repeat the base paper (its Table 7) and double as the baselines for the advisor.

| Layout | Format | Codec | Row group or stripe | Role |
| --- | --- | --- | --- | --- |
| `orc_default` | ORC | zlib | 64 MB stripe, 256 KB buffer | Replication, Hive default |
| `orc_none` | ORC | none | 256 MB stripe, 1 MB buffer | Replication |
| `orc_snappy` | ORC | Snappy | 256 MB stripe, 1 MB buffer | Replication |
| `parquet_default` | Parquet | none | 128 MB row group, 1 MB page | Replication, Hive default |
| `parquet_none` | Parquet | none | 256 MB row group, 1 MB page | Replication |
| `parquet_snappy` | Parquet | Snappy | 256 MB row group, 1 MB page | Replication |
| ORC advisor | ORC | one per file, chosen | Encoding chosen per column | Our method |
| Parquet advisor | Parquet | chosen per column | Encoding chosen per column | Our method |

- **Metrics:** storage size, query time and CPU time, per query and layout.
- **Fairness:** the same engine settings for a query on every layout; file cache cleared before each query; EXPLAIN plans saved per layout, since file sizes can change the join plan.
- **Data check:** every layout has the same row counts and column types as the base copy.
- At SF1 most files are below 128 MB, so `parquet_default` and `parquet_none` come out nearly the same; the report says so.
- **Where:** Google Cloud Dataproc 2.2 clusters (Hive 3.1.3 on Tez, Spark 3.5.3), 1 master + 3 workers `n2-standard-2`; Hive timed with beeline on the master.

## Fixed settings and exceptions

The SF1 tests produced these rules; each applies to every layout, so the comparison stays fair, and each is reported.

| Setting or exception | Applies to | Reason |
| --- | --- | --- |
| `hive.vectorized.input.format.supports.enabled=none` | All Hive queries | Hive 3.1.3 decimal64 bug |
| Map joins off, with table statistics | All Hive queries on the PC | Without statistics, map joins silently drop rows (q54, q64); with them, q33, q45 and q56 hang in Tez local mode. Recheck on the cluster, starting with map joins on |
| `hive.optimize.shared.work=false` | TPC-DS q2 on Hive | Hive builds an invalid Tez plan for q2 on ORC |
| q72 excluded, on both engines | TPC-DS | Its plan creates about 1.18 billion intermediate rows at SF1 and did not finish in 30 minutes on Hive |
| Hive restarted at fixed points in long runs | All Hive runs | q20 ran out of Hive’s 4 GB heap after 19 queries in a row |
| `spark.sql.storeAssignmentPolicy=LEGACY` | BigBench on Spark | The kit inserts strings into bigint columns, as Spark 2 allowed |
| Tab separator added to Python steps, in a temporary copy | BigBench q02, q04, q30 on Spark | Spark 3.5 joins the columns with `\x01` inside a view |
| q28 reported as outside the limit | BigBench | Precision 0.8702 vs 0.8976 (3.1%), F1 0.7230 vs 0.7391 (2.2%), the same on every engine and format; likely our newer Spark ML |
| ML step of q05, q20, q25, q26, q28 runs on Spark | BigBench on Hive too | As the kit does; Hive’s tables are handed over as Parquet |

## Work plan

Work runs in four stages; the advisor’s steps 2 to 5 at SF1 on the PC come before any paid cloud time.

### Stage 1: the advisor at SF1, on the PC

- [ ] Compatibility check: which encodings and codecs both Hive 3.1.3 and Spark 3.5.3 read correctly (delta, ORC LZ4, per-column Parquet codecs from the advisor’s writer) — Person 1
- [ ] Cost estimation: size and decode time per column and option — Person 1
- [ ] Workload model for TPC-DS: merge `main` into `person2-workload-model`, point it at `bd17/tpcds_queries/`, all tables — Person 2
- [ ] Workload model run on BigBench queries, on the PC with the local kit — Person 1
- [ ] Decision step, with the rules above — Person 2
- [ ] Advisor layout writer, with row-count and value checks — both
- [ ] Build the 8 layouts of each benchmark at SF1 — Person 1
- [ ] Timed trial: one round on the PC to test timing, CPU time (Hive `hive.tez.exec.print.summary`, Spark task metrics) and cache clearing — Person 1

### Stage 2: SF1 on Google Cloud

- [ ] Each person opens a free trial (8 vCPU cap, $300 for 90 days), sets budget alerts at $100, $200 and $250, and never upgrades the account
- [ ] Pilot cluster (about $1): correctness check first, then a few timed queries
- [ ] 48 runs per benchmark: Person 1 BigBench, Person 2 TPC-DS
- [ ] Results tables: storage, time and CPU per layout and engine

### Stage 3: Review 1 report (Word)

- [ ] Sections: problem, method with block diagram, datasets and preprocessing, setup, results, limitations, conclusion, GitHub link
- [ ] Results that have not run are listed as planned work, never as done

### Stage 4: SF10

- [ ] Generate BigBench SF10, then delete every copy of the data generator
- [ ] Convert TPC-DS SF10 into the Parquet base copy (about 20 GB)
- [ ] Profile, run the advisor and repeat the cloud runs at SF10
- [ ] If credit remains: about 10 scan-heavy queries at SF30 or more on the main layouts

## Team split

Each person owns one benchmark on the cloud and two or three advisor steps, and both work with Hive and Spark.

|  | Person 1 | Person 2 |
| --- | --- | --- |
| Benchmark on the cloud | BigBench (holds the kit licence) | TPC-DS |
| Advisor steps | 1 Profiling, 3 Cost estimation | 2 Workload analysis, 4 Decision |
| Shared | Step 5 layout writer, PC testing, report | Step 5 layout writer, result charts, report |
| Done so far | Test stack, SF1 data and checks for both benchmarks, profiler, layout script | Workload model v2 on Spark plans (branch `person2-workload-model`) |

Each commits their own code under their own name in the public repo [column-encoding-codec-advisor](https://github.com/girish-shiva-r/column-encoding-codec-advisor). Which machine ran a timing is not a contribution.

## Rules

- **BigBench licence:** academic use only. The kit, its queries, table definitions and anything derived from them (profiles, results) never go into the repo or to anyone else; Person 2 needs their own download. The data generator never goes to the cloud. Licence prompts are accepted only by the licence holder.
- **Test before runs:** run every script at tiny scale on the same setup, and test parsers on real output, before any long or paid run.
- **One job at a time when timing:** no timed run shares a machine with another job.
- **Git:** code only in the repo; data, results and profiles stay on the PC or the cluster. Each push is checked for kit content first.
- **Cloud:** Dataproc Clusters, never Serverless (it has no Hive); always set machine types, since the default cluster exceeds the trial’s 8 vCPU cap; delete clusters after each session.

## Risks and open decisions

The largest risk is that Hive cannot read delta encoding, which would remove the advisor’s biggest single saving.

| Risk | Effect | Fallback |
| --- | --- | --- |
| Hive 3.1.3 cannot read delta-encoded Parquet | BigBench `inv_item_sk` stays at about 45 MB with a dictionary instead of about 1 MB | Dictionary and codec choices only; report delta as a Spark-only gain |
| SF1 data is too small to show time differences | Query times look alike across layouts | Lead with storage and CPU time; call SF1 times preliminary; SF10 tests speed |
| Cloud costs run over | Runs stop part-way | Pilot first, budget alerts, one benchmark per account |
| Map-join behaviour differs on the cluster | Wrong or hanging queries | Correctness check before timing; map joins off on every layout if needed |
| Hive runs out of memory in long runs | Failed queries | Restarts at fixed points, the same for every layout |
| BigBench generator licence has a 30-day clause with an unclear start | Cannot generate more data later | Generate SF10 soon; get the licence again if needed |

Open decisions:

- [ ] Ask the professor whether SF1 results are enough for Review 1
- [ ] Number of rounds per layout, after the PC timing trial (3 planned)
- [ ] Weight between storage and speed in the decision step
- [ ] Whether to add a data-only advisor (no workload) as an extra comparison
