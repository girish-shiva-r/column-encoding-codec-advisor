# BD-17 implementation plan

Dec 11, 2026 · @gsr

## Summary

The pilot already supports our main claim: a per-column advisor made a 170 MB file where Spark's default makes 257 MB (34% smaller), with recurring queries no slower. Next we make that result trustworthy: fix the measurement noise and bugs, repeat the base paper on Hive and Spark, add one real dataset, and test one workload shift. The plan takes about 17 working days.

1. **Phase 0:** move the pilot into Docker, fix its bugs, and run 4 compatibility checks.
2. **Phase 1:** repeat the base paper's uniform ORC/Parquet tests on Hive 3 and Spark 3.5 at TPC-DS SF1 (objective 1).
3. **Phase 2:** cost model v2, with an I/O term, exact dictionary sizes and checks against the full file.
4. **Phase 3:** workload model v2, with columns read from Spark's query plan and weights from bytes actually read.
5. **Phase 4:** optimiser v2, with a per-query slowdown cap and an ORC version.
6. **Phase 5:** evaluation with confidence intervals, a real dataset, ablations, one drift test and the demo.

Only 9 of the 20 surveyed papers drive what we build; 6 more back a design choice, and 5 stay as background. Five methods from outside the survey fill the gaps. The pilot code is in `E4_workload_vs_dataonly/` and the Docker stack is in `~/bd17-env/`.

## What the pilot shows

The pilot used a 4M-row, 26-column table shaped like TPC-DS `store_sales`, Spark 3.5 in local mode, 12 recurring query templates and 3 unseen ones. Recurring time is the frequency-weighted sum of the test queries, as the median of 3 shuffled rounds.

| Configuration | File size (MB) | Recurring time (s) | Source |
| --- | --- | --- | --- |
| Uniform DICT+SNAPPY (Spark default) | 257.2 | 20.1–26.4 | all runs |
| Uniform DICT+ZSTD1 | 198.9 | 23.5 | confirm |
| Codec only, smallest (BD-20 style) | 198.1 | 21.7 | ablation |
| Encoding only, smallest | 214.8 | 19.7 | ablation |
| Full advisor, smallest (encoding + codec) | 169.7 | 19.0 | ablation |
| Workload-aware plan at 199 MB | 199.0 | 18.1 | confirm |
| Data-only plan at 200 MB | 200.0 | 20.0 | confirm |
| Predictor plan (learned model, BD-20 style) | 190.8 | 20.2 | E6 |

Four findings carry into the final project:

- **Choosing the encoding matters, not just the codec.** Encoding plus codec reaches 169.7 MB; codec alone stops at 198.1 MB.
- **Workload awareness pays off when decode speed is constrained.** In E5, at the same predicted decode-time budget (68% of the default's), the workload-tuned plan was 169.8 MB and the data-only plan 292.6 MB. The data-only plan has to make every column fast, including the 4 columns no query reads.
- **A plan robust across 3 workload scenarios costs little.** The robust plan was 172.8 MB and the fastest or near-fastest in each scenario (A 10.5 s, B 7.1 s, C 6.7 s, against 12.2 / 8.2 / 7.3 s for the default).
- **Measuring on a sample beats predicting.** The learned size predictor had a median error of 17% and a 90th-percentile error of 80%, and its plan was 12% larger than the measured one.

## Weaknesses in the pilot

Timing noise is the biggest problem: the same default file measured 26.4 s in one run and 20.1 s in another, a 30% swing that is larger than most of the gaps between plans.

| # | Weakness | Effect | Fix (phase) |
| --- | --- | --- | --- |
| 1 | Run-to-run timing noise of about 30% | Differences between plans are not significant | More rounds, bootstrap confidence intervals, a cold-cache track (P0, P5) |
| 2 | Spark spends most of its time in operators, not scanning (AnyBlox finds 90% or more) | Decode savings look small in end-to-end times | Also report scan-only time, and add DuckDB as a scan-bound engine (P5) |
| 3 | `columns_of()` matches names by substring | `ss_net_paid` gets weight from `ss_net_paid_inc_tax` (0.97 instead of 0.86) | Read columns from Spark's plan (P3) |
| 4 | Weights count templates only | Ignores selectivity, row-group pruning and query length | Weight by bytes actually read (P3) |
| 5 | Decode time is measured from page cache | No I/O cost, so it favours larger files | Add a size ÷ bandwidth term (P2) |
| 6 | Sample sizes are scaled linearly | Dictionary size does not grow linearly with rows | Count distinct values per row group exactly with DuckDB, and check against the full file (P2) |
| 7 | Spark and Parquet only | Objective 1 (Hive, ORC) is not covered | Phases 1 and 4 |
| 8 | Our own generated table at one size | Small data hides differences (LakeHelm) | TPC-DS SF1 and SF10 from `dsdgen` (P1) |
| 9 | Paths fixed to `/tmp/bd17exp`, package versions not pinned | Results lost when the container is recreated; rebuilds may break | `BD17_DIR` setting, pinned `Dockerfile.spark` (P0) |

## Papers that shape the method

Nine of the 20 surveyed papers give us something we build; six back a design choice with a finding we cite; the other five stay in the survey as background only.

### Methods we build (9)

| # | Paper | What we build from it | Phase |
| --- | --- | --- | --- |
| 14 | Boissier et al. | Integer program that minimises size under a decode budget, with a per-query slowdown cap | P4 |
| 15 | PTO | Read filter columns and selectivity from query plans; weight long-running queries more | P3 |
| 19 | AutoLiquid | Verify a plan on data before applying it; correct estimates by the measured error; re-advise only past a margin of 1.1× | P2, P5 |
| 16 | WAIR | Rewrite only when savings over a recent window beat rewrite cost; scripted workload shift | P5 |
| 7 | ZipFlow | Cost = transfer time (size ÷ bandwidth) + decode time, not ratio alone | P2 |
| 1 | FastLanes | Fixed pool of options tried on a sample; drop constant columns before trying | P2 |
| 8 | GPU Parquet (Luo et al.) | Try every valid encoding per type; skip compression that saves under 10%. Their insights 3 and 4 are stated to hold on CPUs too | P2 |
| 11 | Snowflake workload | 58% of real filters are on text, against 22% in TPC-DS: add text-filter templates | P3 |
| 13 | UTune | Correct each base estimate by a learned multiplier, applied only when it is consistent across runs; the cyclic drift pattern (the workload changes, then returns) | P2, P5 |

### Findings we cite for a design choice (6)

| # | Paper | Finding | Choice it backs |
| --- | --- | --- | --- |
| 4 | AnyBlox | In Spark, 90% or more of time is in operators; a 40% slower decoder costs about 4% end to end | Report scan-only time beside end-to-end time |
| 3 | Data formats study | ZSTD levels 5→9 gain under 1.5% in size | Keep ZSTD 1 and 3; drop 9 unless it wins |
| 6 | LLM token tables | ZSTD wins when reading from disk, though it decodes more slowly | Run a cold-cache track |
| 10 | PolarStore | Choose ZSTD over LZ4 when bytes saved per extra µs of decode exceed 300 B/µs | Explains our trade-off rate λ as bytes per second of decode |
| 17 | LakeHelm | Gaps between configurations widen with data size | Report time as a ratio to the best configuration; SF10 confirmation run |
| 18 | LayoutPilot | Check that predicted rankings match measured ones before deploying | Ranking-agreement check in P5 |

### Background only (5)

F3 (#2), Nested Parquet (#5), compression accelerators (#9), Redbench (#12) and AutoComp (#20) give no step we build at laptop scale on Hive and Spark. The four papers in `removed_from_survey/` are GPU work and Databricks' history-based optimiser and are not used.

## Methods from outside the survey

Five outside methods fill gaps the 20 papers leave: how to sample, what the closest prior advisors did, how to measure reliably, what problem the optimiser is solving, and real data.

| Source | Technique | Where it goes | Effort |
| --- | --- | --- | --- |
| BtrBlocks (Kuschewski et al., SIGMOD 2023) | Sample about 1% as contiguous slices from evenly spaced regions, then pick each column's scheme on the sample. The pilot's 10-slice sample already follows it | P2: name it as our sampling method; test it against full-column truth | Small |
| LEA (Cen et al., aiDM 2021) and CodecDB (Jiang et al., SIGMOD 2021) | Data-driven encoding advisors that pick from data statistics alone. Both are cited by Boissier (#14) | Related work, and the model for our “data-only” baseline | Small |
| Kalibera & Jones (ISMM 2013); Hoefler & Belli (SC 2015); Mytkowicz et al. (ASPLOS 2009) | Set repetitions from measured variance; report medians with nonparametric confidence intervals; randomise run order to avoid setup bias | P0: pick the number of rounds from a variance pilot; P5: confidence intervals and a paired test | Small |
| Multiple-choice knapsack (Sinha & Zoltners, Operations Research 1979) | One option per column under a budget is this classic problem; the Lagrangian sweep finds the points on its convex hull | P4: report the gap between the pilot's Lagrangian choice and PuLP's exact answer | Small |
| Public BI Benchmark (CWI), or NYC taxi trips | Real tables with real value distributions; FastLanes and BtrBlocks tune on Public BI | P5: run the advisor on one real table so the result does not rest on synthetic data | Medium |

Public BI is preferred: its GitHub repository (cwida/public\_bi\_benchmark) ships 646 real queries across 46 workbooks, plus a CREATE TABLE file per table. Data comes as bzip2 CSV files (41 GB compressed for all workbooks), so download one workbook only, with setup capped at 2 hours before falling back to NYC taxi. Parquet page indexes and bloom filters (both writable from PyArrow) are not adopted. We note them under threats to validity.

## Work plan

The plan is about 17 working days. Phases 0 and 1 come first and in order; phases 2–4 can be split across team members once phase 0 is done. Items marked *(could)* are cut first if time runs short.

### Phase 0: pilot in Docker (2 days)

- [ ] Copy `E4_workload_vs_dataonly/` into `~/bd17-env/work/`; replace `/tmp/bd17exp` with a `BD17_DIR` setting
- [ ] Keep data files off the Mac bind mount: add a named Docker volume (for example `bench`) mounted in both `bd17-spark35` and `bd17-hive3`, and point `BD17_DIR` at it. Code stays in `./work`
- [ ] Fix `columns_of()` substring matching first, since it skews the weights
- [ ] Pin the versions now in the image (pyarrow 17.0.0, pandas 2.0.3, numpy 1.24.4, pulp 3.0.2, scikit-learn 1.3.2, duckdb 1.3.2) in `Dockerfile.spark`
- [ ] Delete the old `costs.json` so costs are measured again on the benchmark PC, then rerun `gen_data.py`, `run.py` and `confirm.py`
- [ ] Cold-run procedure: Clearing Windows' cache does not clear the Docker VM's, so drop the VM's page cache with a one-off privileged container (`docker run --rm --privileged alpine sh -c 'sync; echo 3 > /proc/sys/vm/drop_caches'`) and start a fresh Spark session. Checked on the PC: a 2 GB read takes 0.15–0.36 s warm and about 0.65 s after a drop. After each drop, read a different small file once and discard it, since the first read after a drop once took 7 s
- [ ] Run order: shuffle configurations inside every round; on the warm track, discard one warm-up run per configuration; on the cold track, clear the cache and start a fresh Spark session right before every measured run, with nothing discarded; pause between rounds; start `setup\thermal_log.ps1` before each run (it writes the CPU clock to `/mnt/d/bd17/thermal.csv`). Record the WSL limits (12 CPUs, 11 GB)
- [ ] Variance pilot: run one plan 10 times and set the number of rounds from the spread (Kalibera & Jones)
- [ ] Compatibility checks: Spark 3.5.3's vectorised reader reads each Parquet encoding without falling back (BYTE\_STREAM\_SPLIT may not be supported); DuckDB's `tpcds` extension loads; an equality filter on a dictionary-encoded column skips more row groups than on a plain one. Hive codecs are already checked on the PC: Parquet NONE, SNAPPY and GZIP and ORC NONE, SNAPPY, ZLIB and LZ4 work; ZSTD and LZ4\_RAW fail

**Output:** the pilot reproduced in the container, and a one-page note on the checks. Failed checks drop their option from the plan.

### Phase 1: base-paper replication (3 days)

- [ ] Generate TPC-DS SF1 with DuckDB `dsdgen` (fall back to our generator); load `store_sales` as Hive external tables partitioned by date
- [ ] Workload: our 12 templates plus about 6 TPC-DS queries that read `store_sales`
- [ ] Uniform settings: {ORC, Parquet} × {NONE, SNAPPY, ZLIB/GZIP} on Hive and Spark; ZSTD and LZ4 on Spark only
- [ ] Record file size, query time and CPU time; restart Hive after any failed query and check row counts

**Output:** a table and chart that repeat the base paper on Hive 3 and Spark 3.5 (objective 1).

### Phase 2: cost model v2 (3 days)

- [ ] Option pool: DICT, PLAIN and DELTA × NONE, SNAPPY, LZ4, ZSTD 1 and 3; BYTE\_STREAM\_SPLIT only if phase 0 passed. A column given an explicit encoding is written with the dictionary off
- [ ] Prune options another option beats on both size and time, and compression that saves under 10%
- [ ] Cost per column = size ÷ bandwidth + decode time, with one bandwidth for local SSD and one for cloud storage
- [ ] Dictionary sizes from exact per-row-group distinct counts (DuckDB), not linear scaling
- [ ] Check the sample against full-column truth at 0.1%, 1% and 10%; read real sizes from the Parquet footer and learn a correction multiplier per type, encoding and codec, applied only when it is consistent across runs (AutoLiquid, UTune)

**Output:** a cost table with its error against full files reported.

### Phase 3: workload model v2 (2 days)

- [ ] Columns each query reads from Spark's physical plan (`ReadSchema`, `PushedFilters`)
- [ ] Weight = frequency × measured share of row groups read × query time (PTO)
- [ ] Two string-heavy templates with text equality and LIKE filters (Snowflake)

**Output:** per-column weights read from plans.

### Phase 4: optimiser v2 (3 days)

- [ ] PuLP integer program: minimise size under a total decode budget and a per-query cap of (1 + ε) × the default (Boissier)
- [ ] Report the gap between the Lagrangian choice and the exact answer
- [ ] Keep the pilot's 3-scenario robust plan from `robust.py`
- [ ] Hive rule: Hive's options limited to NONE, SNAPPY and GZIP for Parquet, and NONE, SNAPPY, ZLIB and LZ4 for ORC (no ZSTD in either, checked on the PC)
- [ ] ORC version: one codec per file plus dictionary or direct per column (`orc.column.encoding.direct`), presented as a small extension
- [ ] *(could)* Hot/cold date partitions with different settings (WAIR)

**Output:** an advisor that takes a table, a workload and a budget, and writes the plan.

### Phase 5: evaluation and demo (4 days)

- [ ] Main comparison on Spark at SF1, warm and cold (VM cache dropped, fresh Spark session), rounds set in phase 0, with confidence intervals and a paired test
- [ ] Same comparison on one real table: Public BI, with setup capped at 2 hours; if it is not loaded by then, use NYC taxi
- [ ] Ablations: codec only, encoding only, data only, learned predictor, no per-query cap
- [ ] Drift test with two patterns: one abrupt shift (3 of the 12 templates swapped for queries filtering other columns, as in WAIR) and one cyclic shift (the workload changes and later returns, as in UTune). Compare never re-advising, always re-advising, and one rule: re-advise when the predicted saving over the window is above 1.1 × the rewrite cost (WAIR's trigger with AutoLiquid's margin) and larger than the timing noise
- [ ] Costs of the advisor itself: time to measure options, time to rewrite the table, against the saving
- [ ] SF10 confirmation run of the best plan against the default
- [ ] *(could)* DuckDB check on 3–4 plans; per-column explanation table; ranking agreement

**Output:** the report's results section and a 15-minute live demo.

## Team split

The two of us split by pipeline stage, not by format: one person owns measurement and the cost model, the other the workload model and optimiser. Each writes the experiments that test the other's module. With 2 buffer days this takes about 12 calendar days.

| Days | Person 1: measurement and cost model | Person 2: workload and optimiser |
| --- | --- | --- |
| 1–2 | Together: Phase 0, TPC-DS SF1 plus a tiny dev copy (SF 0.01 from DuckDB), git repo, the 5 shared file formats, variance pilot | Together |
| 3–7 | Phase 1: Spark first, Hive queued overnight. Phase 2: cost model, measured once, on the benchmark PC | Phase 3 on the dev data. Phase 4 using the old `costs.json` until the new one is ready. Start the Public BI download |
| 8–10 | Write and queue X4 (main result), X6 (drift) and X7 (ORC), which test the optimiser | Write and queue X2 (cost accuracy), X3 (vs uniform settings) and X5 (per-query cap), which test the cost model. Public BI runs |
| 11–12 | Buffer, results, report | Buffer, results, report |

Experiment priority, for cutting if time runs short: X4, X3, X1, X2, X6, X5, X7, then SF10 and DuckDB.

Rules:

- **One benchmark machine.** All timed runs, including the cost table's decode times, run on the benchmark PC (Ryzen 7 7700X, WSL limits 12 CPUs and 11 GB), as does full-size data generation. The Mac and Person 2's laptop only write code and test it on the dev data; no number measured on them goes in the report. Code moves through git: write, test on the dev data, push, pull on the PC, run, push the results.
- **Five shared files, frozen on day 2:** cost table, column weights, plan, workload (queries, frequencies, train or test) and results. Each records a version, the machine, the option pool and the table it was measured on. A change needs both people.
- **Overnight runner:** experiments are scripts queued to run unattended. The runner checks row counts after every query, restarts `bd17-hive3` after any failure, saves results as it goes so a crash loses one result, and logs the thermal state. Hive and Spark timings never run at the same time; throttled rounds are discarded.
- **Data check:** every run confirms the advisor-written file has the same row count and checksum as the default file.
- **Viva:** each person presents the other's section once as practice.

## Notes for Person 2

Person 1 owns measurement, the cost model and every Hive run; Person 2 owns the workload model and optimiser and never needs Hive or Docker. These notes record what the team agreed on 12 Dec 2026 and override the sections above where they differ.

**Setup on Person 2's laptop:** Python with pyspark 3.5.3, pyarrow 17.0.0, pandas 2.0.3, numpy 1.24.4, pulp 3.0.2, scipy 1.10.1, scikit-learn 1.3.2 and duckdb 1.3.2 (Java 11 for pyspark). Work on the tiny dev data only.

**How the two parts connect:**

1. Day 2: both agree the format of the 5 shared files and commit them.
2. Days 3–7: Person 2 builds the advisor against a hand-made fake `costs.json`; Person 1 produces the real one on the benchmark PC, aiming for day 6.
3. Person 2 swaps in the real `costs.json` with no code change and reruns the advisor to get the real `plan.json`.
4. Days 8–10: each writes the experiments that test the other's part.

**Running experiments:** the PC is the benchmark machine. Person 2 runs each script on the dev data first, pushes it to git, and Person 1 queues it overnight on the PC. Person 2 takes the result charts and report tables to balance the load.

**Contribution statement for the review:**

| Person | Built | Experiments written |
| --- | --- | --- |
| Person 1 | Base-paper replication on Spark and Hive, measurement tool, cost model, Hive codec rule, ORC version | X1, X4, X6, X7 |
| Person 2 | Workload model, optimiser (budget, per-query cap, drift), second dataset | X2, X3, X5 |

Each commits their own code under their own name. Which laptop ran the timings is not a contribution.

**Agreed changes:**

- NYC taxi is dropped.
- The cost table is measured once, on the benchmark PC; no second measurement.
- Public BI is on hold until the guide confirms the second dataset.
- The benchmark PC replaces the M4 as the benchmark machine; the Mac is for development only. The pinned `Dockerfile.spark` from the PC goes into the repo and onto the Mac.

**Waiting on the guide:**

- [ ] BigBench SQL queries for the replication, if the brief requires BigBench
- [ ] A small Hive run of the advisor's Hive-safe plan against Hive's default, if objective 4 requires Hive

## Experiments and metrics

X4 is the experiment the report rests on: at a matched budget, the workload-aware plan against the data-only one (pilot: 169.8 MB against 292.6 MB), repeated on cold cache and on real data, with confidence intervals.

| ID | Question | Compared | Engines and data |
| --- | --- | --- | --- |
| X1 | Do the base paper's findings hold on Hive 3 and Spark 3.5? | Uniform ORC and Parquet × codecs | Hive, Spark; SF1 |
| X2 | How accurate is the sample-based cost model? | Sample sizes vs full-column sizes | Spark; SF1 |
| X3 | Does the advisor beat the best single setting? | Advisor vs uniform settings vs codec only | Spark; SF1, real table; warm and cold; SF10 once |
| X4 | Does the workload help? | Workload-aware vs data-only at the same budget | Spark; SF1, real table; warm and cold |
| X5 | Does the per-query cap prevent slowdowns? | With and without the cap | Spark; SF1 |
| X6 | What happens when the workload shifts? | Never, always, and threshold re-advising; robust plan | Spark; SF1 |
| X7 | Does ORC benefit too? | ORC advisor vs uniform ORC | Spark (Hive if its ORC check passes); SF1 |

Metrics, each reported as a median with a 95% confidence interval over rounds:

- **File size** (MB) and change against the Spark default.
- **Recurring and unseen query time** (s), end to end and scan only.
- **CPU time** (s) from Spark task metrics.
- **Ratio to the best:** time and size divided by the best configuration measured for that workload (LakeHelm).
- **Queries slowed:** how many run more than 5% slower than the default (Boissier).
- **Advisor cost:** time to measure options and to rewrite the table, against the time saved per day of workload.

## Risks, threats to validity and open decisions

The main risk is that Spark's time gaps stay inside the measurement noise; the fallback is to lead with file size, scan-only time and CPU time, which vary less.

| Risk | Fallback |
| --- | --- |
| Query-time gaps stay within noise | Lead with size, scan time and CPU time; more rounds |
| The PC's QLC drive slows down during long writes | Pause between big writes; report rewrite time as approximate |
| A failed Hive query makes later queries return 0 rows | Restart `bd17-hive3` after any failure; check row counts every run |
| A compatibility check fails (BYTE\_STREAM\_SPLIT, Hive ORC ZSTD, dictionary skipping) | Drop that option and record it under Systems Caveats |
| Real-data download or setup takes too long | Use NYC taxi, which needs no query set from outside |
| Throttling or background activity (Windows Update, antivirus scans) adds a drift in times | Shuffle configuration order in each round, pause between rounds, log the thermal state; discard rounds taken while throttled; pause Windows Update for the project and exclude the WSL and Docker disk images from Avast |
| Cold runs are not really cold (the Linux VM keeps its own cache) | Drop the VM's cache with a privileged one-off container; check the first read is slower |

The report's threats-to-validity section should state these limits:

- One desktop PC (Ryzen 7 7700X, 16 GB, Docker on WSL 2) and Spark in local mode, not a cluster.
- Hive runs on a single node, so its times show differences between settings, not cluster speeds.
- The advisor writes with PyArrow, because Spark's writer cannot set codecs per column; it is an offline rewriter.
- Main results on generated TPC-DS data, with one real table as a check.
- Page indexes and bloom filters are left at defaults.

Open decisions for the team:

- [ ] Deadline, so the days in the team split get dates
- [ ] Confirm TPC-DS as the main benchmark (recommended: the pilot and the base paper's comparison already use it; BigBench would add setup time)
- [ ] Public BI or NYC taxi as the real table
