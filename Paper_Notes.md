# BD-17 paper notes

Notes on the 20 surveyed papers (paper 13 is saved as `13_UTune_Wu_2026.pdf`) and the 4 in `removed_from_survey/`, written 2026-12-11 for the BD-17 project (column-level encoding and codec advisor for ORC/Parquet in Hive and Spark SQL).

**Coverage.** Each entry says how much was read. "Full" means the whole paper. "Main sections" means abstract, introduction, method, evaluation and discussion, but not related work, references or most figure text. "Partial" means abstract plus one or two sections. Numbers below are as stated in the papers. Check against the PDF before citing.

**Relevance** to BD-17 follows the plan doc ([BD-17 implementation plan](https://claude.ai/artifact/Hoex2ZNRbaoaTYPo8tjrAe)):

- **Build:** we implement something from it.
- **Cite:** a finding backs a design choice.
- **Background:** no step we build.

---

## Category A: How data files are stored and packed

### 1. FastLanes file format (Afroozeh & Boncz, PVLDB 18(11), 2025)
*Coverage: main sections. Relevance: Build.*

- **Problem:** Parquet relies on heavy codecs (Snappy, ZSTD), which are CPU-intensive and cannot be decoded in parallel. Light encodings decode fast but compress less on their own.
- **Method:**
  - **Expression encoding:** light encodings (FFOR, DELTA, DICT, ALP, RLE, FSST) cascade into expressions, for example DICT, then RLE on the codes.
  - **Multi-column compression:** exploits correlation between columns (equality, one-to-one maps).
  - Decisions are made per row group, and decoding works on 1024-value vectors.
- **Choosing the encoding has two phases:**
  1. Rules, applied in order: constant column; equality with another column; string that is really a number; double that is really an integer; narrower integer type; one-to-one map.
  2. Sampling: try every expression in a fixed pool, built by keeping the winners from exhaustive tests on Public BI.
- **Three-way sampling:** take the first, last and middle 1024-value vectors of the row group. This is over 99% as accurate as using all vectors.
- **Results** (Public BI, 2,289 columns):
  - Better compression ratio than Parquet+Snappy and BtrBlocks.
  - On TPC-H, Parquet+ZSTD compressed 15.3% better, because TPC-H is normalised and has synthetic string patterns.
  - Decoding is on average 43× faster than Parquet+Snappy, 44× than Parquet+ZSTD, 7× than BtrBlocks and 29× than DuckDB.
  - Random access to one value is 315× faster than Parquet+Snappy.
- **Pool ablation:** removing an expression shows what it adds. Dictionary adds 40% to compression, delta 6%, FSST about 4%, FSST12 1%, exception patching 2.5%, frequency encoding 0.05%.
- **Limits:** a new format that Hive and Spark cannot read.
- **For BD-17:**
  - Rule pre-filter, for example skipping constant columns.
  - A fixed option pool tried on a sample.
  - Sampling design to compare against our 10-slice sample.
  - Dictionary and delta are the encodings that matter.

### 2. F3: future-proof file format (Zeng et al., PACMMOD 3(4), 2025)
*Coverage: partial (abstract, data layout, parts of evaluation). Relevance: Background.*

- **Problem:** Parquet and ORC were designed for old hardware and workloads, and spec updates are not supported everywhere.
- **Method:**
  - Self-describing files that carry WebAssembly decoders, so they decode anywhere.
  - Better-organised metadata.
  - The IOUnit (8 MB default for S3) is separated from the row group, so writers can flush per column. Parquet must buffer a whole row group, a common cause of out-of-memory errors.
  - Flexible dictionary scope.
- **Finding:** the best dictionary scope differs by column.
  - Long values with few distinct values favour one large dictionary.
  - Short values with many distinct values favour small ones.
  - In their test, 48% of columns preferred one setting and 52% another.
  - In Parquet the scope is fixed to the row group, with a 1 MB default dictionary page.
- **For BD-17:** row-group size and dictionary page limit affect dictionary encoding. Not used as a method.

### 3. Data formats in analytical DBMSs (C. Liu, Pavlenko, Interlandi & Haynes, VLDB Journal 34(3), 2025)
*Coverage: main sections (sections 1–6 and 8, conclusion). Relevance: Cite.*

- **Method:**
  - Compares Arrow/Feather, Parquet and ORC.
  - Measures: compression ratio, transcoding (serialise and deserialise), projection, filtering, TPC-DS select-project subexpressions, and advanced features (direct querying, SIMD).
  - Data: TPC-DS SF10, JOB, Public BI, CodecDB real-world columns, and embedding datasets.
  - Setup: Azure D8s v3, Parquet Java 1.9, PyArrow 17. Cold cache by default.
- **Compression results:**
  - Over about 31k real columns, with no codec: Parquet shrinks data to about 13% of raw, ORC to about 27%, and Feather grows it by 7%.
  - Parquet's dictionary falls back to plain when the dictionary gets too large. ORC falls back at an 80% distinct-value threshold in Hive.
  - ORC applies RLE to integers and wins on high-distinct integer columns. Parquet's dictionary plus RLE wins on low-distinct ones, so the two cross over.
  - Raising ZSTD from level 5 to 9 gains under 1.5% in size, but compression takes about 2× longer in Parquet.
  - ORC turns LZ4 off when it does not shrink the data.
- **Access results:**
  - Feather loads fastest. ORC is best at projection and filtering, thanks to fine-grained loading. Parquet is best at direct querying and SIMD.
  - LZ4 can load faster than uncompressed, because it reads less from disk.
  - Smaller row batches give more skipping but cost space.
- **Conclusion:**
  - No format wins everywhere.
  - Parquet allows per-column-chunk compression, which "enables intelligent encoding and compression selection based on data features or workload characteristics."
  - Workload-aware compression selection is crucial.
- **For BD-17:**
  - Supports per-column selection.
  - Drop ZSTD 9.
  - Measure cold as well as warm.

### 4. AnyBlox: self-decoding datasets (Gienieczko et al., PVLDB 18(11), 2025)
*Coverage: partial (abstract, Spark evaluation, summary). Relevance: Cite.*

- **Method:** datasets ship WebAssembly decoders. DuckDB, Spark and Umbra read custom-encoded data through one scan interface.
- **Key finding for us:** in Spark, 90% or more of query time is spent in operators, not scanning. A 40% less efficient decoder makes the Spark workflow only about 4% slower.
- **For BD-17:** this explains why decode savings look small end to end in Spark. Report scan-only time, and consider a scan-bound engine such as DuckDB.

### 5. Nested Parquet is flat, why not use it? (Rey, Rieger & Neumann, SIGMOD/PACMMOD 3(3), 2025)
*Coverage: partial (abstract and intro). Relevance: Background.*

- **Method:** queries nested Parquet by scanning the flat columns and rebuilding the nesting with joins on keys generated during the scan. No copy into an internal format.
- **Result:** orders of magnitude faster analytical queries on nested data.
- **For BD-17:** our tables are flat. Parquet layout background only.

### 6. Accelerating string-heavy queries with LLM token tables (Schmidt, Schmitt, Neumann & Kipf, PVLDB 19(11), 2026)
*Coverage: partial (abstract, evaluation). Relevance: Cite.*

- **Method:** uses an LLM tokenizer (GPT-4's) as a global string-compression table, shared across tables and columns, in Umbra. Joins and aggregations work on tokens without decompressing.
- **Benchmark:** Prod-DS, a string-heavy TPC-DS variant shaped by Snowflake workload statistics.
- **Results:**
  - Up to 2× faster on string-heavy workloads, and up to 1.65× less storage and memory.
  - On cold, disk-based runs, ZSTD performs best even though it decompresses more slowly than LZ4, because it reduces disk I/O.
  - Compared with LZ4, ZSTD gains about 10% in ratio at about a 70% throughput penalty.
- **For BD-17:** the codec ranking flips between warm and cold, so measure both. Text columns deserve string-heavy queries.

---

## Category B: Smaller files vs faster queries

### 7. ZipFlow (Yeo et al., PVLDB 19(12), 2026)
*Coverage: partial (abstract, design overview, scheduling, lessons). Relevance: Build.*

- **Problem:** in GPU analytics, CPU-to-GPU transfer over PCIe is the bottleneck. Compression, transfer and decompression must be designed together.
- **Method:**
  - Sorts decompression algorithms into three parallel patterns, including fully parallel and sequential, with a scheduling strategy for each.
  - Configures GPU work along three dimensions.
- **Result:** end-to-end query latency 2.08× better than nvCOMP.
- **Lesson:** choose the compression scheme by minimising movement time (transfer plus decompression), not by compression ratio alone.
- **For BD-17:** cost = size ÷ bandwidth + decode time.

### 8. Do GPUs really need new tabular file formats? (Luo, Chen & Binnig, DaMoN 2026)
*Coverage: full. Relevance: Build.*

- **Setup:** an A100 GPU reads TPC-H SF300 lineitem from NVMe through GPUDirect Storage. Reads use cuDF inside the PystachIO engine. The baseline is Parquet with DuckDB defaults: 1 page per column chunk, 122,880 rows per row group, V1 encodings only.
- **Four insights:**
  1. Use 100 or more pages per row group, because GPU kernel grid size follows page count.
  2. Use million-row row groups; 4M rows or more saturates the SSD, and they use 10M.
  3. Choose encodings flexibly among all valid V1 and V2 encodings per column chunk, keeping the smallest. They try all, since there are fewer than 5 per type. Compression ratio rose from 3.3 to 5.3. The cuDF team notes DELTA_BINARY_PACKED decodes fast.
  4. Skip compression when it saves less than 10%; it helped only when compute-bound with 4 SSDs.
- **Result:** up to 125 GB/s effective bandwidth with standard Parquet. Close to the theoretical minimum on TPC-H Q6 and Q12 up to SF1000.
- **Overhead:** their Rust rewriter processes 100 GB in minutes. Microsoft V-Order adds 10–20% to write time.
- **Stated for CPUs too:** insights 3 and 4 apply, and "when a file is queried frequently, rewriting it into a hardware-optimized format can improve performance."
- **For BD-17:**
  - Try every valid encoding per type.
  - Apply the 10% skip-compression rule.
  - Treat the advisor as an offline rewriter, as their tool does.

### 9. The free lunch has a queue: on-chip compression accelerators (Jiang, Boffa, Nicholson & Ailamaki, ADMS @ VLDB 2026)
*Coverage: main sections. Relevance: Background.*

- **Method:** characterises CPU software (1 and 96 threads, lzbench) against Intel IAA and QAT across:
  - block sizes from 4 KB to 2 MB
  - codecs: Deflate (static and dynamic Huffman), LZ4 and ZSTD
  - submission concurrency
  - data: TPC-H SF10 lineitem
- **Results:**
  - **Small blocks:** the 96-thread CPU and QAT collapse at 4 KB blocks because of synchronisation and mapping overheads. IAA still decompresses Deflate at 23 GB/s.
  - **Large blocks:** IAA reaches about 30 GB/s for Deflate decompression; QAT tops out around 10 GB/s.
  - **Concurrency:** IAA peaks at 4–16 submitters and QAT at 16. Beyond that, throughput degrades.
  - **Codec trade-off:** dynamic Huffman gives 25–28% better ratio than static, at 2–2.4× slower compression. On QAT, LZ4 has 35–40% lower ratio than Deflate at similar speed.
  - **Combined:** CPU pool plus 4 IAA devices gives about 52.3 + 4 × 30.8 GB/s.
- **Cost model:** T_accel = T_submit + T_HW_execution + T_poll. Route by codec, direction, block size and load.
- **For BD-17:** codec speed depends on block size and concurrency, so measure at real page sizes and thread counts. There is no hardware for us to use.

### 10. PolarStore (Hu et al., USENIX FAST 2026)
*Coverage: main sections (design, adaptive selection; evaluation skimmed). Relevance: Cite.*

- **System:** two-layer compression for the PolarDB cloud database: hardware gzip in computational storage drives, plus light software compression. It also has database-specific optimisations.
- **Deployment:** thousands of servers and over 100 PB. Compression ratio 3.55 and about 60% lower storage cost, with near-uncompressed performance.
- **Adaptive per-page algorithm choice:**
  - Under two-layer compression, ZSTD's size advantage over LZ4 shrinks from 58.9% to 9.0%. The hardware gzip re-compresses LZ4's output, which has no Huffman stage.
  - 4 KB alignment can flip the choice. For example, LZ4 at 4097 bytes needs 8 KB of I/O, while ZSTD at 4096 needs only 4 KB.
  - The algorithm:
    - If CPU utilisation is above 20%, use LZ4.
    - Otherwise compress with both, and choose ZSTD if (bytes saved) ÷ (extra decompression µs) is above 300 B/µs.
- **For BD-17:**
  - Selection should use the marginal rate of bytes saved per unit of decode time. That is our λ.
  - Layered compression and alignment can change rankings.

---

## Category C: How people really query data

### 11. Workload insights from Snowflake (Szlang et al., PVLDB 18(12), 2025)
*Coverage: main sections (overview, WHERE, GROUP BY, ORDER BY, discussion). Relevance: Build.*

- **Data:** 667M queries from the most popular BI tools, one cloud region, 21–27 Oct 2024. Median runtime 0.7 s, 99th percentile 120 s. Not released.
- **Overall mix:**
  - SELECT is 47% of statements, metadata queries 31%. Read:write is 25:1.
  - ORDER BY and GROUP BY appear in over half of queries, joins in 46%, CTEs 25%, LIMIT 25%, window functions 11%.
  - 78% of LIMIT queries still return more than 1M rows.
- **Filters:**
  - Text columns are 58% of filtered columns, numeric 25%. In TPC-DS it is 71% numeric and 22% text.
  - Equality and IN are 25.6% of filter expressions.
  - 82% of filters are shallow (depth 5 or less); some exceed depth 100.
  - Selectivity: about 13% of filters remove all rows, 19% pass all, and 46% are highly selective (between 0 and 0.2). In TPC-DS, 86% fall in a narrow band.
- **Grouping:** 70% of queries produce fewer than 1,000 groups and 40% fewer than 10. TPC-DS skews large: 45% of its queries produce over 1M groups.
- **For BD-17:** add text-filter templates. TPC-DS alone under-represents text filtering.

### 12. Redbench (Wehrstein et al., PVLDB 19(9), 2026)
*Coverage: main sections (intro, related generators, method). Relevance: Background.*

- **Problem:**
  - Production traces such as Redset are repetitive, bursty and string-heavy, and mix in DML.
  - In Redshift, only about 50% of time is scan and filter, against about 84% in single-node TPC-H.
  - Fewer than 0.1% of queries use about 25% of CPU.
- **Method:** turns an existing benchmark (JOB, TPC-H) into a trace-shaped workload.
  - **Matching-based:** reuse benchmark queries, matched by number of joins and repetitions.
  - **Generation-based:** generate SQL to hit target bytes read, scan sets and joins.
  - **Repetitions:** exact repeats share a query hash; "scanset repeats" read the same tables or columns. It also keeps temporal patterns (bursts, daily cycles, drift) and interleaves DML.
- **Compared with:** CAB, Stitcher, DriftBench, SQLStorm and LLM-based generators.
- **For BD-17:** the idea of scanset repetition matches our "columns read" weights. A full trace-driven generator is beyond our scope.

### 13. UTune: uncertainty-aware online index tuning (Wu, Chen, Wu, Jing, He, Zhang & Wang, arXiv 2601.18199, 2026)
*Coverage: main sections (intro, overview, benefit estimation, uncertainty, selection, evaluation). The file is `13_UTune_Wu_2026.pdf`, added 2026-12-11. Relevance: Build.*

- **Problem:** learned index-benefit estimators need lots of training data and assume a fixed workload. Online tuning has little execution feedback and keeps meeting new, unseen queries as the workload drifts.
- **Operator-level models:**
  - There is one small model per operator type (Seq Scan, Index Scan, and so on), not one per query plan.
  - Operator models learn from sparse feedback and generalise better to unseen queries.
  - A query-level model cannot tell which part of the plan caused an error.
- **Cost adjustment multiplier (CAM):**
  - The model does not predict the cost itself. It predicts a multiplier that corrects the optimiser's "what-if" estimate, because the optimiser makes similar errors on similar operators.
  - The multiplier is chosen from non-uniform buckets, as a classification: 0.01–0.09, fine steps near 1, then 10–100.
  - The classifier beat a regression model, because only the relative size of a benefit matters for the decision.
  - Feedback: for each indexed leaf operator, pick the multiplier that makes the estimated benefit match the measured one.
- **Two kinds of uncertainty:**
  - Data uncertainty comes from noise in executions (caching, contention), measured as the entropy of the classifier output.
  - Model uncertainty comes from too little training data, measured as variance across random probing.
  - They are combined as U = α × data + (1 − α) × model.
  - A correction is applied only if U < ρ, with ρ = 0.1. Otherwise the plain estimate is kept. Example: corrections of 0.4 (uncertainty 0.53) and 2 (0.06); only the second is applied.
- **Choosing indexes:**
  - Value = estimated benefit, raised by an exploratory value (the sum of operator uncertainty), with an exploration weight λ that shrinks over time.
  - An ε-greedy variant picks indexes with probability proportional to that value, with no temperature to tune.
  - Configurations are enumerated with DBA bandits' super-arm method.
- **Workload model:** a sequence of mini-workloads W1…WT, each a set of queries with frequencies. Choose a configuration per Wt using only past feedback, with at most K indexes.
- **Setup:** PostgreSQL 12.1. The buffer pool and OS cache are cleared before runs. Benchmarks: TPC-H, TPC-DS and JOB.
- **Drift patterns:**
  - Continuous: 20% of templates change in every mini-workload, T = 24.
  - Periodic: 20% change every 4 (TPC-H) or 5 (TPC-DS, JOB) mini-workloads.
  - Cyclic: 20% change per mini-workload, recurring every 15, T = 30.
  - There are 10–20 templates per mini-workload and 20 queries per template.
- **Metric:** total improvement in execution time over the run, as a percentage of the no-index time. Overheads in time and space are also reported.
- **Results:**
  - Continuous drift, against the best baseline: 14% vs 7% on TPC-H, and 12% vs 5% on TPC-DS.
  - Cyclic drift: 14% vs 5% on TPC-H, and 14% vs 6% on TPC-DS.
  - Converges faster and with less exploration overhead.
  - Biggest gains when training data is scarce (40% of data) and on complex workloads.
- **For BD-17:**
  - **Calibration:** treat the sample-measured cost as the base estimate. Learn a correction multiplier per type × encoding × codec from full-file results, and apply it only when the correction is consistent. This is a sturdier version of the pilot's learned predictor (E6), which tried to predict size from scratch and failed.
  - **Noise:** keep timing noise separate from model error, so a plan change is trusted only when the difference beats the noise.
  - **Drift experiment:** borrow their cyclic pattern (the workload changes, then returns) alongside one abrupt shift. Their full 24–30 mini-workload online loop is out of scope.

---

## Category D: Tools that tune storage automatically

### 14. Workload-driven data encoding: cost and performance trade-offs (Boissier, Weisgut & Rabl, BTW 2025)
*Coverage: full (demo paper). Relevance: Build, the closest prior work.*

- **System:** Hyrise, an in-memory column store. Tables are split into chunks, and column segments within a chunk are encoded independently (dictionary, run-length, LZ4 and others). Immutable chunks can be re-encoded online.
- **Encoding-selection framework** (details in Boissier, PVLDB 15(4), 2022):
  1. Offline: learn cost models for runtime and size. They use adapted linear regression, which they find accurate and efficient.
  2. Online: parse the current workload, then pick encodings for a memory budget using either a fast heuristic or an optimal linear program. The linear program is extended with robustness constraints that bound query latency.
- **Demo:** Flask control panel, InfluxDB and a Grafana dashboard. TPC-H SF10, 5 clients each running the 22 queries in random order, Xeon E7-8890 with 30 threads.
- **Three challenges they name:** users need insight into the configuration; memory consumption under load is hard to predict; changes must be robust for every query.
- **Results:**
  - Above a 3.5 GB budget, queries got faster while the data shrank. Below it, queries slowed.
  - As budgets grew from 2.8 to 5.8 GB, only unread string segments stayed LZ4-encoded.
  - Heavy compression such as LZ4 in 16 KB blocks can raise total memory under concurrent load, because whole blocks must be decompressed. A larger configuration can have a smaller resident footprint.
  - Two optimal configurations can still make some individual queries slower, which matters for service-level agreements.
- **For BD-17:**
  - The model for our optimiser: an integer program under a budget plus a per-query cap.
  - Unread columns get maximum compression.
  - An explanation view.

### 15. PTO: predictive table optimizer (Meduri, Kreismann, Barber & Reinwald, PACMMOD 4(1), 2026)
*Coverage: main sections. Relevance: Build.*

- **Problem:** choose partition column, sort order, target file size and row-group size for Iceberg tables on Presto/Velox. Exhaustively scoring 360 candidates would take about 45 days at TPC-DS SF10K.
- **Method:**
  1. Parse query logs (JSON) into scan fragments: table, filter predicate and columns, table cardinality, rows out and selectivity. Record per-column filter frequency and average scan selectivity.
  2. Shortlist the top-k partition columns, sorted by filter frequency and then by (100 − selectivity). Guardrails cap the number of partitions, and no partitioning is always a candidate.
  3. Score sort column sets (power set of the shortlist) by average distinct sort-cluster size, filter frequency and selectivity, weighted equally. Use Z-order unless a DECIMAL column is involved.
  4. Estimate cluster sizes on Bernoulli samples, with a Good–Turing-style scale-up from singleton counts.
  5. Score about 3–4% of candidate layouts on sampled tables, with file and row-group sizes scaled down. The label is the skipping benefit, 1 − rowsIn ÷ table cardinality, read from EXPLAIN ANALYZE.
  6. Train gradient-boosted trees on those labels and predict the remaining 96–97%. Each layout is described by features such as strategy, cardinality, cluster size, union of queries, selectivity statistics and one-hot types.
- **Results:**
  - Average workload latency 11% lower on TPC-H and 36% lower on TPC-DS at SF10K. Scan-heavy long queries are 3.4× and 11× faster.
  - Ablation: sorting alone gives 26% across 88 queries; partitioning alone 3.9%; file size alone 5%. All parameters together give 36%.
  - Weighting long-running queries is evaluated as an option.
- **For BD-17:**
  - Weights from plan and log information (filter columns, selectivity).
  - Weight long queries more.
  - Label a few candidates, predict the rest. Our pilot's E6 tested a predictor; measuring won.

### 16. WAIR: workload-aware incremental reclustering (Y. Liu, Zhou, Yan & Zhang, PACMMOD 4(3), 2026)
*Coverage: main sections (cost model, policy, workload generator; results skimmed). Relevance: Build.*

- **Idea:** recluster only the "boundary micro-partitions" that sit on query-range boundaries. This comes within near-optimal reach of a fully sorted table at much lower cost, with a theoretical bound.
- **Cost model:**
  - Utilisation of a partition = bytes the query uses ÷ bytes read.
  - Saving per partition: Δt = (1 − u) × size_read(P) ÷ size_read(Q) × t_read(Q).
  - Trigger reclustering when the summed savings over a sliding window W are larger than the rewrite cost, within a cost limit.
- **Policy:**
  - Sort partitions by saving and pick the cut that maximises net saving.
  - Adapt the window: double it when actual savings beat the prediction, halve it otherwise.
- **Extensions:**
  - Aggressiveness α: trigger when saving is at least α × cost, with a credit-based budget.
  - Performance weight β: a price per extra pruned partition.
  - Hybrid layout: each partition group may use a different clustering key.
- **Workload generator:**
  - The run is split into periods of batches (for example 6 periods × 12 batches). Each batch has an ingestion phase, a query phase and an optional reclustering phase.
  - Query predicates are uniform or skewed towards recent data (Zipf α = 2).
  - The shift rate controls the share of queries regenerated per batch: 25%, then 75%.
  - A major shift switches the main filter column, for example from l_shipdate to l_commitdate, then to a 2:1 mix.
  - Benchmarks: TPC-H SF720 (72 monthly batches), DSB (SF240 growing to about 720), and Mirrors (2.4 TB of real web logs over 120 days).
- **For BD-17:**
  - Rewrite when savings beat cost.
  - A scripted workload shift.
  - Hot and cold partitions with different settings.

### 17. LakeHelm: zero-shot lakehouse advisor (Xu, Dong, Gong, Pham & Ma, PVLDB 19(8), 2026)
*Coverage: main sections (motivation, formulation, architecture, training, main results). Relevance: Cite.*

- **Problem:** jointly choose engine (Spark, Trino, Presto), table format (Delta, Iceberg, Hudi) and their knobs. Exhaustive tuning took about 2 days per workload on 15 nodes.
- **Knob interactions:** for example, the best TPC-DS setup combined Spark's smallest storage fraction (0.20) with Iceberg's largest target file (2048 MB).
- **Method:**
  - A dual-gate mixture of experts: one gate for engine, one for format, and an expert per combination predicting execution time.
  - Queries are encoded from their logical plans with tree convolution, with nodes enriched by Parquet file statistics.
  - Training runs in three stages per epoch: end-to-end, gate-focused and expert-focused.
  - Data augmentation: LLM-generated SQL templates, plus workload synthesis from collected runs.
- **Results:**
  - Evaluated on TPC-DS, TPC-H, JOB, SSB and SSB-Flat at SF1, 10 and 100.
  - Average time ratio to the per-workload best: LakeHelm 1.45; best fixed configuration 2.03; λ-Tune, GPT-4o and GPT-5 also compared.
  - At SF1 everything is close: 1.19 against 1.23–1.41. Gaps grow with scale: at SF100, LakeHelm 1.51 against best fixed 1.95.
  - Abstract headline: about 1.35× speedup over the best fixed setup.
- **For BD-17:**
  - Report results as a ratio to the best configuration.
  - Small data hides differences, so confirm at a larger scale.

### 18. LayoutPilot: lakehouse physical design advisor (G. Liu, Kipf & Borovica-Gajic, PVLDB 19(12), 2026)
*Coverage: full (demo paper). Relevance: Cite.*

- **Four stages:**
  1. **Dataset analysis:** value distributions, ranges, types, sketches and, notably, correlations.
  2. **Workload analysis:** predicate types, per-column filter frequency, co-occurring filter pairs and complexity. Equality and IN suit partitioning; selective ranges suit layout.
  3. **Design:**
     - Partition hint (strong, conditional or weak) and partition risk (low, medium or high).
     - Layout score s(c) = g(range frequency, selectivity, query selectivity, cardinality, correlation).
     - Permutation score = Σ position weight × s(c) + Σ association between adjacent columns.
     - Compares linear, Z-order and Hilbert layouts with a complexity penalty.
  4. **Verification:** test shortlisted designs on the target system over a data sample, and check that predicted rankings hold.
- **Motivating example (TPC-H):**
  - Speedups range from 1× to 18× depending on the column pair.
  - ⟨orderkey, suppkey⟩ helps almost nothing, because orderkey dominates the ordering.
  - ⟨receiptdate, shipdate⟩ helps even though neither is filtered, because both correlate with commitdate.
- **Demo:** TPC-H SF1 lineitem with 1,000 queries on a Hudi backend. Picked partition ⟨shipmode, returnflag⟩ and Z-order or Hilbert on ⟨extendedprice, shipdate⟩.
- **For BD-17:**
  - Verify predicted rankings against measured ones.
  - How a column is used matters, not just how often.

### 19. AutoLiquid (Nakandala et al., PVLDB 19(12), 2026)
*Coverage: main sections (algorithm; evaluation skimmed). Relevance: Build.*

- **Problem:** pick clustering keys automatically for "CLUSTER BY AUTO" tables at Databricks scale.
- **Objective:** maximise ΔScanCost_read − ClusteringCost_write, i.e. total cost of ownership.
- **Seven-stage closed loop:**
  1. Collect telemetry over a trailing 30 days: predicates, selectivity, files pruned versus read, row size, column projection ratio.
  2. Generate candidates with benefit B(K) = Σ over queries with a predicate on K of (1 − σ(q,K)) × ColProj(q). Multi-column candidates (up to 2) combine selectivities with exponential backoff: σ = Π σ_k^(1/k).
  3. Re-rank with feedback: B′ = B + δ_K × |Q|, where δ_K is the per-scan gap between verified and estimated benefit in past runs.
  4. Threshold:
     - Exponential threshold α^n − 1 with α ≈ 2, where n is the number of past changes.
     - Relative margin of 1.1× over the current benefit.
     - A one-time verification for new tables.
  5. Verify in the background by replaying past predicates against shadow KD-trees built on freshly sampled data.
  6. Commit the winner if it beats the current layout.
  7. Record the estimated and verified benefits as feedback.
- **Baseline when there are no clustering keys:** the observed pruning rate, since naturally time-ordered data already prunes.
- **Result:** equal or better than customer-chosen keys on over 95% of evaluated tables.
- **For BD-17:**
  - Calibrate the cost table against measured full-file results.
  - Verify a plan before committing to it.
  - Re-advise under drift only past a margin and threshold.

### 20. AutoComp: automated data compaction (Gruenheid et al., SIGMOD Companion 2025)
*Coverage: main sections (requirements, design, ranking; evaluation skimmed). Relevance: Background.*

- **Problem:** small files multiply in log-structured tables (Delta, Iceberg, Hudi) at LinkedIn, on OpenHouse.
- **Requirements:** fine-grained work units, multiple strategies, triggers both periodic and after writes, extensibility, deterministic decisions that can be explained, and support across platforms.
- **Method:**
  - An observe-orient-decide-act loop, as in Netflix's auto-optimise.
  - Candidates are scoped by table, partition or snapshot, with filters (for example, skip recently created tables).
  - Traits are computed per candidate: file-count reduction ΔF and file entropy for benefit; compute cost (GB-hours) for cost.
  - Ranking score S = Σ w_i × T′_i over traits normalised to [0, 1], with weights summing to 1.
  - Greedily fill the compute budget.
  - Trigger thresholds are tuned iteratively with LST-Bench.
- **Result:** fewer files and faster queries in production.
- **For BD-17:** our settings only take effect when files are rewritten, which ties in with when compaction runs. No step we build.

---

## Papers in `removed_from_survey/`
*Coverage: abstracts only. All are out of scope: GPU, or query optimisation rather than storage.*

- **G-ALP (Hepkema et al., DaMoN 2025):** GPU version of ALP floating-point encoding. Exception patching must be fully parallel, and decoding should deliver one value at a time to save registers.
- **GPU SQL on compressed data (Huang et al., 2025):** runs queries directly on light-weight compressed data (RLE, dictionary and others) on GPUs, including several RLE columns at once without decompressing.
- **Tile decompression (Boffa et al., 2026):** treats GPU decompression as a physical operator in a compiling query engine. Tile decompression is fused into query execution in shared memory to save GPU memory.
- **Ultron (Nakandala et al., 2026):** history-based query optimisation at Databricks. It learns from earlier runs of repeated queries, for example to choose join operators.

---

## Findings that matter most for BD-17

1. **Choosing encodings per column pays off.**
   - Parquet allows it; Hive and Spark default to one setting (#3, #8).
   - Dictionary and delta encodings carry most of the gain (#1).
2. **Pick by the marginal rate, not by ratio alone:** bytes saved per unit of extra decode or transfer time (#7, #10).
3. **Engine context changes the payoff.**
   - Spark spends 90% or more of query time in operators (#4).
   - Cold reads favour stronger codecs (#6).
   - Gains grow with data size (#17).
4. **Use the workload, but guard each query.**
   - Unread columns get maximum compression; budgeted linear programming plus per-query robustness (#14).
   - Weights from logs and plans (#15, #19).
   - Real filters are mostly on text (#11).
5. **Under drift, change only when it clearly pays:** savings over a window beat rewrite cost (#16), with hysteresis thresholds and verification before commit (#19).
6. **Correct estimates only when the correction is reliable.** Apply a learned multiplier to the base estimate only when it is consistent, and include a cyclic drift pattern, where the workload returns (#13).
