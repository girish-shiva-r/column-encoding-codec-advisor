"""Phase 3 / workload model v2: per-column weights read from Spark's executed plans.

For each training query on store_sales, Spark's formatted plan gives the columns each scan reads
(ReadSchema) and the filters pushed to the Parquet reader (PushedFilters); the scan's "number of
output rows" gives the share of rows in row groups and partitions that were not skipped (the
vectorised reader does no row-level filtering, so skipped row groups never reach that count).
    weight[c] = sum over queries scanning c of  (f / instances) x share read x median query time  (PTO)
Replaces the pilot's substring columns_of() and template-count weights.

Usage:  python workload_model.py <tpcds_dir> <out.json> [store_sales_path] [reps]
  tpcds_dir         dimension tables as <table>.parquet (output of gen_tpcds.py)
  store_sales_path  the file or folder the workload runs on; on the PC use the Spark-default copy
                    (x1_sf1/store_sales/parquet_snappy) so row-group layout matches what Spark reads.
                    Default: <tpcds_dir>/store_sales.parquet
Timings are only meaningful on the benchmark PC; on a dev laptop this only proves the code runs."""
import glob, json, os, platform, re, statistics, sys, time, urllib.request
from collections import Counter
import workload as W

HERE = os.path.dirname(os.path.abspath(__file__))
TABLE = "spark_catalog.default.store_sales"
TPCDS_FREQ = 1  # shortcut: frequency of each TPC-DS query file is a guess; team to confirm

def training_queries():
    """(name, f per instance, sql): templates with the pilot's training seed, plus TPC-DS files."""
    tq = W.make_queries(W.TEMPLATES, 1, 3)
    k = Counter(n for n, _, _ in tq)
    out = [(n, f / k[n], re.sub(r"\bss\b", "store_sales", sql)) for n, f, sql in tq]
    for p in sorted(glob.glob(f"{HERE}/queries/*.sql")):
        sql = "\n".join(l for l in open(p) if not l.startswith("--")).strip()
        out.append((os.path.basename(p)[:-4], TPCDS_FREQ, sql))
    return out

def parse_scans(plan, nodes):
    """store_sales scans of one execution -> [{cols, filter_cols, rows}].
    plan: formatted planDescription; nodes: the REST API's node list with metrics."""
    detail = {}  # plan node id -> (cols, filter cols), from the "(n) Scan parquet <table>" blocks
    for m in re.finditer(rf"^\((\d+)\) Scan parquet {re.escape(TABLE)}\n(.*?)(?:\n\n|\Z)", plan, re.S | re.M):
        body = m.group(2)
        schema = re.search(r"^ReadSchema: struct<(.*)>$", body, re.M)
        pushed = re.search(r"^PushedFilters: \[(.*)\]$", body, re.M)
        cols = re.findall(r"(\w+):", schema.group(1)) if schema else []
        fcols = sorted(set(re.findall(r"\((\w+)[,)]", pushed.group(1)))) if pushed else []
        detail[int(m.group(1))] = (cols, fcols)
    rows = [int(next(x["value"] for x in n["metrics"] if x["name"] == "number of output rows").replace(",", ""))
            for n in nodes if n["nodeName"] == f"Scan parquet {TABLE}"]
    # REST nodes and plan blocks list store_sales scans in the same order; ids differ between them
    assert len(rows) == len(detail), f"{len(rows)} scan metrics vs {len(detail)} scan blocks"
    return [{"cols": c, "filter_cols": f, "rows": r} for (c, f), r in zip(
        (detail[i] for i in sorted(detail)), rows)]

def execution(sc, desc):
    url = f"{sc.uiWebUrl}/api/v1/applications/{sc.applicationId}/sql?details=true&planDescription=true&length=100000"
    for _ in range(50):  # the status store fills in asynchronously
        ex = [e for e in json.load(urllib.request.urlopen(url, timeout=10)) if e["description"] == desc]
        if ex and ex[-1]["status"] == "COMPLETED":
            return ex[-1]
        time.sleep(0.1)
    raise RuntimeError(f"no completed SQL execution for {desc}")

def measure(spark, queries, reps):
    sc = spark.sparkContext
    total = spark.table("store_sales").count()
    out = []
    for i, (name, f, sql) in enumerate(queries):
        spark.sql(sql).collect()  # warm-up
        ts = []
        for r in range(reps):
            t = time.perf_counter(); spark.sql(sql).collect(); ts.append(time.perf_counter() - t)
        # one extra untimed run with AQE off: AQE can swap a scan whose stage came back empty
        # for a LocalTableScan, and its row count then disappears from the final plan
        spark.conf.set("spark.sql.adaptive.enabled", "false")
        sc.setJobDescription(desc := f"wm-{i}")
        spark.sql(sql).collect()
        sc.setJobDescription(None)
        spark.conf.set("spark.sql.adaptive.enabled", "true")
        ex = execution(sc, desc)
        scans = parse_scans(ex["planDescription"], ex["nodes"])
        for s in scans:
            s["share"] = s.pop("rows") / total
        out.append({"name": name, "f": f, "time_s": statistics.median(ts), "scans": scans})
        print(f"{name:16s} {out[-1]['time_s']:6.3f}s  " +
              "  ".join(f"{len(s['cols'])} cols, {s['share']:.0%} read" for s in scans), flush=True)
    return out, total

def weights(qs, cols, use_share=True, use_time=True):
    w = dict.fromkeys(cols, 0.0)
    for q in qs:
        for s in q["scans"]:
            for c in s["cols"]:
                w[c] += q["f"] * (s["share"] if use_share else 1) * (q["time_s"] if use_time else 1)
    return w

if __name__ == "__main__":
    from pyspark.sql import SparkSession
    src, out_path = sys.argv[1], sys.argv[2]
    ss_path = sys.argv[3] if len(sys.argv) > 3 else f"{src}/store_sales.parquet"
    reps = int(sys.argv[4]) if len(sys.argv) > 4 else 3
    spark = (SparkSession.builder.master("local[2]").config("spark.driver.memory", "4g")
             .config("spark.sql.shuffle.partitions", "4").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    spark.sql("DROP TABLE IF EXISTS store_sales")
    spark.sql(f"CREATE TABLE store_sales USING parquet LOCATION '{os.path.abspath(ss_path)}'")
    for p in glob.glob(f"{src}/*.parquet"):
        t = os.path.basename(p)[:-8]
        if t != "store_sales":
            spark.read.parquet(p).createOrReplaceTempView(t)
    cols = spark.table("store_sales").columns
    qs, total = measure(spark, training_queries(), reps)
    res = {"meta": {"version": 1, "machine": platform.node(), "table": os.path.abspath(ss_path),
                    "rows": total, "reps": reps, "spark": spark.version,
                    "formula": "sum f/instances * share read * median time (s)"},
           "weights": weights(qs, cols),
           "weights_freq_only": weights(qs, cols, use_share=False, use_time=False),  # pilot-style, for ablation
           "queries": qs}
    json.dump(res, open(out_path, "w"), indent=1)
    unread = [c for c, v in res["weights"].items() if v == 0]
    print(f"wrote {out_path}; columns never read: {unread}")
