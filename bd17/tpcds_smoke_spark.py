"""TPC-DS smoke test, Spark side: can Spark 3.5 run all 103 query files (99 queries, 4 split a/b)?

Run inside bd17-spark35 with BD17_DIR=/data, after gen_tpcds.py <sf>:
    python3 tpcds_smoke_spark.py <sf> [manifest.json of a layout from make_layout.py]
1. Rewrites every DuckDB table as Parquet that Hive 3.1 can read (legacy decimal layout) into
   $BD17_DIR/tpcds_sf<sf>_hive/<table>/, once; writes manifest.json there for tpcds_smoke_hive.py.
2. Runs each query once and writes smoke_spark.jsonl: query, ok, rows, seconds, error, result
   (the rows as text, which tpcds_smoke_hive.py compares against).
One pass, no timing claims: it only shows which queries run, before any cloud money is spent."""
import glob, json, os, sys, time
from pyspark.sql import SparkSession
from compare_results import cell

SF, LAYOUT = sys.argv[1], sys.argv[2] if len(sys.argv) > 2 else None
D = os.environ.get("BD17_DIR", "/tmp/bd17exp")
SRC, OUT = f"{D}/tpcds_sf{SF}", os.path.dirname(LAYOUT) if LAYOUT else f"{D}/tpcds_sf{SF}_hive"
QDIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "tpcds_queries")

# BD17_CLUSTER=1 on Dataproc: spark-submit sets YARN and memory; the query settings stay the same as on the PC
b = SparkSession.builder if os.environ.get("BD17_CLUSTER") == "1" else SparkSession.builder.master("local[8]").config("spark.driver.memory", "6g")
spark = (b.config("spark.sql.shuffle.partitions", "16").config("spark.ui.showConsoleProgress", "false")
         .config("spark.sql.parquet.writeLegacyFormat", "true").getOrCreate())  # Hive-readable decimals
spark.sparkContext.setLogLevel("ERROR")
os.makedirs(OUT, exist_ok=True); os.chmod(OUT, 0o777)  # host-side Hive script writes results here

tables = {}
if LAYOUT:
    m = json.load(open(LAYOUT)); tables = m["tables"]
    for t, d in tables.items():
        spark.read.format(m.get("format", "parquet")).load(d["path"]).createOrReplaceTempView(t)
for p in [] if LAYOUT else sorted(glob.glob(f"{SRC}/*.parquet")):
    t = os.path.basename(p)[:-8]
    dst = f"{OUT}/{t}"
    if not os.path.exists(f"{dst}/_SUCCESS"):
        spark.read.parquet(p).write.mode("overwrite").parquet(dst)
    df = spark.read.parquet(dst)
    df.createOrReplaceTempView(t)
    tables[t] = {"path": dst, "schema": [(f.name, f.dataType.simpleString()) for f in df.schema]}
assert len(tables) == 24, f"expected 24 TPC-DS tables, found {len(tables)} in {SRC}"
if not LAYOUT:
    json.dump({"sf": SF, "tables": tables}, open(f"{OUT}/manifest.json", "w"), indent=1)

qs = sorted(glob.glob(f"{QDIR}/*.sql"), key=lambda p: (int(os.path.basename(p)[1:].rstrip(".sql").rstrip("ab")), p))
assert len(qs) == 103, f"expected 103 query files, found {len(qs)}"
ok = 0
with open(f"{OUT}/smoke_spark.jsonl", "w") as f:
    for p in qs:
        name, t0 = os.path.basename(p)[:-4], time.perf_counter()
        try:
            result, err = [[cell(v) for v in r] for r in spark.sql(open(p).read()).collect()], None
            rows = len(result)
        except Exception as e:
            result, rows, err = None, -1, str(e)[:1500]  # the head holds the cause; the tail is the plan
        r = {"query": name, "ok": err is None, "rows": rows, "seconds": round(time.perf_counter() - t0, 2), "error": err, "result": result}
        f.write(json.dumps(r) + "\n"); f.flush(); ok += r["ok"]
        print(f"{name:5s} {'ok ' if r['ok'] else 'FAIL'} {rows:6d} rows {r['seconds']:7.2f}s", flush=True)
print(f"spark: {ok}/{len(qs)} queries ran")
