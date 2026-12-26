"""Advisor step 3, part 1: which Parquet and ORC options do both Hive 3.1.3 and Spark 3.5.3 read correctly?

Run on the WSL host (plain Python):  python3 compat_check.py ~/bd17-env/data
On the Dataproc master:  BD17_CLUSTER=1 python3 compat_check.py ~/bd17   (Parquet from ~/pyarrow17, the PC's PyArrow;
build_layouts.sh makes it; Hive reads the files from HDFS /bd17/compat)
Writes one small table per option under <data>/advisor/compat/ (Parquet with PyArrow, as the advisor writes it;
ORC with Spark, as make_layout.py writes it), reads each back in Spark and in Hive, and compares the results
with the values written. Only options that both engines read correctly go into <data>/advisor/compat.json,
which measure_costs.py and advise.py use as the option pool."""
import glob, json, os, subprocess, sys, time
from compare_results import cell, difference

D = os.path.expanduser(sys.argv[1])
CLUSTER = os.environ.get("BD17_CLUSTER") == "1"
OUT = os.path.expanduser("~/bd17/compat") if CLUSTER else "/data/advisor/compat"
LOC = "/bd17/compat" if CLUSTER else OUT          # where Hive reads the tables
FS = "file://" if CLUSTER else ""                 # Spark's default file system on Dataproc is HDFS
HIVE = [] if CLUSTER else ["docker", "exec", "bd17-hive3"]
SPARK_LIB = "/usr/lib/spark/python"
SPARK = [os.path.expanduser("~/pyarrow17/bin/python"), "-"] if CLUSTER else ["docker", "exec", "-i", "bd17-spark35", "python3", "-"]
SPARK_ENV = dict(os.environ, SPARK_HOME="/usr/lib/spark", PYTHONPATH=":".join([SPARK_LIB, *glob.glob(SPARK_LIB + "/lib/py4j-*.zip")])) if CLUSTER else None
# the Hive session settings of every run (tpcds_smoke_hive.py)
HIVE_SET = "SET hive.vectorized.input.format.supports.enabled=none; SET hive.auto.convert.join=false;"
CHECK = "SELECT count(*), sum(i32), sum(i64), sum(length(s)), sum(d), count(DISTINCT dt) FROM {t}"
COLS = "i32 int, i64 bigint, s string, d decimal(7,2), dt date"

WRITE = r'''
import json, os, shutil, sys, datetime, decimal
import pyarrow as pa, pyarrow.parquet as pq
from pyspark.sql import SparkSession
OUT, CHECK, FS = sys.argv[1], sys.argv[2], sys.argv[3]
shutil.rmtree(OUT, ignore_errors=True); os.makedirs(OUT); os.chmod(OUT, 0o777)
n = 50000
t = pa.table({"i32": pa.array(range(n), pa.int32()),
              "i64": pa.array([None if i % 13 == 0 else i * 1000003 % 97 for i in range(n)], pa.int64()),
              "s": pa.array([None if i % 11 == 0 else "text %d" % (i % 500) for i in range(n)]),
              "d": pa.array([decimal.Decimal(i % 10000) / 100 for i in range(n)], pa.decimal128(7, 2)),
              "dt": pa.array([datetime.date(2000, 1, 1) + datetime.timedelta(days=i % 400) for i in range(n)])})
ints = ["i32", "i64"]
parquet = {"codec_" + c: dict(compression=c) for c in ("none", "snappy", "gzip", "zstd", "lz4")}
parquet["enc_plain"] = dict(compression="snappy", use_dictionary=False)
parquet["enc_dictionary"] = dict(compression="snappy", use_dictionary=True)
parquet["enc_delta"] = dict(compression="snappy", use_dictionary=["s", "d", "dt"], column_encoding={c: "DELTA_BINARY_PACKED" for c in ints})
parquet["mixed"] = dict(compression={"i32": "none", "i64": "snappy", "s": "gzip", "d": "snappy", "dt": "none"},
                        use_dictionary=["s"], column_encoding={"i32": "DELTA_BINARY_PACKED", "i64": "PLAIN"})
for name, kw in parquet.items():
    os.makedirs("%s/parquet_%s" % (OUT, name))
    pq.write_table(t, "%s/parquet_%s/part-0.parquet" % (OUT, name), version="1.0", row_group_size=20000, **kw)
spark = SparkSession.builder.master("local[2]").config("spark.ui.enabled", "false").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
df = spark.read.parquet("%s%s/parquet_enc_plain" % (FS, OUT))
orc = {"codec_" + c: {"compression": c} for c in ("none", "zlib", "snappy", "lz4", "zstd")}
orc["direct_s"] = {"compression": "zlib", "orc.column.encoding.direct": "s"}
for name, opts in orc.items():
    df.coalesce(1).write.options(**opts).orc("%s%s/orc_%s" % (FS, OUT, name))
res = {}
for name in sorted(os.listdir(OUT)):
    fmt = name.split("_")[0]
    try:
        spark.read.format(fmt).load("%s%s/%s" % (FS, OUT, name)).createOrReplaceTempView("t")
        res[name] = [list(spark.sql(CHECK.format(t="t")).first())]
    except Exception as e:
        res[name] = "error: %s" % str(e).splitlines()[0][:300]
expected = [[n, sum(range(n)), sum(x for x in t["i64"].to_pylist() if x is not None),
             sum(len(x) for x in t["s"].to_pylist() if x is not None), sum(t["d"].to_pylist()), 400]]
print("JSON" + json.dumps({"expected": expected, "spark": res}, default=str))
'''

def sh(*cmd, inp=None, env=None):
    p = subprocess.run(cmd, input=inp, capture_output=True, text=True, env=env)
    return p.returncode == 0 and "Error:" not in p.stderr, p.stdout, p.stderr

def restart_hive():
    """After a query fails, this Hive process can return 0 rows for good files, so every failure needs a restart."""
    subprocess.run(["sudo", "systemctl", "restart", "hive-server2"] if CLUSTER else ["docker", "restart", "bd17-hive3"], capture_output=True, check=True)
    for _ in range(90):
        if sh(*HIVE, "beeline", "-u", "jdbc:hive2://localhost:10000/default", "-e", "SELECT 1")[0]:
            return
        time.sleep(1)
    sys.exit("Hive did not come back after a restart")

restart_hive()  # an earlier failure may have left it returning 0 rows
ok, out, err = sh(*SPARK, OUT, CHECK, FS, inp=WRITE, env=SPARK_ENV)
assert ok and "JSON" in out, err[-3000:]
if CLUSTER:  # Hive's tasks run on the workers, which cannot see the master's disk
    for c in (["hdfs", "dfs", "-rm", "-r", "-f", "-skipTrash", LOC], ["hdfs", "dfs", "-mkdir", "-p", os.path.dirname(LOC)], ["hdfs", "dfs", "-put", OUT, LOC]):
        subprocess.run(c, capture_output=True, check=c[2] != "-rm")
r = json.loads(out.split("JSON", 1)[1])
norm = lambda rows: [[cell(v) for v in row] for row in rows]
expected, result = norm(r["expected"]), {}
for name, spark_rows in sorted(r["spark"].items()):
    fmt = name.split("_")[0]
    sql = f"{HIVE_SET} DROP TABLE IF EXISTS compat_t; CREATE EXTERNAL TABLE compat_t ({COLS}) STORED AS {fmt} LOCATION '{LOC}/{name}'; " \
          f"{CHECK.format(t='compat_t')}; DROP TABLE compat_t;"
    ok, out, err = sh(*HIVE, "beeline", "-u", "jdbc:hive2://localhost:10000/default",
                      "--outputformat=csv2", "--showHeader=false", "--silent=true", "-e", sql)
    hive_rows = [l.split(",") for l in out.strip().splitlines()] if ok else None
    spark_diff = difference(norm(spark_rows), expected) if isinstance(spark_rows, list) else spark_rows
    hive_diff = difference(hive_rows, expected) if hive_rows else "error: " + next((l for l in err.splitlines() if "Error:" in l), "?")[:300]
    if not ok:
        restart_hive()
    result[name] = {"spark": spark_diff or "ok", "hive": hive_diff or "ok"}
    print(f"{name:24} spark {str(result[name]['spark'])[:200]:6} hive {str(result[name]['hive'])[:200]}", flush=True)

good = lambda name: result.get(name) == {"spark": "ok", "hive": "ok"}
compat = {"parquet": {"codecs": [c for c in ("none", "snappy", "gzip", "zstd", "lz4") if good(f"parquet_codec_{c}")],
                      "encodings": [e for e in ("plain", "dictionary", "delta") if good(f"parquet_enc_{e}")],
                      "mixed_per_column": good("parquet_mixed")},
          "orc": {"codecs": [c for c in ("none", "zlib", "snappy", "lz4", "zstd") if good(f"orc_codec_{c}")],
                  "direct_encoding": good("orc_direct_s")},
          "detail": result}
assert compat["parquet"]["mixed_per_column"], "Parquet with a codec per column failed, so the Parquet advisor cannot run"
os.makedirs(f"{D}/advisor", exist_ok=True)
with open(f"{D}/advisor/compat.json", "w") as f:
    json.dump(compat, f, indent=1)
print(json.dumps({k: v for k, v in compat.items() if k != "detail"}))
