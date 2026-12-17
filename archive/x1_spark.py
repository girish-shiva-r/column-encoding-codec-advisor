"""X1 / Phase 1, Spark side: replicate the base paper with one setting for the whole table.

Writes store_sales once per uniform {format x codec}, checks every copy against the source
(row count + content checksum), times the 12 recurring templates and 6 TPC-DS queries on Spark
(wall and executor CPU time), and writes manifest.json for x1_hive.py.

Run inside bd17-spark35 with BD17_DIR=/data, so Hive sees the same paths:
    python3 x1_spark.py <sf> <rounds>        e.g. python3 x1_spark.py 1 5
Results are appended to $BD17_DIR/x1_sf<sf>/results_spark.jsonl as they are measured; a rerun
skips (round, setting) groups that are already complete, so a crash loses at most one group."""
import glob, hashlib, json, os, random, re, sys, time, urllib.error, urllib.request
from pyspark.sql import SparkSession, functions as F
import workload as W

SF, ROUNDS = sys.argv[1], int(sys.argv[2])
D = os.environ.get("BD17_DIR", "/tmp/bd17exp")
SRC, OUT = f"{D}/tpcds_sf{SF}", f"{D}/x1_sf{SF}"
HERE = os.path.dirname(os.path.abspath(__file__))
DIMS = ["date_dim", "item", "customer_demographics", "promotion", "store"]
SETTINGS = [("parquet", c) for c in ["none", "snappy", "gzip", "zstd", "lz4_raw"]] + \
           [("orc", c) for c in ["none", "snappy", "zlib", "lz4", "zstd"]]
# Codecs Hive 3.1.3 reads, from the PC smoke tests of 2026-12-12 (no ZSTD, no Parquet LZ4_RAW)
HIVE_OK = {("parquet", "none"), ("parquet", "snappy"), ("parquet", "gzip"),
           ("orc", "none"), ("orc", "snappy"), ("orc", "zlib"), ("orc", "lz4")}
CONF = {"spark.master": "local[8]", "spark.driver.memory": "6g",
        "spark.sql.shuffle.partitions": "16", "spark.ui.showConsoleProgress": "false",
        "spark.sql.parquet.writeLegacyFormat": "true"}  # decimals in the layout Hive 3.1 reads

def queries():
    """Templates (fixed seed) + TPC-DS files; the templates' table `ss` is renamed store_sales."""
    q = {n: sql for n, f, sql in W.make_queries(W.TEMPLATES, 2, 1)}
    for p in sorted(glob.glob(f"{HERE}/queries/*.sql")):
        q[os.path.basename(p)[:-4]] = "\n".join(l for l in open(p) if not l.startswith("--")).strip()
    return {n: re.sub(r"\bss\b", "store_sales", sql) for n, sql in q.items()}

def checksum(df):
    """(rows, order-free content hash); cast avoids silent long overflow in the sum."""
    r = df.select(F.count(F.lit(1)), F.sum(F.xxhash64(*df.columns).cast("decimal(38,0)"))).first()
    return int(r[0]), str(r[1])

def result_hash(rows):
    norm = sorted(repr(tuple(round(v, 6) if isinstance(v, float) else v for v in r)) for r in rows)
    return hashlib.md5("\n".join(norm).encode()).hexdigest()

def get(url):
    try:
        return json.load(urllib.request.urlopen(url, timeout=10))
    except urllib.error.HTTPError as e:
        if e.code == 404:  # a stage Spark skipped (reused shuffle output) has no record
            return []
        raise

def cpu_seconds(gid):
    """Executor CPU time of every stage run under job group gid, from Spark's REST API."""
    api = f"{sc.uiWebUrl}/api/v1/applications/{sc.applicationId}"
    for _ in range(100):  # the status store updates asynchronously; wait until all stages settle
        jobs = [j for j in get(f"{api}/jobs") if j.get("jobGroup") == gid]
        if jobs and all(j["status"] != "RUNNING" for j in jobs):
            atts = [a for s in {s for j in jobs for s in j["stageIds"]} for a in get(f"{api}/stages/{s}")]
            if all(a["status"] not in ("ACTIVE", "PENDING") for a in atts):
                return sum(a.get("executorCpuTime", 0) for a in atts) / 1e9
        time.sleep(0.1)
    return None

def register(fmt, codec):
    spark.read.format(fmt).load(f"{OUT}/store_sales/{fmt}_{codec}").createOrReplaceTempView("store_sales")

if __name__ == "__main__":
    b = SparkSession.builder
    for k, v in CONF.items():
        b = b.config(k, v)
    spark = b.getOrCreate(); sc = spark.sparkContext; sc.setLogLevel("ERROR")
    os.makedirs(OUT, exist_ok=True)
    os.chmod(OUT, 0o777)  # this container runs as root; x1_hive.py on the host appends here too
    Q = queries()

    # 1. Dimension tables once, uncompressed, identical for every setting
    dims = {}
    for t in DIMS:
        p = f"{OUT}/dims/{t}"
        if not os.path.exists(f"{p}/_SUCCESS"):
            spark.read.parquet(f"{SRC}/{t}.parquet").write.mode("overwrite").option("compression", "none").parquet(p)
        df = spark.read.parquet(p); df.createOrReplaceTempView(t)
        dims[t] = {"path": p, "schema": [[f.name, f.dataType.simpleString()] for f in df.schema]}

    # 2. store_sales once per setting, each copy checked against the source
    src = spark.read.parquet(f"{SRC}/store_sales.parquet")
    src_chk = checksum(src)
    settings = []
    for fmt, codec in SETTINGS:
        p = f"{OUT}/store_sales/{fmt}_{codec}"
        write_s = None
        if not os.path.exists(f"{p}/_SUCCESS"):
            t0 = time.perf_counter()
            src.write.mode("overwrite").option("compression", codec).format(fmt).save(p)
            write_s = time.perf_counter() - t0
        chk = checksum(spark.read.format(fmt).load(p))
        assert chk == src_chk, f"{fmt}_{codec}: copy {chk} != source {src_chk}"
        size = sum(os.path.getsize(f) for f in glob.glob(f"{p}/part-*"))
        settings.append({"fmt": fmt, "codec": codec, "path": p, "size_bytes": size,
                         "write_s": write_s, "hive": (fmt, codec) in HIVE_OK})
        print(f"{fmt:8s} {codec:8s} {size/1e6:8.1f} MB  checked", flush=True)

    # 3. Every query once on the Spark default (Parquet SNAPPY): proves it runs, sets expected rows
    register("parquet", "snappy")
    expected = {n: len(spark.sql(sql).collect()) for n, sql in Q.items()}
    json.dump({"sf": SF, "source_rows": src_chk[0], "spark_conf": CONF, "dims": dims,
               "store_sales_schema": [[f.name, f.dataType.simpleString()] for f in src.schema],
               "settings": settings, "queries": Q, "expected_rows": expected},
              open(f"{OUT}/manifest.json", "w"), indent=1)

    # 4. Timed rounds: settings shuffled per round; one untimed full scan warms each setting
    res_path = f"{OUT}/results_spark.jsonl"
    done = {}
    if os.path.exists(res_path):  # keep only complete (round, setting) groups; a crashed one is redone
        lines = [json.loads(l) for l in open(res_path)]
        for r in lines:
            done.setdefault((r["round"], r["fmt"], r["codec"]), set()).add(r["query"])
        done = {k: v for k, v in done.items() if v >= set(Q)}
        with open(res_path, "w") as f:
            f.writelines(json.dumps(r) + "\n" for r in lines if (r["round"], r["fmt"], r["codec"]) in done)
    for rnd in range(ROUNDS):
        order = SETTINGS[:]; random.Random(rnd).shuffle(order)
        for fmt, codec in order:
            if done.get((rnd, fmt, codec), set()) >= set(Q):
                continue
            register(fmt, codec)
            checksum(spark.table("store_sales"))  # warm-up, not recorded
            with open(res_path, "a") as out:
                for n, sql in Q.items():
                    gid = f"x1-{rnd}-{fmt}-{codec}-{n}"
                    sc.setJobGroup(gid, gid)
                    t0 = time.time(); p0 = time.perf_counter()
                    rows = spark.sql(sql).collect()
                    wall = time.perf_counter() - p0
                    r = {"engine": "spark", "sf": SF, "round": rnd, "fmt": fmt, "codec": codec, "query": n,
                         "wall_s": wall, "cpu_s": cpu_seconds(gid), "rows": len(rows),
                         "hash": result_hash(rows), "ok": len(rows) == expected[n], "ts": t0}
                    out.write(json.dumps(r) + "\n"); out.flush()
            print(f"round {rnd} {fmt}_{codec} done", flush=True)

    # 5. Every setting must give the same answer to every query
    hashes = {}
    for l in open(res_path):
        r = json.loads(l); hashes.setdefault(r["query"], set()).add(r["hash"])
    bad = sorted(n for n, h in hashes.items() if len(h) > 1)
    print("results identical across settings" if not bad else f"RESULT MISMATCH in {bad}", flush=True)
