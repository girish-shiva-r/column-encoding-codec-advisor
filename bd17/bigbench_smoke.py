"""BigBench smoke test: do the 30 TPCx-BB queries run on Hive 3.1 and Spark 3.5, with the kit's expected SF1 answers?

Run on the WSL host (plain Python, no packages) after load_bigbench.py 1:
    python3 bigbench_smoke.py hive|spark ~/bd17-env/data [q01 q06 ...]
Needs the user's own licensed TPCx-BB kit, unmodified, in <data>/bigbench_kit/: hive/ and spark_sql/ from
distributions/cdp/7.1, and Resources/ with the queries' .py files copied in (the kit's own setup does the same).
No kit content belongs in this repo. Writes <data>/bigbench_results/smoke_<engine>[_some].jsonl.
LAYOUT=<dir under data, from make_layout.py> tests that layout instead of the Parquet base copy.
q05 q20 q25 q26 q28 end in the kit's Spark ML job, run here on Spark for both engines, as the kit does. The kit
accepts any non-empty k-means result (q20 q25 q26), so those report "ran"; q05 and q28 must be within 2% on every quality
metric (TPCx-BB specification 4.1.3.10).
On the Dataproc master (cloud/first_checks_bb.sh):  BD17_CLUSTER=1 LAYOUT=bigbench_sf1/base python3 bigbench_smoke.py hive|spark ~/bd17
  The kit is in ~/bd17/bigbench_kit (Spark's client and beeline read it there) and in HDFS /bd17/bigbench_kit (Hive reads its
  jars and scripts there). Results are written to HDFS and copied to <data>/bigbench_results. Hive and Spark share one
  metastore, so the ML step reads Hive's own table and each engine has its own database.
One pass, no timing claims. Derived from TPCx-BB; not comparable to TPC Benchmark Results."""
import glob, json, os, re, shlex, shutil, subprocess, sys, time
from compare_results import difference

ENGINE, D, ONLY = sys.argv[1], os.path.expanduser(sys.argv[2]), sys.argv[3:]
assert ENGINE in ("hive", "spark")
CLUSTER = os.environ.get("BD17_CLUSTER") == "1"
# RES: where the engines write; LRES: the same folder for small files a client reads; HKIT: where Hive reads jars and scripts
KIT, RES, DB = "/data/bigbench_kit", "/data/bigbench_results", "bigbench_smoke"
LRES = RES; HKIT = KIT
if CLUSTER:
    KIT, LRES, RES, DB = f"{D}/bigbench_kit", f"{D}/bigbench_results", "/bd17/bigbench_results", f"bigbench_{ENGINE}"
    HKIT = "hdfs:///bd17/bigbench_kit"
host = lambda p: p if CLUSTER else p.replace("/data", D, 1)  # a client's path as this script sees it
KDIR = f"{KIT}/{'hive' if ENGINE == 'hive' else 'spark_sql'}"
BOX = "bd17-hive3" if ENGINE == "hive" else "bd17-spark35"
KMEANS = {"q20", "q25", "q26"}
ML = KMEANS | {"q05", "q28"}
PY = {"q02", "q03", "q04", "q08", "q30"}
PY_IN_VIEW = {"q02", "q04", "q30"}
LAYOUT = os.environ.get("LAYOUT", "bigbench_sf1_hive")
M = json.load(open(f"{D}/{LAYOUT}/manifest.json"))
FMT, M, TAG = M.get("format", "parquet"), M["tables"], "" if LAYOUT == "bigbench_sf1_hive" else "_" + LAYOUT.replace("/", "_")

LEGACY = ["--conf", "spark.sql.storeAssignmentPolicy=LEGACY"]  # the kit inserts strings into bigint columns, as Spark 2 allowed
SPARK = ["--driver-memory", "4g", "--conf", "spark.sql.shuffle.partitions=48", *LEGACY, "--conf", "spark.ui.enabled=false",
         "--conf", "spark.sql.warehouse.dir=hdfs:///bd17/spark_warehouse"] if CLUSTER else [  # warehouse: the default is a folder on the master's own disk
         "--master", "local[8]", "--driver-memory", "6g", "--conf", "spark.sql.shuffle.partitions=16",
         *LEGACY, "--conf", "spark.ui.enabled=false", "--conf", f"spark.sql.warehouse.dir={RES}/spark_warehouse",
         "--conf", f"spark.hadoop.javax.jdo.option.ConnectionURL=jdbc:derby:;databaseName={RES}/spark_metastore;create=true"]

def sh(*cmd, box=BOX, env=(), user="root", timeout=1800):
    e = [x for kv in env for x in ("-e", kv)]
    try:
        p = subprocess.run(list(cmd) if CLUSTER else ["docker", "exec", "-u", user, *e, box, *cmd], capture_output=True, text=True, timeout=timeout,
                           env={**os.environ, **dict(kv.split("=", 1) for kv in env)} if CLUSTER else None)
    except subprocess.TimeoutExpired:
        return False, "timeout"
    return p.returncode == 0, p.stdout + p.stderr

def remove(path):
    return sh("hdfs", "dfs", "-rm", "-r", "-f", "-skipTrash", path) if CLUSTER else sh("rm", "-rf", path, box="bd17-spark35")

def engine(args, conf=(), timeout=1800):
    hc = [x for kv in conf for x in ("--hiveconf", kv)]
    if ENGINE == "hive":
        return sh("beeline", "-u", "jdbc:hive2://localhost:10000/default", *hc, *args, user="hive", timeout=timeout)
    return sh("spark-sql", *SPARK, *hc, *args, timeout=timeout, env=(f"BIG_BENCH_QUERY_RESOURCES={KIT}/Resources", f"BIG_BENCH_DATABASE={DB}",
              "BIG_BENCH_spark_sql_default_fileformat_result_table=TEXTFILE", "BIG_BENCH_spark_sql_default_fileformat_tmp_table=TEXTFILE"))

def restart_hive():
    subprocess.run(["sudo", "systemctl", "restart", "hive-server2"] if CLUSTER else ["docker", "restart", BOX], capture_output=True)
    for _ in range(90):
        if engine(["-e", "SELECT 1"], timeout=60)[0]:
            return
        time.sleep(2)
    sys.exit("Hive did not come back after a restart")

os.makedirs(f"{D}/bigbench_results", exist_ok=True) if CLUSTER else None
ok, out = sh("sh", "-c", f"hdfs dfs -mkdir -p {RES}/{ENGINE} /bd17/spark_warehouse && hdfs dfs -chmod 777 {RES} {RES}/{ENGINE} /bd17/spark_warehouse" if CLUSTER else
             f"mkdir -p {RES}/{ENGINE} && chmod 777 {RES} {RES}/{ENGINE}", box="bd17-spark35")
assert ok, out
if ENGINE == "hive" and not engine(["-e", "SELECT 1"], timeout=60)[0]:
    restart_hive()
# a fresh database each run, so temp tables of an earlier run cannot leak in; all tables are external, so no data is lost
ddl = f"DROP DATABASE IF EXISTS {DB} CASCADE; CREATE DATABASE {DB}; USE {DB}; "
for t, d in M.items():
    cols = ", ".join(f"`{n}` {ty}" for n, ty in d["schema"])
    ddl += f"CREATE EXTERNAL TABLE {t} ({cols}) STORED AS {FMT} LOCATION '{d['path']}'; "
    if ENGINE == "hive":  # statistics, as in tpcds_smoke_hive.py
        ddl += f"ANALYZE TABLE {t} COMPUTE STATISTICS; ANALYZE TABLE {t} COMPUTE STATISTICS FOR COLUMNS; "
ok, out = engine(["-e", ddl])
if not ok:
    sys.exit(f"DDL failed:\n{out[-2500:]}")
# PC settings for Hive 3.1.3: decimal64 bug; map joins can hang or drop rows in Tez local mode
with open(f"{D}/bigbench_results/hive_session.sql", "w") as f:
    f.write("set hive.vectorized.input.format.supports.enabled=none;\nset hive.auto.convert.join=false;\n")

def tab_separated(sql):
    """Spark 3.5 joins a script's columns with \\x01, not a tab, when the script step is inside a view; say tab explicitly."""
    tab = r"ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t'"
    out, n = re.subn(r"(USING\s+'[^']*'\s*AS\s*\([^)]*\))", lambda m: f"{tab} {m[1]} {tab}", sql)
    assert n == len(re.findall(r"\bUSING\s+'", sql)) > 0, "a script step was not rewritten"
    return out

def metric_difference(rows, gold):
    """None if every model quality metric (Precision, AUC, F1...) is within 2% of the kit's value."""
    get = lambda rs: [(n, float(v)) for r in rs for n, v in re.findall(r"([A-Za-z][\w-]*)[:=]\s*(\d+\.\d+)", ",".join(r))]
    a, b = get(rows), get(gold)
    if not b or [n for n, _ in a] != [n for n, _ in b]:
        return f"metrics {a} vs {b}"
    return "; ".join(f"{n} {x:.4f} vs {y:.4f}" for (n, x), (_, y) in zip(a, b) if abs(x - y) > 0.02 * y) or None

def ml_command(run_sh, known):
    """Arguments of the kit's Spark ML job, read from its run.sh when needed, so none of it is copied here.
    known: shell variables set outside the file. An unknown variable stops with a KeyError."""
    var, fill = {}, lambda v: re.sub(r"\$\{?(\w+)\}?", lambda m: fill({**var, **known}[m[1]]), v)
    for name, quoted, bare in re.findall(r'^\s*(\w+)=(?:"(.*)"|(\S*))\s*(?:#.*)?$', run_sh, re.M):
        var[name] = quoted or bare
    return shlex.split(fill(var["cmd"]))[1:]  # without the spark-submit name

def ml_step(q, conf):
    """The kit's Spark ML job on the table(s) the SQL part made. Hive's tables are handed over as Parquet files."""
    args = ml_command(open(f"{D}/bigbench_kit/spark_sql/queries/{q}/run.sh").read(), {**dict(kv.split("=", 1) for kv in conf),
                      "job_jar": f"{KIT}/Resources/bigbench-ml-spark-3.1.jar", "BIG_BENCH_ENGINE_SPARK_SQL_ML_FRAMEWORK_SPARK_BINARY": "spark-submit"})
    tables = [a.split(".")[1] for a in args if a.startswith(f"{DB}.")]
    assert tables, f"{q}: no input table in the kit's ML command"
    if ENGINE == "hive" and not CLUSTER:
        ddl = f"CREATE DATABASE IF NOT EXISTS {DB}; "
        for t in tables:
            path = f"{RES}/hive/{t}_ml"
            ok, out = sh("rm", "-rf", path, box="bd17-spark35")
            if ok:
                ok, out = engine(["-e", f"USE {DB}; DROP TABLE IF EXISTS {t}_ml; CREATE TABLE {t}_ml STORED AS PARQUET "
                                        f"LOCATION '{path}' AS SELECT * FROM {t}"])
            if not ok:
                return ok, out
            ddl += f"DROP TABLE IF EXISTS {DB}.{t}; CREATE TABLE {DB}.{t} USING parquet LOCATION '{path}'; "
        ok, out = sh("spark-sql", *SPARK, "-e", ddl, box="bd17-spark35")
        if not ok:
            return ok, out
    return sh("spark-submit", *SPARK, *args, box="bd17-spark35")

def run(q):
    tag, out_dir = f"{q}_{ENGINE}_smoke", f"{RES}/{ENGINE}/{q}"
    ok, out = remove(out_dir)
    assert ok, out
    remove(f"{out_dir}_temp") if CLUSTER else None
    conf = [f"RESULT_TABLE={tag}_result", f"RESULT_DIR={out_dir}", f"TEMP_TABLE={tag}_temp", f"TEMP_DIR={out_dir}_temp",
            f"TEMP_RESULT_TABLE={tag}_temp_result", *[f"TEMP_TABLE{i}={tag}_temp_{i}" for i in (1, 2, 3)],
            f"QUERY_NAME={q}", f"QUERY_DIR={KDIR}/queries/{q}", f"BIG_BENCH_DATABASE={DB}",
            f"BIG_BENCH_HDFS_ABSOLUTE_PATH={HKIT}", "BIG_BENCH_HDFS_QUERY_RESOURCES=Resources",
            *[f"BIG_BENCH_hive_default_fileformat_{k}_table=TEXTFILE" for k in ("result", "tmp")]]
    files = [f"{KDIR}/conf/queryParameters.sql", f"{KDIR}/conf/engineSettings.sql", f"{KDIR}/queries/{q}/engineLocalSettings.sql"]
    files = [f for f in files if os.path.getsize(host(f))] + ([f"{LRES}/hive_session.sql"] if ENGINE == "hive" else [])
    sql = f"{KDIR}/queries/{q}/{q}.sql"
    if ENGINE == "spark" and q in PY_IN_VIEW:  # a temporary copy; the kit's own file stays as it is
        text, sql = open(host(sql)).read(), f"{LRES}/{q}_spark.sql"
        with open(host(sql), "w") as f:
            f.write(tab_separated(text))
    t0 = time.monotonic()
    ok, out = engine([x for f in files for x in ("-i", f)] + ["-f", sql], conf)
    if ok and q in ML:
        ok, out = ml_step(q, conf)
    wall, rows, gold, diff = time.monotonic() - t0, None, None, None
    if ok:
        if CLUSTER:  # after the clock has stopped
            shutil.rmtree(f"{D}/bigbench_results/{ENGINE}/{q}", ignore_errors=True); os.makedirs(f"{D}/bigbench_results/{ENGINE}", exist_ok=True)
            got, msg = sh("hdfs", "dfs", "-get", out_dir, f"{D}/bigbench_results/{ENGINE}/{q}"); assert got, msg
        rows, gold = ([l.split(",") for f in sorted(fs) for l in open(f, encoding="utf-8", newline="\n").read().splitlines()] for fs in (
            [f for f in glob.glob(f"{D}/bigbench_results/{ENGINE}/{q}/**", recursive=True) if os.path.isfile(f) and os.path.basename(f)[0] not in "._"],
            glob.glob(f"{D}/bigbench_kit/{KDIR.rsplit('/', 1)[1]}/queries/{q}/results/*")))
        assert gold, f"{q}: no expected answer in the kit"
        diff = ((None if rows else "empty k-means result") if q in KMEANS else
                metric_difference(rows, gold) if q in ML else difference(rows, gold))
    return {"query": q, "status": "FAIL" if not ok else "DIFF" if diff else "ran" if q in KMEANS else "same", "seconds": round(wall, 1), "wall": wall,
            "rows": rows and len(rows), "expected": gold and len(gold), "diff": diff, "error": None if ok else out[-3000:]}

if __name__ == "__main__":  # timed_run.py imports this file for the setup above and run()
    has_py = sh("python3", "--version")[0]
    with open(f"{D}/bigbench_results/smoke_{ENGINE}{TAG}{'_some' if ONLY else ''}.jsonl", "w") as f:
        R = []
        for q in ONLY or [f"q{i:02d}" for i in range(1, 31)]:
            r = run(q) if has_py or q not in PY else {"query": q, "status": "skip", "seconds": 0, "rows": None, "expected": None,
                                                      "diff": None, "error": f"no python3 in {BOX}"}
            R.append(r); f.write(json.dumps(r) + "\n"); f.flush()
            print(f"{q} {r['status']:4s} {r['seconds']:7.1f}s rows {r['rows']} expected {r['expected']} {(r['diff'] or '')[:160]}", flush=True)
            if r["status"] == "FAIL" and ENGINE == "hive":
                restart_hive()
    print(f"{ENGINE}:", ", ".join(f"{s} {sum(r['status'] == s for r in R)}" for s in ("same", "DIFF", "ran", "FAIL", "skip")))
