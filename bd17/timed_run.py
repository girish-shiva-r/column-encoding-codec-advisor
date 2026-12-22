"""Timed runs: every query on every layout, with the file cache emptied before each query.

Run on the WSL host with nothing else running (plain Python):
    python3 timed_run.py tpcds|bigbench hive|spark <sf> <rounds> <out dir> [--layouts a,b] [--queries q3,q7] [--timeout s]
Reads <data>/<benchmark>_sf<sf>_<layout>/manifest.json (make_layout.py, advise.py). Appends one line per attempt to
<out dir>/<benchmark>_sf<sf>_<engine>.jsonl; run the same command again to continue after a stop.
  wall_s   seconds from starting the client to its exit (host clock), so it includes the client's start-up
  start_s  start-up alone: the fastest of 3 "SELECT 1" calls, measured for each round and layout
  cpu_s    Spark: executor CPU time of all tasks, from the event log. Hive: Tez's CPU time per vertex; in local mode Tez
           reports 0 there, so the CPU time of the whole Hive process while the query's DAGs ran. Compare layouts within
           an engine, never Hive's number with Spark's. ml_cpu_s: the Spark ML step after BigBench q05 q20 q25 q26 q28
  joins    Spark's join types: file sizes differ per layout and can change the plan
  same     the answer equals the first one seen for this engine and query (k-means queries: not empty)
Layout order is shuffled per round (seed = round). Hive restarts at fixed points, the same for every layout, and after
any failure; a failed query is tried once more and both attempts are kept.
Workloads derived from TPC-DS and TPCx-BB; not comparable to TPC Benchmark Results."""
import argparse, collections, glob, importlib, json, os, random, re, shutil, subprocess, sys, time
from compare_results import cell, difference

D = os.path.expanduser("~/bd17-env/data"); HERE = os.path.dirname(os.path.abspath(__file__))
ALL = "orc_default parquet_default orc_none parquet_none orc_snappy parquet_snappy orc_advisor parquet_advisor".split()
SKIP = {"tpcds": {"q72"}, "bigbench": set()}                    # did not finish on Hive at SF1
HIVE_EXTRA = {"q2": "SET hive.optimize.shared.work=false;"}      # invalid Tez plan on ORC, tpcds_smoke_hive.py
RESTART_EVERY, RESTART_BEFORE = 15, {"q18", "q19"}               # memory; the kit's sentiment helper (BigBench only)
HIVE_SET = "SET hive.vectorized.input.format.supports.enabled=none; SET hive.auto.convert.join=false;"
HIVE_CONF = ["--hiveconf", "hive.tez.exec.print.summary=true", "--hiveconf", "hive.server2.logging.operation.level=EXECUTION"]
SEP = "\x01"

def sh(*cmd, box, env=(), user="root", timeout=1800):
    """(ok, stdout, stderr)"""
    e = [x for kv in env for x in ("-e", kv)]
    try:
        p = subprocess.run(["docker", "exec", "-u", user, *e, box, *cmd], capture_output=True, text=True, timeout=timeout)
    except subprocess.TimeoutExpired:
        if box == "bd17-spark35":  # the client is gone but its Spark job is not
            subprocess.run(["docker", "exec", box, "pkill", "-f", "org.apache.spark.deploy.SparkSubmit"])
        return False, "", "timeout"
    return p.returncode == 0 and not re.search(r"^Error:", p.stderr, re.M), p.stdout, p.stderr

def drop_cache():
    subprocess.run(["docker", "run", "--rm", "--privileged", "alpine", "sh", "-c", "sync; echo 3 > /proc/sys/vm/drop_caches"],
                   check=True, capture_output=True)

def beeline(sql, db="default", timeout=1800):
    return sh("beeline", "-u", f"jdbc:hive2://localhost:10000/{db}", *HIVE_CONF, "--outputformat=dsv", f"--delimiterForDSV={SEP}",
              "--showHeader=false", "-e", f"{HIVE_SET} {sql}", box="bd17-hive3", user="hive", timeout=timeout)

def restart_hive():
    subprocess.run(["docker", "restart", "bd17-hive3"], capture_output=True, check=True)
    for _ in range(90):
        if beeline("SELECT 1", timeout=60)[0]:  # also loads Hive's classes, so the next query does not pay for it
            return
        time.sleep(1)
    sys.exit("Hive did not come back after a restart")

def hive_cpu(log):
    """Seconds of CPU over all DAGs in beeline's log; None if there is no summary (a query without a DAG)."""
    rows = re.findall(r"^(?:INFO\s*:)?\s*(?:Map|Reducer|File Merge) \d+\s+([\d.,]+)\s+([\d.,]+)\s+[\d.,]+\s+[\d.,]+\s+[\d.,]+\s*$", log, re.M)
    vertex = sum(float(c.replace(",", "")) for _, c in rows)
    am = [int(x) for x in re.findall(r"AM_CPU_MILLISECONDS: (\d+)", log)]
    return vertex / 1000 if vertex else sum(am) / 1000 if am else None

def spark_metrics(folder):
    """CPU seconds and join types over every Spark application logged in folder."""
    cpu, joins, logs = 0, collections.Counter(), glob.glob(f"{folder}/*")
    for f in logs:
        assert not f.endswith(".inprogress"), f"{f}: the Spark job did not finish its log"
        plans = {}
        for line in open(f):
            e = json.loads(line); n = e["Event"].rsplit(".", 1)[-1]
            if n == "SparkListenerTaskEnd":
                cpu += (e.get("Task Metrics") or {}).get("Executor CPU Time", 0)
            elif n in ("SparkListenerSQLExecutionStart", "SparkListenerSQLAdaptiveExecutionUpdate"):
                plans[e["executionId"]] = e["physicalPlanDescription"].split("Initial Plan")[0]  # the last update is what ran
        for p in plans.values():
            tree = p.split("\n\n")[0]
            joins.update(re.findall(r"\b(BroadcastHashJoin|SortMergeJoin|ShuffledHashJoin|BroadcastNestedLoopJoin|CartesianProduct)\b", tree))
    return (cpu / 1e9 if logs else None), dict(joins)

class Tpcds:
    def __init__(s, a, out):
        s.a, s.res = a, f"{out}/spark_{a.bench}_{a.engine}"; s.box = s.res.replace(D, "/data")
        s.queries = sorted((os.path.basename(p)[:-4] for p in glob.glob(f"{HERE}/tpcds_queries/*.sql")),
                           key=lambda q: (int(re.sub(r"\D", "", q)), q))
        s.spark = ["--master", "local[8]", "--driver-memory", "6g", "--conf", "spark.sql.shuffle.partitions=16", "--conf", "spark.ui.enabled=false",
                   "--conf", "spark.eventLog.enabled=true", "--conf", f"spark.eventLog.dir={s.box}/events", "--conf", f"spark.sql.warehouse.dir={s.box}/warehouse",
                   "--conf", f"spark.hadoop.javax.jdo.option.ConnectionURL=jdbc:derby:;databaseName={s.box}/metastore;create=true"]
    def call(s, sql, db="default", timeout=1800):
        return beeline(sql, db, timeout) if s.a.engine == "hive" else sh("spark-sql", *s.spark, "-e", sql, box="bd17-spark35", timeout=timeout)
    def setup(s, layout):
        m = json.load(open(f"{D}/tpcds_sf{s.a.sf}_{layout}/manifest.json")); s.db = f"timed_tpcds_sf{s.a.sf}_{layout}".replace(".", "_")
        q = f"DROP DATABASE IF EXISTS {s.db} CASCADE; CREATE DATABASE {s.db}; USE {s.db}; "  # external tables: the files stay
        for t, d in m["tables"].items():
            cols = ", ".join(f"`{n}` {ty}" for n, ty in d["schema"])
            q += f"CREATE EXTERNAL TABLE {t} ({cols}) STORED AS {m['format']} LOCATION '{d['path']}'; ANALYZE TABLE {t} COMPUTE STATISTICS; " \
                 f"ANALYZE TABLE {t} COMPUTE STATISTICS FOR COLUMNS; " if s.a.engine == "hive" else f"CREATE TABLE {t} USING {m['format']} LOCATION '{d['path']}'; "
        ok, _, err = s.call(q)
        assert ok, f"{layout}: setup failed\n{err[-2000:]}"
    def run(s, q):
        sql = open(f"{HERE}/tpcds_queries/{q}.sql").read().strip().rstrip(";")
        pre = HIVE_EXTRA.get(q, "") if s.a.engine == "hive" else f"USE {s.db};"
        t0 = time.monotonic(); ok, out, err = s.call(f"{pre} {sql}", s.db, s.a.timeout); wall = time.monotonic() - t0
        sep = SEP if s.a.engine == "hive" else "\t"
        return ok, wall, [[cell(v) for v in l.split(sep)] for l in out.split("\n")[:-1]] if ok else None, err
    def differs(s, q, rows, first):
        return difference(rows, first)

class BigBench:
    def __init__(s, a, out):
        s.a, s.res = a, f"{out}/spark_{a.bench}_{a.engine}"; s.box = s.res.replace(D, "/data"); s.bb = None
        s.queries = [f"q{i:02d}" for i in range(1, 31)]
    def call(s, sql, *_):
        ok, out = s.bb.engine(["-e", sql]); return ok, out, out
    def setup(s, layout):
        """bigbench_smoke.py recreates its database over the layout when it loads; its run() is then used as it is."""
        os.environ["LAYOUT"] = f"bigbench_sf{s.a.sf}_{layout}"; sys.argv = ["bigbench_smoke.py", s.a.engine, D]
        s.bb = importlib.reload(s.bb) if s.bb else importlib.import_module("bigbench_smoke")
        plain, s.log = s.bb.sh, []
        def logged(*cmd, **kw):
            if cmd[0] == "beeline":
                cmd = (*cmd[:3], *HIVE_CONF, *cmd[3:])
            if "timeout" in kw or cmd[0] in ("beeline", "spark-sql", "spark-submit"):
                kw["timeout"] = s.a.timeout
            r = plain(*cmd, **kw)
            if r[1] == "timeout":
                subprocess.run(["docker", "exec", "bd17-spark35", "pkill", "-f", "org.apache.spark.deploy.SparkSubmit"])
            s.log.append(r[1]); return r
        s.bb.sh = logged
        s.bb.SPARK += ["--conf", "spark.eventLog.enabled=true", "--conf", f"spark.eventLog.dir={s.box}/events"]
    def run(s, q):
        s.log.clear(); t0 = time.monotonic(); r = s.bb.run(q); wall = time.monotonic() - t0
        ok = r["status"] != "FAIL"
        fs = [f for f in glob.glob(f"{D}/bigbench_results/{s.a.engine}/{q}/**", recursive=True) if os.path.isfile(f) and os.path.basename(f)[0] not in "._"]
        rows = [l.split(",") for f in sorted(fs) for l in open(f, encoding="utf-8", newline="\n").read().splitlines()] if ok else None
        return ok, wall, rows, "\n".join(s.log)
    def differs(s, q, rows, first):
        if q in s.bb.KMEANS:
            return None if rows else "empty k-means result"
        return s.bb.metric_difference(rows, first) if q in s.bb.ML else difference(rows, first)

def main():
    p = argparse.ArgumentParser(); p.add_argument("bench", choices=["tpcds", "bigbench"]); p.add_argument("engine", choices=["hive", "spark"])
    p.add_argument("sf"); p.add_argument("rounds", type=int); p.add_argument("out"); p.add_argument("--layouts", default=",".join(ALL))
    p.add_argument("--queries"); p.add_argument("--timeout", type=int, default=1800); a = p.parse_args()
    out = os.path.abspath(os.path.expanduser(a.out)); assert out.startswith(D + "/"), f"the output must be under {D}, which the containers see"
    b = (Tpcds if a.bench == "tpcds" else BigBench)(a, out)
    layouts = a.layouts.split(","); assert set(layouts) <= set(ALL), layouts
    queries = [q for q in (a.queries.split(",") if a.queries else b.queries) if q not in SKIP[a.bench]]; assert set(queries) <= set(b.queries), queries
    events, answers = f"{b.res}/events", f"{out}/answers"
    for d in (events, answers):
        os.makedirs(d, exist_ok=True); os.chmod(d, 0o777)
    os.chmod(b.res, 0o777)
    path = f"{out}/{a.bench}_sf{a.sf}_{a.engine}.jsonl"
    done = {(r["round"], r["layout"], r["query"]) for r in map(json.loads, open(path)) if r["ok"] and r["same"]} if os.path.exists(path) else set()
    def clear_events():  # Spark in the container writes them as root
        assert sh("sh", "-c", f"rm -rf {b.box}/events/*", box="bd17-spark35")[0]
    bad = 0
    for rnd in range(1, a.rounds + 1):
        order = layouts[:]; random.Random(rnd).shuffle(order)
        for layout in order:
            if all((rnd, layout, q) in done for q in queries):
                continue
            if a.engine == "hive":
                restart_hive()
            b.setup(layout)
            starts = []
            for _ in range(3):
                t0 = time.monotonic(); assert b.call("SELECT 1")[0], "SELECT 1 failed"; starts.append(time.monotonic() - t0)
            for i, q in enumerate(queries):
                if (rnd, layout, q) in done:
                    continue
                for attempt in (1, 2):
                    if a.engine == "hive" and attempt == 1 and ((i and i % RESTART_EVERY == 0) or (a.bench == "bigbench" and q in RESTART_BEFORE)):
                        restart_hive()
                    clear_events(); drop_cache()
                    ok, wall, rows, log = b.run(q)
                    assert sh("chmod", "-R", "a+rX", f"{b.box}/events", box="bd17-spark35")[0]  # Spark writes them for root only
                    s_cpu, joins = spark_metrics(events) if ok else (None, {})
                    first, diff = f"{answers}/{a.bench}_sf{a.sf}_{a.engine}_{q}.json", None
                    if ok and not os.path.exists(first):
                        json.dump(rows, open(first, "w"))
                    if ok:
                        diff = b.differs(q, rows, json.load(open(first)))
                    r = {"bench": a.bench, "sf": a.sf, "engine": a.engine, "round": rnd, "layout": layout, "query": q, "attempt": attempt,
                         "ok": ok, "same": ok and diff is None, "wall_s": round(wall, 3), "start_s": round(min(starts), 3),
                         "cpu_s": s_cpu if a.engine == "spark" else hive_cpu(log), "ml_cpu_s": s_cpu if a.engine == "hive" else None,
                         "joins": joins, "rows": None if rows is None else len(rows), "diff": diff, "error": None if ok else log[-2000:], "ts": time.time()}
                    with open(path, "a") as f:
                        f.write(json.dumps(r) + "\n")
                    print(f"r{rnd} {layout:16} {q:5} {'ok  ' if r['same'] else 'DIFF' if ok else 'FAIL'} wall {wall:7.1f}s cpu {r['cpu_s'] if r['cpu_s'] is not None else '-'}", flush=True)
                    if r["same"]:
                        break
                    if a.engine == "hive":  # also after the second try: a failure can make the next query return 0 rows
                        restart_hive()
                else:
                    bad += 1
    print(f"TIMED_RUN_ENDED {a.bench} {a.engine}: {bad} queries still wrong or failed after a second try", flush=True)

if __name__ == "__main__":
    main()
