"""TPC-DS smoke test, Hive side: can Hive 3.1 run the same 103 query files as Spark?

Run on the WSL host (plain Python, no packages) after tpcds_smoke_spark.py:
    python3 tpcds_smoke_hive.py ~/bd17-env/data/tpcds_sf1_hive/manifest.json [q4 q6 ...]
With query names, reruns only those and writes smoke_hive_rerun.jsonl instead.
Makes database tpcds_smoke with external Parquet tables over the files Spark wrote, runs each
query once in its own beeline call, compares the row count with Spark's, and writes smoke_hive.jsonl
next to the manifest. A failed query restarts Hive, since a failure can poison later queries.
One pass, no timing claims: it lists the queries Hive cannot run, so they can be fixed before the cloud."""
import glob, json, os, re, subprocess, sys, time

MAN = os.path.expanduser(sys.argv[1]); M = json.load(open(MAN)); OUT = os.path.dirname(MAN)
ONLY = sys.argv[2:]
QDIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "tpcds_queries")
HIVE = os.environ.get("HIVE_CONTAINER", "bd17-hive3")
ROWS = re.compile(r"([\d,]+|No) rows? selected")  # beeline prints 1,031
SESSION = "SET hive.vectorized.input.format.supports.enabled=none;"  # Hive 3.1 decimal64 bug, see archive/x1_hive.py

def beeline(sql, db="tpcds_smoke", timeout=1800):
    cmd = ["docker", "exec", HIVE, "beeline", "-u", f"jdbc:hive2://localhost:10000/{db}",
           "--outputformat=csv2", "--showHeader=false", "-e", f"{SESSION} {sql}"]
    t0 = time.monotonic()
    try:
        p = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
    except subprocess.TimeoutExpired:
        return False, -1, "timeout", time.monotonic() - t0
    n = ROWS.findall(p.stdout + p.stderr)
    rows = (0 if n[-1] == "No" else int(n[-1].replace(",", ""))) if n else -1
    return p.returncode == 0 and "Error:" not in p.stderr, rows, p.stderr[-1500:], time.monotonic() - t0

def restart_hive():
    subprocess.run(["docker", "restart", HIVE], capture_output=True)
    for _ in range(90):
        if beeline("SELECT 1", "default", 60)[0]:
            return
        time.sleep(2)
    sys.exit("Hive did not come back after a restart")

if not beeline("SELECT 1", "default", 60)[0]:
    restart_hive()
ddl = ["CREATE DATABASE IF NOT EXISTS tpcds_smoke;", "USE tpcds_smoke;"]
for t, d in M["tables"].items():
    cols = ", ".join(f"`{n}` {ty}" for n, ty in d["schema"])
    ddl += [f"DROP TABLE IF EXISTS {t};", f"CREATE EXTERNAL TABLE {t} ({cols}) STORED AS PARQUET LOCATION '{d['path']}';"]
ok, _, err, _ = beeline("\n".join(ddl), "default", 600)
if not ok:
    sys.exit(f"DDL failed:\n{err}")

spark = {r["query"]: r for r in map(json.loads, open(f"{OUT}/smoke_spark.jsonl"))}
good = 0
with open(f"{OUT}/smoke_hive{'_rerun' if ONLY else ''}.jsonl", "w") as f:
    for name in ONLY or spark:  # same order as the Spark run
        sql = open(f"{QDIR}/{name}.sql").read().strip().rstrip(";")
        ok, rows, err, secs = beeline(sql)
        same = ok and rows == spark[name]["rows"]
        r = {"query": name, "ok": ok, "rows": rows, "spark_rows": spark[name]["rows"], "rows_match": same,
             "seconds": round(secs, 2), "error": None if ok else err}
        f.write(json.dumps(r) + "\n"); f.flush(); good += same
        print(f"{name:5s} {'ok ' if ok else 'FAIL'} hive {rows:6d} / spark {spark[name]['rows']:6d} rows {secs:7.1f}s", flush=True)
        if not ok:
            restart_hive()
print(f"hive: {good}/{len(ONLY or spark)} queries ran with the same row count as Spark")
