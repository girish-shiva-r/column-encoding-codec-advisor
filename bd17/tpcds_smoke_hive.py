"""TPC-DS smoke test, Hive side: can Hive 3.1 run the same 103 query files as Spark?

Run on the WSL host (plain Python, no packages) after tpcds_smoke_spark.py:
    python3 tpcds_smoke_hive.py ~/bd17-env/data/tpcds_sf1_hive/manifest.json [q4 q6 ...]
With query names, runs only those. MAPJOIN=false turns map joins off, the fallback
for a query that still differs from Spark with table statistics. Output: smoke_hive_mapjoin_<true|false>[_some].jsonl.
Makes database tpcds_smoke with external tables (Parquet, or the manifest's "format") over the files Spark wrote, runs each
query once in its own beeline call, compares the result rows with Spark's (compare_results.py), and writes
the output next to the manifest. A failed query restarts Hive, since a failure can poison later queries.
One pass, no timing claims: it lists the queries Hive cannot run, so they can be fixed before the cloud."""
import json, os, re, subprocess, sys, time
from compare_results import cell, difference

MAN = os.path.expanduser(sys.argv[1]); M = json.load(open(MAN)); OUT = os.path.dirname(MAN)
ONLY = sys.argv[2:]
MAPJOIN = os.environ.get("MAPJOIN", "true"); assert MAPJOIN in ("true", "false")
SEP = "\x01"  # csv2 does not quote, so commas inside item descriptions would split a cell
QDIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "tpcds_queries")
HIVE = os.environ.get("HIVE_CONTAINER", "bd17-hive3")  # empty on Dataproc: beeline runs on the master itself
ROWS = re.compile(r"([\d,]+|No) rows? selected")  # beeline prints 1,031
# supports.enabled=none: Hive 3.1 decimal64 bug, see archive/x1_hive.py
# per query, on every layout: q2's shared-work plan is invalid in Hive 3.1.3 on ORC (Tez 1-1 edge, 2026-12-20)
QUERY_SETTINGS = {"q2": "SET hive.optimize.shared.work=false;"}
SESSION = f"SET hive.vectorized.input.format.supports.enabled=none; SET hive.auto.convert.join={MAPJOIN};"

def beeline(sql, db="tpcds_smoke", timeout=1800):
    cmd = (["docker", "exec", HIVE] if HIVE else []) + ["beeline", "-u", f"jdbc:hive2://localhost:10000/{db}",
           "--outputformat=dsv", f"--delimiterForDSV={SEP}", "--showHeader=false", "-e", f"{SESSION} {sql}"]
    t0 = time.monotonic()
    try:
        p = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
    except subprocess.TimeoutExpired:
        return False, -1, "timeout", time.monotonic() - t0, None
    n = ROWS.findall(p.stdout + p.stderr)
    rows = (0 if n[-1] == "No" else int(n[-1].replace(",", ""))) if n else -1
    return p.returncode == 0 and "Error:" not in p.stderr, rows, p.stderr[-1500:], time.monotonic() - t0, p.stdout

def restart_hive():
    subprocess.run(["docker", "restart", HIVE] if HIVE else ["sudo", "systemctl", "restart", "hive-server2"], capture_output=True)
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
    ddl += [f"DROP TABLE IF EXISTS {t};", f"CREATE EXTERNAL TABLE {t} ({cols}) STORED AS {M.get('format', 'parquet')} LOCATION '{d['path']}';"]
ok, _, err, _, _ = beeline("\n".join(ddl), "default", 600)
if not ok:
    sys.exit(f"DDL failed:\n{err}")
# without statistics Hive 3.1.3 silently drops rows in q54 and q64 (2026-12-18)
ok, _, err, _, _ = beeline(" ".join(f"ANALYZE TABLE {t} COMPUTE STATISTICS; ANALYZE TABLE {t} COMPUTE STATISTICS FOR COLUMNS;" for t in M["tables"]))
if not ok:
    sys.exit(f"ANALYZE failed:\n{err}")

spark = {r["query"]: r for r in map(json.loads, open(f"{OUT}/smoke_spark.jsonl"))}
good = 0
with open(f"{OUT}/smoke_hive_mapjoin_{MAPJOIN}{'_some' if ONLY else ''}.jsonl", "w") as f:
    for name in ONLY or spark:  # same order as the Spark run
        sql = open(f"{QDIR}/{name}.sql").read().strip().rstrip(";")
        ok, rows, err, secs, out = beeline(f"{QUERY_SETTINGS.get(name, '')} {sql}")
        result = [[cell(v) for v in l.split(SEP)] for l in out.split("\n")[:-1]] if ok else None
        assert not ok or len(result) == rows, f"{name}: parsed {len(result)} rows, beeline reported {rows}"
        diff = difference(result, spark[name]["result"]) if ok else "failed"
        r = {"query": name, "ok": ok, "rows": rows, "spark_rows": spark[name]["rows"], "diff": diff,
             "seconds": round(secs, 2), "error": None if ok else err, "result": result}
        f.write(json.dumps(r) + "\n"); f.flush(); good += diff is None
        print(f"{name:5s} {'FAIL' if not ok else 'DIFF' if diff else 'same'} hive {rows:6d} / spark {spark[name]['rows']:6d} rows {secs:7.1f}s", flush=True)
        if not ok:
            restart_hive()
print(f"hive: {good}/{len(ONLY or spark)} queries gave the same result as Spark (map joins {MAPJOIN})")
