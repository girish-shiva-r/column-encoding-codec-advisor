"""X1 / Phase 1, Hive side. Run on the PC's WSL host (plain Python, no packages), after
x1_spark.py has written the data and manifest.json:
    python3 x1_hive.py ~/bd17-env/data/x1_sf1/manifest.json <rounds>

For every Hive-readable setting it makes a database x1_<fmt>_<codec> of external tables over
the files Spark wrote, then times each query in its own beeline call on the host's monotonic
clock, minus beeline's start-up (fastest of 3 `SELECT 1` calls per setting and round). Each round checks the row count of store_sales
and of every query result; after any failure Hive is restarted, since a failed query can make
later queries return 0 rows. Results are appended to results_hive.jsonl next to the manifest;
a rerun skips complete (round, setting) groups.
shortcut: no Hive CPU time (Tez local mode exposes no per-query counter here); add it if X1 needs it."""
import json, os, random, re, subprocess, sys, time

MAN = os.path.expanduser(sys.argv[1]); ROUNDS = int(sys.argv[2])
M = json.load(open(MAN))
RES = os.path.join(os.path.dirname(MAN), "results_hive.jsonl")
URL = "jdbc:hive2://localhost:10000"
TIMED = re.compile(r"(\d+|No) rows? selected \((-?[\d.]+) seconds\)")
# Hive 3.1 bug: Spark-written ORC decimals read as decimal64 crash vectorized joins (ClassCastException
# LongColumnVector -> DecimalColumnVector). Turning decimal64 off keeps vectorization; applied to every setting.
SESSION = "SET hive.vectorized.input.format.supports.enabled=none;"

def beeline(sql, db="default", timeout=1800):
    """Run sql in one beeline call; returns (ok, list of (rows, seconds), stdout, stderr, host seconds)."""
    cmd = ["docker", "exec", "bd17-hive3", "beeline", "-u", f"{URL}/{db}",
           "--outputformat=csv2", "--showHeader=false", "-e", f"{SESSION} {sql}"]
    t0 = time.monotonic()
    try:
        p = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
    except subprocess.TimeoutExpired:
        return False, [], "", "timeout", time.monotonic() - t0
    host = time.monotonic() - t0
    timed = [(0 if n == "No" else int(n), float(s)) for n, s in TIMED.findall(p.stdout + p.stderr)]
    return p.returncode == 0 and "Error:" not in p.stderr, timed, p.stdout, p.stderr, host

def restart_hive():
    subprocess.run(["docker", "restart", "bd17-hive3"], capture_output=True)
    for _ in range(90):
        if beeline("SELECT 1", timeout=60)[0]:
            return
        time.sleep(2)
    sys.exit("Hive did not come back after a restart; stopping so no results are lost silently")

def ddl(name, cols, stored, path):
    c = ", ".join(f"`{n}` {t}" for n, t in cols)
    # recreate so the table follows this manifest's SF; external, so DROP keeps the files
    return f"DROP TABLE IF EXISTS {name}; CREATE EXTERNAL TABLE {name} ({c}) STORED AS {stored} LOCATION '{path}';"

def setup(s):
    db = f"x1_{s['fmt']}_{s['codec']}"
    stmts = [f"CREATE DATABASE IF NOT EXISTS {db};", f"USE {db};",
             ddl("store_sales", M["store_sales_schema"], s["fmt"].upper(), s["path"])]
    stmts += [ddl(t, d["schema"], "PARQUET", d["path"]) for t, d in M["dims"].items()]
    ok, _, _, err, _ = beeline("\n".join(stmts))
    if not ok:
        sys.exit(f"DDL failed for {db}:\n{err[-2000:]}")
    return db

if __name__ == "__main__":
    settings = [s for s in M["settings"] if s["hive"]]
    if not beeline("SELECT 1", timeout=60)[0]:
        restart_hive()
    dbs = {(s["fmt"], s["codec"]): setup(s) for s in settings}
    all_cols = ", ".join(f"`{n}`" for n, _ in M["store_sales_schema"])
    done = {}
    if os.path.exists(RES):  # keep only complete (round, setting) groups; a crashed one is redone
        lines = [json.loads(l) for l in open(RES)]
        for r in lines:
            done.setdefault((r["round"], r["fmt"], r["codec"]), set()).add(r["query"])
        done = {k: v for k, v in done.items() if v >= set(M["queries"])}
        with open(RES, "w") as f:
            f.writelines(json.dumps(r) + "\n" for r in lines if (r["round"], r["fmt"], r["codec"]) in done)
    for rnd in range(ROUNDS):
        order = settings[:]; random.Random(rnd).shuffle(order)
        for s in order:
            key = (rnd, s["fmt"], s["codec"]); db = dbs[key[1:]]
            if done.get(key, set()) >= set(M["queries"]):
                continue
            # fresh HiveServer2 per group: one long-lived Tez local-mode JVM slows 2-4x over hours
            restart_hive()
            # warm-up over every column, doubling as the row-count check; not recorded
            ok, _, out, _, _ = beeline(f"SELECT count(*), sum(hash({all_cols})) FROM store_sales", db)
            n = int(out.split(",")[0]) if ok and out.strip() else -1
            if n != M["source_rows"]:
                print(f"round {rnd} {db}: store_sales has {n} rows, expected {M['source_rows']}; restarting Hive", flush=True)
                restart_hive()
                continue
            # beeline start-up cost (JVM + connect), subtracted from every query's host time
            startup = min(beeline("SELECT 1", db)[4] for _ in range(3))
            with open(RES, "a") as f:
                for q, sql in M["queries"].items():
                    t0 = time.time()
                    ok, timed, _, err, host = beeline(sql, db)
                    rows, bl = timed[-1] if timed else (-1, None)
                    # the container wall clock jumps both ways (WSL resyncs it), so beeline's own time
                    # is kept for reference only; the measure is host monotonic time minus start-up
                    stepped = bl is not None and not 0 < bl <= host
                    secs = host - startup
                    good = ok and rows == M["expected_rows"][q]
                    f.write(json.dumps({"engine": "hive", "sf": M["sf"], "round": rnd, "fmt": s["fmt"],
                                        "codec": s["codec"], "query": q, "wall_s": secs, "cpu_s": None,
                                        "beeline_s": bl, "host_s": host, "startup_s": startup, "clock_step": stepped,
                                        "rows": rows, "ok": good, "ts": t0,
                                        "error": None if good else err[-1500:]}) + "\n"); f.flush()
                    if not good:
                        print(f"round {rnd} {db} {q}: failed (rows {rows}); restarting Hive", flush=True)
                        restart_hive()
            print(f"round {rnd} {db} done", flush=True)
