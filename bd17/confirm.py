"""Confirmation run: 8 key configurations, 3 rounds, shuffled order each round, files written once."""
import json, os, random, numpy as np
import run as R

plans = json.load(open(f"{R.D}/plans.json"))
costs = json.load(open(f"{R.D}/costs.json"))
def parse(cfgnames):
    return {c: tuple(costs[c][n]["k"]) for c, n in cfgnames.items()}
cfgs = {
    "Uniform SNAPPY (default)": {c: ("DICT", "SNAPPY", None) for c in R.COLS},
    "Uniform ZSTD1":            {c: ("DICT", "ZSTD", 1) for c in R.COLS},
}
for k in ["DataOnly-1", "Workload-1", "DataOnly-3", "Workload-2", "DataOnly-4", "Workload-4"]:
    cfgs[k] = parse(plans[k]["cfg"])

files = {}
for lab, cfg in cfgs.items():
    p = f"{R.D}/conf_{lab.split()[0]}_{abs(hash(lab))}.parquet"
    R.write(R.TBL, cfg, p); files[lab] = p
sp = R.spark()
QUERIES = R.TEST + R.TEST_UNSEEN
out = {lab: {"size_mb": os.path.getsize(p) / 1e6, "rounds": []} for lab, p in files.items()}
# global warm-up so the JVM/JIT state is the same for everyone
sp.read.parquet(files["Uniform SNAPPY (default)"]).createOrReplaceTempView("ss")
for _, _, sql in QUERIES: sp.sql(sql).collect()
rnd = random.Random(7)
for r in range(3):
    order = list(files); rnd.shuffle(order)
    for lab in order:
        sp.read.parquet(files[lab]).createOrReplaceTempView("ss")
        per_q = []
        for name, f, sql in QUERIES:
            med, mn = R.time_job(lambda: sp.sql(sql).collect())
            per_q.append({"name": name, "f": f, "t": med})
        out[lab]["rounds"].append(per_q)
        rec = sum(q["f"] * q["t"] for q in per_q if not q["name"].startswith("U"))
        print(f"round {r+1} {lab:26s} {out[lab]['size_mb']:6.1f} MB recurring {rec:6.2f}s", flush=True)
json.dump(out, open(f"{R.D}/confirm.json", "w"), indent=1)
