"""E5: robustness to workload change.
Three workload scenarios (A dashboards, B audit/returns, C pricing).
Plans (all: minimise total size subject to predicted decode time <= Spark default's):
  TunedA   - constraint for scenario A only
  Robust   - constraint for A, B and C simultaneously (worst case)
  DataOnly - every column weighted equally
Each plan is then measured on Spark under all three scenarios."""
import json, os, random, numpy as np, pulp
import run as R

costs = json.load(open(f"{R.D}/costs.json"))
ALL = {**R.TEMPLATES, **R.UNSEEN}
TPL = {n: v[1] for n, v in ALL.items()}
SCEN = {
 "A_dashboards": {"T1_store_sales":10,"T2_top_items":10,"T3_cust_spend":5,"T4_promo":5,"T5_basket":10,
                  "T6_margin":5,"T7_price":5,"T8_discount":3,"T9_demo":3,"T10_addr":3,"T11_tax":1,"T12_hourly":1},
 "B_audit":      {"U1_audit":8,"U2_returns":8,"U3_wholesale":4,"T11_tax":5,"T12_hourly":3,"T3_cust_spend":2,"T1_store_sales":1},
 "C_pricing":    {"T7_price":10,"T8_discount":8,"T6_margin":6,"U3_wholesale":6,"T2_top_items":2,"T4_promo":3},
}
# training instances (weights) and fresh test instances
def inst(seed, k):
    r = random.Random(seed); return [(n, TPL[n](r)) for n in ALL for _ in range(k)]
TRAIN, TEST = inst(101, 3), inst(202, 2)

def col_weights(scen, queries):
    w = {c: 0.0 for c in R.COLS}
    k = {n: sum(1 for m, _ in queries if m == n) for n in ALL}
    for n, sql in queries:
        f = scen.get(n, 0) / k[n]
        for c in R.columns_of(sql): w[c] += f
    return w
W = {s: col_weights(f, TRAIN) for s, f in SCEN.items()}
W["uniform"] = {c: 1.0 for c in R.COLS}
DEFAULT = "DICT+SNAPPY"
TARGET = 0.68

def plan(scen_list):
    prob = pulp.LpProblem("bd17", pulp.LpMinimize)
    x = {(c, o): pulp.LpVariable(f"x_{i}_{j}", cat="Binary")
         for i, c in enumerate(R.COLS) for j, o in enumerate(costs[c])}
    prob += pulp.lpSum(costs[c][o]["size"] * v for (c, o), v in x.items())
    for c in R.COLS:
        prob += pulp.lpSum(x[(c, o)] for o in costs[c]) == 1
    for s in scen_list:
        w = W[s]
        budget = TARGET * sum(w[c] * costs[c][DEFAULT]["t"] for c in R.COLS)
        prob += pulp.lpSum(w[c] * costs[c][o]["t"] * v for (c, o), v in x.items()) <= budget
    prob.solve(pulp.PULP_CBC_CMD(msg=0))
    return {c: tuple(costs[c][o]["k"]) for (c, o), v in x.items() if v.value() > 0.5}

plans = {
 "Spark default": {c: ("DICT", "SNAPPY", None) for c in R.COLS},
 "TunedA": plan(["A_dashboards"]),
 "Robust": plan(["A_dashboards", "B_audit", "C_pricing"]),
 "DataOnly": plan(["uniform"]),
}
json.dump({k: {c: R.cname(v) for c, v in p.items()} for k, p in plans.items()},
          open(f"{R.D}/robust_plans.json", "w"), indent=1)

files = {}
for i, (lab, cfg) in enumerate(plans.items()):
    p = f"{R.D}/rob_{i}.parquet"; R.write(R.TBL, cfg, p); files[lab] = p
sp = R.spark()
sp.read.parquet(files["Spark default"]).createOrReplaceTempView("ss")
for _, sql in TEST: sp.sql(sql).collect()
out = {lab: {"size_mb": os.path.getsize(p) / 1e6, "rounds": []} for lab, p in files.items()}
rnd = random.Random(5)
for r in range(3):
    order = list(files); rnd.shuffle(order)
    for lab in order:
        sp.read.parquet(files[lab]).createOrReplaceTempView("ss")
        out[lab]["rounds"].append([{"name": n, "t": R.time_job(lambda: sp.sql(s).collect())[0]} for n, s in TEST])
        print(f"round {r+1} {lab}", flush=True)
json.dump({"scen": SCEN, "out": out}, open(f"{R.D}/robust.json", "w"), indent=1)
for p in files.values(): os.remove(p)
