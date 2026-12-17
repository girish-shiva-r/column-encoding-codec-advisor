"""Ablation: what does encoding choice contribute?
CodecOnly  = dictionary encoding fixed (Spark default), advisor picks only the codec per column (BD-20-like)
EncOnly    = codec fixed to SNAPPY (Spark default), advisor picks only the encoding per column
Full       = advisor picks encoding + codec (BD-17)
All use the same measured cost table; 3 rounds, shuffled order."""
import json, os, random, numpy as np
import run as R

costs = json.load(open(f"{R.D}/costs.json"))
w_data = {c: 1.0 for c in R.COLS}
ww = json.load(open(f"{R.D}/weights.json"))

def restrict(pred):
    return {c: {k: v for k, v in costs[c].items() if pred(v["k"])} for c in R.COLS}
spaces = {"CodecOnly": restrict(lambda k: k[0] == "DICT"),
          "EncOnly": restrict(lambda k: k[1] == "SNAPPY"),
          "Full": costs}
def solve(cs, w, lam):
    cfg, S = {}, 0.0
    for c in R.COLS:
        b = min(cs[c].values(), key=lambda v: v["size"] + lam * w[c] * v["t"])
        cfg[c] = tuple(b["k"]); S += b["size"]
    return cfg, S

cfgs = {"Uniform SNAPPY (default)": {c: ("DICT", "SNAPPY", None) for c in R.COLS}}
plan_info = {}
for sp_name in ["CodecOnly", "EncOnly", "Full"]:
    for wname, w in (("Data", w_data), ("Workload", ww)):
        if sp_name == "EncOnly" and wname == "Workload": continue
        for tag, lam in (("small", 1e3), ("fast", 5e8)):
            cfg, S = solve(spaces[sp_name], w, lam)
            lab = f"{sp_name}-{wname}-{tag}"
            cfgs[lab] = cfg; plan_info[lab] = S / 1e6
json.dump(plan_info, open(f"{R.D}/ablation_plans.json", "w"), indent=1)

files = {}
for i, (lab, cfg) in enumerate(cfgs.items()):
    p = f"{R.D}/abl_{i}.parquet"; R.write(R.TBL, cfg, p); files[lab] = p
sp = R.spark()
Q = R.TEST + R.TEST_UNSEEN
sp.read.parquet(files["Uniform SNAPPY (default)"]).createOrReplaceTempView("ss")
for _, _, sql in Q: sp.sql(sql).collect()
out = {lab: {"size_mb": os.path.getsize(p) / 1e6, "rounds": []} for lab, p in files.items()}
rnd = random.Random(11)
for r in range(3):
    order = list(files); rnd.shuffle(order)
    for lab in order:
        sp.read.parquet(files[lab]).createOrReplaceTempView("ss")
        per_q = [{"name": n, "f": f, "t": R.time_job(lambda: sp.sql(s).collect())[0]} for n, f, s in Q]
        out[lab]["rounds"].append(per_q)
        rec = sum(q["f"] * q["t"] for q in per_q if not q["name"].startswith("U"))
        print(f"round {r+1} {lab:28s} {out[lab]['size_mb']:6.1f} MB recurring {rec:6.2f}s", flush=True)
json.dump(out, open(f"{R.D}/ablation.json", "w"), indent=1)
