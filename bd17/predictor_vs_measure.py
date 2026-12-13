"""E6: BD-20-style predictor vs BD-17 measure-on-sample.
Predictor: gradient-boosted trees trained on synthetic column kinds, input = column statistics
from a 20k-row sample + which option, output = predicted bytes/row. Never sees the test table.
Measure: write every option on the stratified sample and read off the size (costs.json).
Goal for every plan: smallest file (the storage-optimal point). Plans are then written in full
and their real size and Spark query time are measured."""
import json, os, zlib, random, numpy as np, pyarrow as pa, pyarrow.parquet as pq
from sklearn.ensemble import HistGradientBoostingRegressor
import run as R

rng = np.random.default_rng(11)
NROW = 100_000

def money_arr(x):
    cents = np.round(np.asarray(x) * 100).astype(np.int64)
    w = np.empty((len(cents), 2), dtype=np.int64); w[:, 0] = cents; w[:, 1] = np.where(cents < 0, -1, 0)
    return pa.Array.from_buffers(pa.decimal128(7, 2), len(cents), [None, pa.py_buffer(w.tobytes())])

WORDS = np.array("alpha beta gamma delta store item price order ship return gift card cash late fast blue red".split())
def gen(kind):
    n = NROW
    if kind == "int_sorted":   return pa.array(np.sort(rng.integers(0, 10**rng.integers(5, 9), n)), pa.int64())
    if kind == "int_lowcard":  return pa.array(rng.integers(0, rng.integers(2, 80), n), pa.int32())
    if kind == "int_random":   return pa.array(rng.integers(0, 2**31 - 1, n), pa.int32())
    if kind == "int_zipf":     return pa.array(np.minimum(rng.zipf(rng.uniform(1.2, 2.5), n), 10**6), pa.int32())
    if kind == "int_ts":       return pa.array(np.cumsum(rng.integers(0, rng.integers(2, 100), n)) + 10**9, pa.int64())
    if kind == "int_runs":     return pa.array(np.repeat(rng.integers(0, 10**6, n), rng.integers(5, 500, n))[:n], pa.int32())
    if kind == "int_catids":   return pa.array(rng.choice(rng.integers(10**6, 10**9, rng.integers(5, 2000)), n), pa.int32())
    if kind == "dec_money":    return money_arr(rng.uniform(0, 10**rng.integers(2, 5), n))
    if kind == "dec_few":      return money_arr(rng.choice(np.round(rng.uniform(1, 500, rng.integers(2, 50)), 2), n))
    if kind == "dec_zeroish":  return money_arr(np.where(rng.random(n) < rng.uniform(.5, .95), 0, rng.uniform(0, 1000, n)))
    if kind == "dec_walk":     return money_arr(np.abs(np.cumsum(rng.normal(0, 1, n))) + 100)
    if kind == "str_city":     return pa.array(rng.choice(np.array([f"city_{i}" for i in range(rng.integers(3, 200))]), n))
    if kind == "str_text":     return pa.array([" ".join(rng.choice(WORDS, rng.integers(3, 20))) for _ in range(n)])
    if kind == "str_uuid":     return pa.array([f"{x:032x}" for x in rng.integers(0, 2**63, n)])
    if kind == "str_url":      return pa.array(sorted(f"https://shop.example.com/p/{x}" for x in rng.integers(0, 10**7, n)))
    if kind == "str_status":   return pa.array(rng.choice(np.array(["OK", "FAILED", "PENDING", "SHIPPED"]), n, p=[.7, .1, .1, .1]))
    if kind == "str_sku":      return pa.array([f"SKU-{a:05d}-{b}" for a, b in zip(rng.integers(0, 99999, n), rng.choice(list("ABCDEFG"), n))])
KINDS = ["int_sorted", "int_lowcard", "int_random", "int_zipf", "int_ts", "int_runs", "int_catids",
         "dec_money", "dec_few", "dec_zeroish", "dec_walk",
         "str_city", "str_text", "str_uuid", "str_url", "str_status", "str_sku"]

def feats(arr):
    s = arr.slice(0, min(20000, len(arr)))
    t = arr.type
    is_str = pa.types.is_string(t); is_dec = pa.types.is_decimal(t)
    if is_dec: vals = np.frombuffer(s.buffers()[1], dtype=np.int64)[0::2][: len(s)].astype(float)
    elif is_str: vals = None
    else: vals = s.to_numpy(zero_copy_only=False).astype(float)
    py = s.to_pylist()
    py = [v for v in py if v is not None]
    keys = py if is_str else list(vals[~np.isnan(vals)]) if vals is not None else py
    uniq, cnt = np.unique(np.array(keys, dtype=object if is_str else float), return_counts=True)
    p = cnt / cnt.sum(); ent = float(-(p * np.log2(p)).sum())
    runs = 1 + sum(1 for a, b in zip(keys, keys[1:]) if a != b)
    srt = float(np.mean([a <= b for a, b in zip(keys, keys[1:])])) if len(keys) > 1 else 1.0
    raw = ("\n".join(keys) if is_str else np.asarray(keys).tobytes()).encode() if is_str else np.asarray(keys).tobytes()
    zr = len(zlib.compress(raw, 1)) / max(1, len(raw))
    if is_str:
        L = np.array([len(x) for x in keys]); rngv = bw = db = 0.0
    else:
        L = np.full(len(keys), 8); v = np.asarray(keys)
        rngv = float(np.log10(1 + v.max() - v.min())); bw = float(np.log2(1 + v.max() - v.min()))
        db = float(np.log2(1 + np.median(np.abs(np.diff(v))))) if len(v) > 1 else 0.0
    return [int(not is_str and not is_dec), int(is_dec), int(is_str), len(uniq) / len(keys), np.log10(len(uniq)),
            ent, len(keys) / runs, srt, zr, L.mean(), L.max(), L.std(), rngv, bw, db]

ENC = ["DICT", "PLAIN", "DELTA"]
COD = [("NONE", None), ("SNAPPY", None), ("LZ4", None), ("ZSTD", 1), ("ZSTD", 3), ("ZSTD", 9)]
def opt_feats(e, c):
    return [int(e == x) for x in ENC] + [int((c[0], c[1]) == x) for x in COD]
def real_enc(e, arr):
    if e != "DELTA": return e
    return "DELTA_BYTE_ARRAY" if pa.types.is_string(arr.type) else "DELTA_BINARY_PACKED"

def size_bpr(arr, e, c):
    p = f"{R.D}/tmp/p.parquet"
    R.write(pa.table({"x": arr}), {"x": (real_enc(e, arr), c[0], c[1])}, p, rg=len(arr))
    return os.path.getsize(p) / len(arr)

# ---- training set: 17 kinds x 10 columns x 18 options ----
X, y = [], []
for k in KINDS:
    for _ in range(10):
        a = gen(k); f = feats(a)
        for e in ENC:
            for c in COD:
                X.append(f + opt_feats(e, c)); y.append(np.log(size_bpr(a, e, c)))
    print("trained kind", k, flush=True)
model = HistGradientBoostingRegressor(max_iter=400, learning_rate=0.05, random_state=0).fit(np.array(X), np.array(y))

# ---- apply to the TPC-DS-shaped table (never seen in training) ----
costs = json.load(open(f"{R.D}/costs.json"))
TBL = R.TBL
pred, err = {}, []
for col in R.COLS:
    a = TBL.column(col).combine_chunks()
    a = a.slice(0, 1_000_000)
    f = feats(a); pred[col] = {}
    for e in ENC:
        for c in COD:
            name = f"{real_enc(e, a) if e != 'DICT' else 'DICT'}+{c[0]}{'' if c[1] is None else c[1]}"
            bpr = float(np.exp(model.predict(np.array([f + opt_feats(e, c)]))[0]))
            pred[col][name] = bpr * R.N
            true = costs[col][name]["size"]
            err.append(abs(bpr * R.N - true) / true)
print("predictor size error on TPC-DS columns: median %.1f%%, 90th %.1f%%" % (np.median(err) * 100, np.percentile(err, 90) * 100))

def plan_from(score, allowed=lambda n: True):
    return {c: tuple(costs[c][min((n for n in score[c] if allowed(n)), key=lambda n: score[c][n])]["k"]) for c in R.COLS}
meas = {c: {n: v["size"] for n, v in costs[c].items()} for c in R.COLS}
plans = {
    "Spark default": {c: ("DICT", "SNAPPY", None) for c in R.COLS},
    "Predictor, codec only (BD-20 style)": plan_from(pred, lambda n: n.startswith("DICT+")),
    "Predictor, encoding+codec": plan_from(pred),
    "Measured, encoding+codec (BD-17)": plan_from(meas),
}
json.dump({k: {c: R.cname(v) for c, v in p.items()} for k, p in plans.items()}, open(f"{R.D}/e6_plans.json", "w"), indent=1)

files = {}
for i, (lab, cfg) in enumerate(plans.items()):
    p = f"{R.D}/e6_{i}.parquet"; R.write(TBL, cfg, p); files[lab] = p
sp = R.spark(); Q = R.TEST + R.TEST_UNSEEN
sp.read.parquet(files["Spark default"]).createOrReplaceTempView("ss")
for _, _, s in Q: sp.sql(s).collect()
out = {lab: {"size_mb": os.path.getsize(p) / 1e6, "rounds": []} for lab, p in files.items()}
rnd = random.Random(9)
for r in range(3):
    order = list(files); rnd.shuffle(order)
    for lab in order:
        sp.read.parquet(files[lab]).createOrReplaceTempView("ss")
        out[lab]["rounds"].append([{"name": n, "f": f, "t": R.time_job(lambda: sp.sql(s).collect())[0]} for n, f, s in Q])
        print(f"round {r+1} {lab}", flush=True)
json.dump({"out": out, "size_err_median": float(np.median(err)), "size_err_p90": float(np.percentile(err, 90))},
          open(f"{R.D}/e6.json", "w"), indent=1)
for p in files.values(): os.remove(p)
