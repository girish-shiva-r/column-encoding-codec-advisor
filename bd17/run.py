"""BD-17 pilot E4: workload-aware vs workload-blind (data-only) per-column advisor.
Both advisors use the SAME measured cost table and the SAME solver; the only difference
is the per-column weight: data-only = every column equally important, workload-aware =
how often the TRAINING queries read the column. Evaluation runs on Spark 3.5 with
fresh query instances plus unseen query templates."""
import json, os, sys, time, random, shutil
import numpy as np, pyarrow as pa, pyarrow.parquet as pq, pyarrow.feather as feather

D = os.environ.get("BD17_DIR", "/tmp/bd17exp")
TBL = feather.read_table(f"{D}/store_sales.arrow")
N = TBL.num_rows
COLS = TBL.column_names
CODECS = [("NONE", None), ("SNAPPY", None), ("LZ4", None), ("ZSTD", 1), ("ZSTD", 3), ("ZSTD", 9)]

def kind(c):
    t = TBL.schema.field(c).type
    return "str" if pa.types.is_string(t) else "int"
def encodings(c):
    return ["DICT", "PLAIN", "DELTA_BYTE_ARRAY" if kind(c) == "str" else "DELTA_BINARY_PACKED"]
def cands(c):
    return [(e, cd, lv) for e in encodings(c) for cd, lv in CODECS]
def cname(k): return f"{k[0]}+{k[1]}{'' if k[2] is None else k[2]}"

def write(table, cfg, path, rg=1_000_000):
    """cfg: col -> (encoding, codec, level)"""
    cols = table.column_names
    use_dict = [c for c in cols if cfg[c][0] == "DICT"]
    col_enc = {c: cfg[c][0] for c in cols if cfg[c][0] != "DICT"}
    comp = {c: cfg[c][1].lower() for c in cols}
    lvl = {c: cfg[c][2] for c in cols if cfg[c][2] is not None}
    pq.write_table(table, path, row_group_size=rg, use_dictionary=use_dict or False,
                   column_encoding=col_enc or None, compression=comp,
                   compression_level=lvl or None, store_decimal_as_integer=True)

# ---------------- Spark ----------------
_spark = None
def spark():
    global _spark
    if _spark is None:
        from pyspark.sql import SparkSession
        _spark = (SparkSession.builder.master("local[2]").config("spark.driver.memory", "4g")
                  .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "4")
                  .getOrCreate())
        _spark.sparkContext.setLogLevel("ERROR")
    return _spark

def time_job(fn, reps=3):
    fn()  # warm-up
    ts = []
    for _ in range(reps):
        t = time.perf_counter(); fn(); ts.append(time.perf_counter() - t)
    return float(np.median(ts)), float(min(ts))

# ---------------- workload ----------------
DMIN, DMAX = 2450816, 2450816 + 1822
TEMPLATES = {  # name: (frequency in recurring workload, columns, sql builder)
 "T1_store_sales":  (10, lambda r: (a := r.randint(DMIN, DMAX - 90)) and f"SELECT ss_store_sk, sum(ss_ext_sales_price), sum(ss_net_profit) FROM ss WHERE ss_sold_date_sk BETWEEN {a} AND {a+r.randint(30,90)} GROUP BY ss_store_sk"),
 "T2_top_items":    (10, lambda r: (a := r.randint(DMIN, DMAX - 90)) and f"SELECT ss_item_sk, sum(ss_ext_sales_price) s, sum(ss_quantity) q FROM ss WHERE ss_sold_date_sk BETWEEN {a} AND {a+r.randint(30,90)} GROUP BY ss_item_sk ORDER BY s DESC LIMIT 100"),
 "T3_cust_spend":   (5,  lambda r: (a := r.randint(DMIN, DMAX - 365)) and f"SELECT ss_customer_sk, sum(ss_net_paid) p FROM ss WHERE ss_sold_date_sk BETWEEN {a} AND {a+365} GROUP BY ss_customer_sk ORDER BY p DESC LIMIT 100"),
 "T4_promo":        (5,  lambda r: (a := r.randint(DMIN, DMAX - 180)) and f"SELECT ss_promo_sk, sum(ss_ext_sales_price), sum(ss_coupon_amt) FROM ss WHERE ss_sold_date_sk BETWEEN {a} AND {a+180} AND ss_promo_sk IS NOT NULL GROUP BY ss_promo_sk"),
 "T5_basket":       (10, lambda r: (a := r.randint(DMIN, DMAX - 60)) and f"SELECT ss_store_sk, avg(q) FROM (SELECT ss_ticket_number, ss_store_sk, sum(ss_quantity) q FROM ss WHERE ss_sold_date_sk BETWEEN {a} AND {a+60} GROUP BY ss_ticket_number, ss_store_sk) GROUP BY ss_store_sk"),
 "T6_margin":       (5,  lambda r: f"SELECT ss_store_sk, sum(ss_net_profit)/sum(ss_ext_sales_price), sum(ss_ext_wholesale_cost) FROM ss WHERE ss_store_sk <= {r.randint(4,12)} GROUP BY ss_store_sk"),
 "T7_price":        (5,  lambda r: (i := r.randint(1, 17000)) and f"SELECT ss_item_sk, avg(ss_list_price), avg(ss_sales_price), sum(ss_quantity) FROM ss WHERE ss_item_sk BETWEEN {i} AND {i+800} AND ss_sold_date_sk > {r.randint(DMIN, DMAX-400)} GROUP BY ss_item_sk"),
 "T8_discount":     (3,  lambda r: (a := r.randint(DMIN, DMAX - 120)) and f"SELECT ss_store_sk, sum(ss_ext_discount_amt)/sum(ss_ext_list_price) FROM ss WHERE ss_sold_date_sk BETWEEN {a} AND {a+120} GROUP BY ss_store_sk"),
 "T9_demo":         (3,  lambda r: (a := r.randint(DMIN, DMAX - 120)) and f"SELECT ss_hdemo_sk % 20 b, count(DISTINCT ss_cdemo_sk), sum(ss_ext_sales_price) FROM ss WHERE ss_sold_date_sk BETWEEN {a} AND {a+120} GROUP BY b"),
 "T10_addr":        (3,  lambda r: (a := r.randint(DMIN, DMAX - 120)) and f"SELECT ss_addr_sk % 50 b, sum(ss_net_paid) FROM ss WHERE ss_sold_date_sk BETWEEN {a} AND {a+120} GROUP BY b"),
 "T11_tax":         (1,  lambda r: (a := r.randint(DMIN, DMAX - 365)) and f"SELECT ss_store_sk, sum(ss_ext_tax), sum(ss_net_paid_inc_tax) FROM ss WHERE ss_sold_date_sk BETWEEN {a} AND {a+365} GROUP BY ss_store_sk"),
 "T12_hourly":      (1,  lambda r: f"SELECT floor(ss_sold_time_sk/3600) h, sum(ss_ext_sales_price) FROM ss WHERE ss_store_sk = {r.randint(1,12)} GROUP BY h"),
}
UNSEEN = {  # never in training: tests robustness to workload drift
 "U1_audit":        (1, lambda r: f"SELECT count(*), count(DISTINCT ss_receipt_code) FROM ss WHERE ss_status = '{r.choice(['RETURNED','CANCELLED'])}' AND ss_note LIKE '%{r.choice(['damaged','refund','warranty'])}%'"),
 "U2_returns":      (1, lambda r: (a := r.randint(DMIN, DMAX - 180)) and f"SELECT ss_item_sk, sum(ss_quantity) FROM ss WHERE ss_status = 'RETURNED' AND ss_sold_date_sk BETWEEN {a} AND {a+180} GROUP BY ss_item_sk ORDER BY 2 DESC LIMIT 50"),
 "U3_wholesale":    (1, lambda r: f"SELECT ss_item_sk % 100 b, avg(ss_wholesale_cost), sum(ss_ext_wholesale_cost) FROM ss GROUP BY b"),
}

def columns_of(sql): return [c for c in COLS if c in sql]

def make_queries(templates, seed, k):
    r = random.Random(seed)
    return [(name, f, tpl(r)) for name, (f, tpl) in templates.items() for _ in range(k)]

TRAIN = make_queries(TEMPLATES, 1, 3)               # used ONLY to derive weights
TEST = make_queries(TEMPLATES, 2, 2)                # fresh parameters, same templates
TEST_UNSEEN = make_queries(UNSEEN, 3, 2)            # new templates

def workload_weights():
    w = {c: 0.0 for c in COLS}
    for name, f, sql in TRAIN:
        for c in columns_of(sql): w[c] += f
    return w

# ---------------- stage 1: sample-based cost table ----------------
def stage_costs(sample_rows=1_000_000):
    out = f"{D}/costs.json"
    if os.path.exists(out): return json.load(open(out))
    # BtrBlocks-style stratified sample: 10 evenly spaced contiguous slices
    sl = sample_rows // 10
    starts = np.linspace(0, N - sl, 10).astype(int)
    S = pa.concat_tables([TBL.slice(int(s), sl) for s in starts])
    scale = N / S.num_rows
    sp = spark(); from pyspark.sql import functions as F
    costs = {}
    tmp = f"{D}/tmp"; os.makedirs(tmp, exist_ok=True)
    for c in COLS:
        costs[c] = {}
        for k in cands(c):
            p = f"{tmp}/{c}.parquet"
            write(S.select([c]), {c: k}, p, rg=S.num_rows)
            size = os.path.getsize(p) * scale
            df = sp.read.parquet(p)
            med, mn = time_job(lambda: df.agg(F.sum(F.xxhash64(c))).collect())
            costs[c][cname(k)] = {"k": list(k), "size": size, "t": mn * scale}
        print(c, "done", flush=True)
    json.dump(costs, open(out, "w"), indent=1)
    return costs

# ---------------- stage 2: advisors ----------------
def solve(costs, w, lam):
    """Lagrangian of: min sum size  s.t.  sum w_c * t_c <= B  (multiple-choice knapsack).
    For a given multiplier lam each column is chosen independently."""
    cfg, S, T = {}, 0.0, 0.0
    for c in COLS:
        best = min(costs[c].values(), key=lambda v: v["size"] + lam * w[c] * v["t"])
        cfg[c] = tuple(best["k"]); S += best["size"]; T += w[c] * best["t"]
    return cfg, S

def pick_lams(costs, w, targets):
    lams = np.logspace(3, 11, 400)
    pts = [(lam, solve(costs, w, lam)[1]) for lam in lams]
    chosen = []
    for tgt in targets:  # smallest-time point whose predicted size <= target
        ok = [lam for lam, s in pts if s <= tgt]
        chosen.append(max(ok) if ok else lams[0])
    return chosen

# ---------------- stage 3: evaluation on Spark ----------------
def evaluate(label, cfg):
    p = f"{D}/eval_{label}.parquet"
    write(TBL, cfg, p)
    size = os.path.getsize(p)
    sp = spark()
    sp.read.parquet(p).createOrReplaceTempView("ss")
    res = {"label": label, "size_mb": size / 1e6, "q": []}
    for name, f, sql in TEST + TEST_UNSEEN:
        med, mn = time_job(lambda: sp.sql(sql).collect())
        res["q"].append({"name": name, "f": f, "unseen": name.startswith("U"), "t": med})
    os.remove(p)
    res["recurring_s"] = sum(q["f"] * q["t"] for q in res["q"] if not q["unseen"])
    res["unseen_s"] = sum(q["t"] for q in res["q"] if q["unseen"])
    print(f"{label:28s} size {res['size_mb']:7.1f} MB  recurring {res['recurring_s']:7.2f} s  unseen {res['unseen_s']:6.2f} s", flush=True)
    return res

if __name__ == "__main__":
    costs = stage_costs()
    w_work = workload_weights()
    mean_w = np.mean(list(w_work.values()))
    w_work = {c: v / mean_w for c, v in w_work.items()}      # same total weight as data-only
    w_data = {c: 1.0 for c in COLS}
    json.dump(w_work, open(f"{D}/weights.json", "w"), indent=1)

    results = []
    uniform = {"Uniform DICT+SNAPPY (Spark default)": ("DICT", "SNAPPY", None),
               "Uniform DICT+NONE": ("DICT", "NONE", None),
               "Uniform DICT+LZ4": ("DICT", "LZ4", None),
               "Uniform DICT+ZSTD1": ("DICT", "ZSTD", 1),
               "Uniform DICT+ZSTD3": ("DICT", "ZSTD", 3),
               "Uniform DICT+ZSTD9": ("DICT", "ZSTD", 9)}
    pred_size = {}
    for lab, k in uniform.items():
        pred_size[lab] = sum(costs[c][cname(k)]["size"] for c in COLS)
    # size targets spanning the uniform range (from ZSTD9-sized down to well below it)
    s_lo = min(solve(costs, w_data, 1e3)[1], solve(costs, w_work, 1e3)[1])
    targets = sorted({pred_size["Uniform DICT+ZSTD9"], pred_size["Uniform DICT+ZSTD1"],
                      pred_size["Uniform DICT+SNAPPY (Spark default)"],
                      s_lo + 0.5 * (pred_size["Uniform DICT+ZSTD9"] - s_lo)})
    plan = {}
    for m, w in (("DataOnly", w_data), ("Workload", w_work)):
        for i, lam in enumerate(pick_lams(costs, w, targets)):
            cfg, s = solve(costs, w, lam)
            plan[f"{m}-{i+1}"] = (cfg, lam, s)
    json.dump({k: {"lam": v[1], "pred_size_mb": v[2] / 1e6, "cfg": {c: cname(x) for c, x in v[0].items()}}
               for k, v in plan.items()}, open(f"{D}/plans.json", "w"), indent=1)
    for lab, k in uniform.items():
        results.append(evaluate(lab, {c: k for c in COLS}))
    for lab, (cfg, lam, s) in plan.items():
        results.append(evaluate(lab, cfg))
    json.dump(results, open(f"{D}/results.json", "w"), indent=1)
