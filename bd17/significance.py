"""Is the advisor layout faster than each baseline of the same format? Paired Wilcoxon signed-rank test over queries.
    python3 significance.py [--metric wall|query|cpu] <timed_run jsonl files>...   # e.g. timed_runs/tpcds_sf10_spark.jsonl
metric: wall = wall_s (default); query = wall_s minus the engine's start-up (the median start_s, the fastest
"SELECT 1" of each layout's session, over all of that engine's runs: one constant per engine, so it adds no noise); cpu = cpu_s (Spark: executor CPU from the event log; Hive: CPU of the query's DAGs).
    python3 significance.py                                      # self-check
Per engine and query: the median wall time over rounds of runs that worked and gave the same answer. A pair uses the
queries both layouts have. Pairs: <fmt>_advisor against <fmt>_default/_none/_snappy, and the ablation <fmt>_advisor
against <fmt>_stats. Reports the median speedup (baseline / advisor time), queries the advisor won, the two-sided p
value, Holm-corrected within each engine, and the rank-biserial effect size (+1: advisor faster on every query)."""
import json, statistics, sys
from collections import defaultdict
from scipy.stats import rankdata, wilcoxon

METRICS = {"wall": lambda r: r["wall_s"], "query": lambda r: r["wall_s"] - r["start_med"], "cpu": lambda r: r["cpu_s"]}

def medians(rows, metric="wall"):
    start = defaultdict(list)
    for r in rows:
        start[r["engine"]].append(r.get("start_s") or 0)
    t = defaultdict(list)  # (engine, layout, query) -> values of the metric
    for r in rows:
        r = {**r, "start_med": statistics.median(start[r["engine"]])}
        if r["ok"] and r["same"] and METRICS[metric](r) is not None:
            t[r["engine"], r["layout"], r["query"]].append(METRICS[metric](r))
    return {k: statistics.median(v) for k, v in t.items()}

def rank_biserial(diffs):
    d = [x for x in diffs if x]
    ranks = rankdata([abs(x) for x in d])
    pos = sum(r for r, x in zip(ranks, d) if x > 0)
    return (2 * pos - sum(ranks)) / sum(ranks) if d else 0.0

def tests(rows, metric="wall"):
    m, out = medians(rows, metric), []
    for eng in sorted({k[0] for k in m}):
        lay = {k[1] for k in m if k[0] == eng}
        res = []
        for fmt in ("orc", "parquet"):
            adv = f"{fmt}_advisor"
            for base in (f"{fmt}_default", f"{fmt}_none", f"{fmt}_snappy", f"{fmt}_stats"):
                if adv not in lay or base not in lay:
                    continue
                qs = sorted(q for (e, l, q) in m if e == eng and l == adv and (eng, base, q) in m)
                if len(qs) < 6:
                    continue
                b, a = [m[eng, base, q] for q in qs], [m[eng, adv, q] for q in qs]
                diffs = [x - y for x, y in zip(b, a)]  # positive: the advisor was faster
                p = wilcoxon(b, a).pvalue if any(diffs) else 1.0
                res.append({"engine": eng, "advisor": adv, "baseline": base, "queries": len(qs), "p": p,
                            "median_speedup": statistics.median(x / y for x, y in zip(b, a) if y > 0),
                            "total_saving": 1 - sum(a) / sum(b),
                            "advisor_wins": sum(d > 0 for d in diffs), "effect_r": rank_biserial(diffs)})
        res.sort(key=lambda r: r["p"])  # Holm: the k-th smallest p times (tests - k + 1), never decreasing
        run = 0.0
        for i, r in enumerate(res):
            run = max(run, min(1.0, r["p"] * (len(res) - i)))
            r["p_holm"] = run
        out += res
    return out

def self_check():
    rows = []
    for q in range(20):
        for rnd in (1, 2):
            for lay, w in (("orc_advisor", 10 + q), ("orc_default", 12 + q), ("orc_none", 10 + q + (0.5 if q % 2 else -0.5))):
                rows.append({"engine": "spark", "layout": lay, "query": f"q{q}", "round": rnd, "ok": True, "same": True, "wall_s": w})
    rows.append({"engine": "spark", "layout": "orc_default", "query": "q0", "round": 3, "ok": False, "same": False, "wall_s": 999})
    for x in rows:
        x["start_s"], x["cpu_s"] = 5, x["wall_s"] / 2
    q = {x["baseline"]: x for x in tests(rows, "query")}
    assert abs(q["orc_default"]["total_saving"] - 40 / (sum(range(20)) + 20 * 7)) < 1e-9  # 2 s of 7+q s saved per query
    r = {x["baseline"]: x for x in tests(rows)}
    assert r["orc_default"]["advisor_wins"] == 20 and r["orc_default"]["effect_r"] == 1.0 and r["orc_default"]["p_holm"] < 0.001
    assert r["orc_none"]["advisor_wins"] == 10 and abs(r["orc_none"]["effect_r"]) < 1e-9 and r["orc_none"]["p_holm"] > 0.5
    print("self-check passed")

if __name__ == "__main__":
    if len(sys.argv) == 1:
        sys.exit(self_check())
    metric, files = (sys.argv[2], sys.argv[3:]) if sys.argv[1] == "--metric" else ("wall", sys.argv[1:])
    res = tests([json.loads(l) for f in files for l in open(f)], metric)
    print(f"metric: {metric}")
    print(f"{'engine':6} {'advisor':16} {'baseline':16} {'n':>3} {'speedup':>7} {'saved':>6} {'wins':>5} {'r':>6} {'p':>8} {'p_holm':>8}")
    for r in res:
        print(f"{r['engine']:6} {r['advisor']:16} {r['baseline']:16} {r['queries']:3d} {r['median_speedup']:7.3f} {r['total_saving']:6.1%} "
              f"{r['advisor_wins']:5d} {r['effect_r']:6.2f} {r['p']:8.2g} {r['p_holm']:8.2g}")
