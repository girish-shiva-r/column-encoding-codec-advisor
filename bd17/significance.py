"""Is the advisor layout faster than each baseline of the same format? Paired Wilcoxon signed-rank test over queries.
    python3 significance.py <timed_run jsonl files>...          # e.g. timed_runs/tpcds_sf10_spark.jsonl ..._hive.jsonl
    python3 significance.py                                      # self-check
Per engine and query: the median wall time over rounds of runs that worked and gave the same answer. A pair uses the
queries both layouts have. Pairs: <fmt>_advisor against <fmt>_default/_none/_snappy, and the ablation <fmt>_advisor
against <fmt>_stats. Reports the median speedup (baseline / advisor time), queries the advisor won, the two-sided p
value, Holm-corrected within each engine, and the rank-biserial effect size (+1: advisor faster on every query)."""
import json, statistics, sys
from collections import defaultdict
from scipy.stats import rankdata, wilcoxon

def medians(rows):
    t = defaultdict(list)  # (engine, layout, query) -> wall times
    for r in rows:
        if r["ok"] and r["same"]:
            t[r["engine"], r["layout"], r["query"]].append(r["wall_s"])
    return {k: statistics.median(v) for k, v in t.items()}

def rank_biserial(diffs):
    d = [x for x in diffs if x]
    ranks = rankdata([abs(x) for x in d])
    pos = sum(r for r, x in zip(ranks, d) if x > 0)
    return (2 * pos - sum(ranks)) / sum(ranks) if d else 0.0

def tests(rows):
    m, out = medians(rows), []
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
                            "median_speedup": statistics.median(x / y for x, y in zip(b, a)),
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
    r = {x["baseline"]: x for x in tests(rows)}
    assert r["orc_default"]["advisor_wins"] == 20 and r["orc_default"]["effect_r"] == 1.0 and r["orc_default"]["p_holm"] < 0.001
    assert r["orc_none"]["advisor_wins"] == 10 and abs(r["orc_none"]["effect_r"]) < 1e-9 and r["orc_none"]["p_holm"] > 0.5
    print("self-check passed")

if __name__ == "__main__":
    if len(sys.argv) == 1:
        sys.exit(self_check())
    res = tests([json.loads(l) for f in sys.argv[1:] for l in open(f)])
    print(f"{'engine':6} {'advisor':16} {'baseline':16} {'n':>3} {'speedup':>7} {'wins':>5} {'r':>6} {'p':>8} {'p_holm':>8}")
    for r in res:
        print(f"{r['engine']:6} {r['advisor']:16} {r['baseline']:16} {r['queries']:3d} {r['median_speedup']:7.3f} "
              f"{r['advisor_wins']:5d} {r['effect_r']:6.2f} {r['p']:8.2g} {r['p_holm']:8.2g}")
