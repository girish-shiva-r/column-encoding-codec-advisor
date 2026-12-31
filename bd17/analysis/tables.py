"""All result tables of the report, from the raw run files: tables/*.csv and tables/all.md. Needs scipy; the figures need matplotlib."""
import os, sys; B = os.path.dirname(os.path.dirname(os.path.abspath(__file__))); sys.path[:0] = [B, os.path.dirname(os.path.abspath(__file__))]; os.chdir(os.path.join(B, "../results/bigbench_sf30"))
import json, collections, csv, statistics as st, sys
import significance as sig
L = "orc_default orc_none orc_snappy orc_advisor orc_stats parquet_default parquet_none parquet_snappy parquet_advisor parquet_stats".split()
SIZE = {"BigBench": dict(orc_default=5487482459, orc_none=7134089040, orc_snappy=6645515454, orc_advisor=6937998904, orc_stats=6680552000, parquet_default=14491928165,
                         parquet_none=14811186050, parquet_snappy=9620771537, parquet_advisor=5850821633, parquet_stats=6217281136, parquet_codec_only=7054635463),
        "TPC-DS": dict(orc_default=2580129382, orc_none=3395245421, orc_snappy=3032773903, orc_advisor=3202089864, orc_stats=3067875976, parquet_default=4565628157,
                       parquet_none=4565628157, parquet_snappy=4221383269, parquet_advisor=2945362615, parquet_stats=3069154289)}
FILES = {"BigBench": ["timed_runs/final.jsonl"], "TPC-DS": [f"../tpcds_sf10/timed_runs/tpcds_sf10_{e}.jsonl" for e in ("spark", "hive")]}
md = []
def table(name, head, rows):
    csv.writer(open(f"tables/{name}.csv", "w")).writerows([head, *rows])
    md.append(f"### {name}\n\n| " + " | ".join(head) + " |\n|" + "---|" * len(head) + "\n" + "\n".join("| " + " | ".join(map(str, r)) + " |" for r in rows) + "\n")
def load(b): return [json.loads(l) for f in FILES[b] for l in open(f)]
def totals(b):  # (engine, layout) -> per metric the sum over queries of the median over rounds
    rows, out = load(b), {}
    for m in ("wall", "query", "cpu"):
        for (e, l, q), v in sig.medians(rows, m).items():
            out.setdefault((e, l), collections.Counter())[m] += v
    return out
if __name__ == "__main__":
    for b in FILES:
        rows = load(b); T = totals(b); n = collections.Counter((r["engine"], r["layout"], r["round"]) for r in rows)
        assert len(set(n.values())) == 1, n
        fmt = lambda f: min(SIZE[b][f"{f}_{x}"] for x in ("default", "none", "snappy"))
        table(f"{b} size", ["Layout", "GB", "Against the smallest of the paper's 3"], [[l, f"{s/1e9:.2f}", f"{s/fmt(l.split('_')[0])-1:+.1%}"] for l, s in SIZE[b].items()])
        for e in ("spark", "hive"):
            table(f"{b} time {e}", ["Layout", "Query time, s", "Wall time, s", "CPU time, s"], [[l, *(f"{T[e, l][m]:,.0f}" for m in ("query", "wall", "cpu"))] for l in L if (e, l) in T])
        for m in ("query", "cpu"):
            table(f"{b} significance {m}", ["Engine", "Advisor", "Against", "Queries", "Typical query faster by", "Total saved", "Queries won", "Effect r", "p (Holm)", "Real?"],
                  [[r["engine"], r["advisor"], r["baseline"], r["queries"], f"{r['median_speedup']-1:+.1%}", f"{r['total_saving']:+.1%}", r["advisor_wins"], f"{r['effect_r']:+.2f}",
                    f"{r['p_holm']:.2g}", "yes" if r["p_holm"] < .05 else "no"] for r in sig.tests(rows, m)])
        med = sig.medians(rows, "query"); rep = []
        for e in ("hive", "spark"):  # the paper's comparison: ORC against Parquet under the same configuration
            for c in ("default", "none", "snappy"):
                q = sorted(q for (x, l, q) in med if x == e and l == f"orc_{c}" and (e, f"parquet_{c}", q) in med)
                o, p = [med[e, f"orc_{c}", x] for x in q], [med[e, f"parquet_{c}", x] for x in q]
                pv = sig.wilcoxon(o, p).pvalue
                rep.append([e, c, f"{sum(o):,.0f}", f"{sum(p):,.0f}", f"{1-sum(o)/sum(p):+.1%}", sum(a < z for a, z in zip(o, p)), len(q), f"{pv:.2g}"])
        table(f"{b} ORC against Parquet", ["Engine", "Configuration", "ORC, s", "Parquet, s", "ORC saves", "Queries ORC won", "Queries", "p"], rep)
        rep = []
        for e in ("hive", "spark"):  # effect of compression
            for f, c in (("orc", "default"), ("orc", "snappy"), ("parquet", "snappy")):
                q = sorted(q for (x, l, q) in med if x == e and l == f"{f}_{c}" and (e, f"{f}_none", q) in med)
                o, p = [med[e, f"{f}_{c}", x] for x in q], [med[e, f"{f}_none", x] for x in q]
                rep.append([e, f, c, f"{1-sum(o)/sum(p):+.1%}", sum(a < z for a, z in zip(o, p)), len(q), f"{sig.wilcoxon(o, p).pvalue:.2g}"])
        table(f"{b} codec against none", ["Engine", "Format", "Codec setting", "Time saved against none", "Queries faster", "Queries", "p"], rep)
    open("tables/all.md", "w").write("\n".join(md)); print("\n".join(md))
