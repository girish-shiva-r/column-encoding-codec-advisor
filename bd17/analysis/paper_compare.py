"""Base paper (Tables 9-16, group totals, checked against its own percentages) beside our BigBench runs, with one formula for both. Writes tables/replication.md"""
import os, sys; B = os.path.dirname(os.path.dirname(os.path.abspath(__file__))); sys.path[:0] = [B, os.path.dirname(os.path.abspath(__file__))]; os.chdir(os.path.join(B, "../results/bigbench_sf30"))
import sys
import tables as T, significance as sig
G = {"SQL only": "q06 q07 q09 q11 q12 q13 q14 q15 q16 q17 q21 q22 q23 q24".split(), "SQL + Python": "q01 q02 q03 q04 q08 q29 q30".split(),
     "SQL + text analysis": "q10 q18 q19 q27".split(), "SQL + machine learning": "q05 q20 q25 q26 q28".split()}
C = ("default", "none", "snappy")
# (ORC, Parquet) for default, none, Snappy; Hive in minutes, Spark in seconds
P = {"hive": {"SQL only": (312, 366, 332, 367, 320, 347), "SQL + Python": (743, 811, 755, 811, 746, 786), "SQL + text analysis": (97, 73, 81, 77, 92, 94), "SQL + machine learning": (276, 300, 286, 301, 279, 294)},
     "spark": {"SQL only": (3662, 3369, 4412, 3463, 4349, 3282), "SQL + Python": (32762, 45592, 39522, 38669, 39471, 39474), "SQL + text analysis": (5366, 3615, 5388, 4811, 5581, 6477), "SQL + machine learning": (1998, 3165, 3201, 3252, 3187, 3039)}}
for e in P: P[e]["All 30"] = tuple(map(sum, zip(*P[e].values())))
G["All 30"] = sum(G.values(), []); assert len(set(G["All 30"])) == 30
out = []
def tab(title, rows, head):
    out.append(f"### {title}\n\n| " + " | ".join(head) + " |\n|" + "---|" * len(head) + "\n" + "\n".join("| " + " | ".join(r) + " |" for r in rows) + "\n")
f = lambda new, old: f"{1-new/old:+.1%}"
for metric in ("query", "wall"):
    m = sig.medians(T.load("BigBench"), metric); a, b = [], []
    for e in P:
        for g, qs in G.items():
            s = {l: sum(m[e, l, q] for q in qs) for l in T.L[:3] + T.L[5:8]}; p = P[e][g]
            a.append([e, g] + [x for i, c in enumerate(C) for x in (f(p[2*i], p[2*i+1]), f(s["orc_"+c], s["parquet_"+c]))])
            b.append([e, g, f(p[0], p[2]), f(s["orc_default"], s["orc_none"]), f(p[4], p[2]), f(s["orc_snappy"], s["orc_none"]), f(p[5], p[3]), f(s["parquet_snappy"], s["parquet_none"])])
    tab(f"Time ORC saves against Parquet ({metric} time)", a, ["Engine", "Query type"] + [f"{c}, {w}" for c in C for w in ("paper", "ours")])
    tab(f"Time a codec saves against no codec ({metric} time)", b, ["Engine", "Query type"] + [f"{c}, {w}" for c in ("ORC zlib", "ORC Snappy", "Parquet Snappy") for w in ("paper", "ours")])
print("\n".join(out)); open("tables/replication.md", "w").write("\n".join(out))
