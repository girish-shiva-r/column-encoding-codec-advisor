import os, sys; B = os.path.dirname(os.path.dirname(os.path.abspath(__file__))); sys.path[:0] = [B, os.path.dirname(os.path.abspath(__file__))]; os.chdir(os.path.join(B, "../results/bigbench_sf30"))
import json, statistics as st, sys
import significance as sig
import tables as T
G = {"SQL only": "q06 q07 q09 q11 q12 q13 q14 q15 q16 q17 q21 q22 q23 q24".split(), "SQL + Python": "q01 q02 q03 q04 q08 q29 q30".split(),
     "SQL + text (OpenNLP)": "q10 q18 q19 q27".split(), "SQL + machine learning": "q05 q20 q25 q26 q28".split()}
assert sum(map(len, G.values())) == 30
m = sig.medians(T.load("BigBench"), "query"); rows = []
for e in ("hive", "spark"):
    for g, qs in G.items():
        s = lambda l: sum(m[e, l, q] for q in qs)
        rows.append([e, g, len(qs)] + [f"{1-s('orc_'+c)/s('parquet_'+c):+.1%}" for c in ("default", "none", "snappy")] + [f"{1-s('orc_snappy')/s('orc_none'):+.1%}", f"{1-s('parquet_snappy')/s('parquet_none'):+.1%}", f"{1-s('orc_advisor')/s('orc_default'):+.1%}", f"{1-s('parquet_advisor')/s('parquet_snappy'):+.1%}"])
T.table("BigBench by query type", ["Engine", "Type", "Queries", "ORC saves against Parquet, default", "none", "Snappy", "Snappy saves on ORC", "Snappy saves on Parquet", "ORC advisor against default", "Parquet advisor against Snappy"], rows)
print(T.md[-1]); open("tables/by_type.md", "w").write(T.md[-1])
