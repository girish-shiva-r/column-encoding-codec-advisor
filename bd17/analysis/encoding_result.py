"""Encoding test: parquet_advisor against the same codecs with the usual encodings (parquet_codec_only), BigBench SF30 on Spark, 3 rounds."""
import os, sys; B = os.path.dirname(os.path.dirname(os.path.abspath(__file__))); sys.path[:0] = [B, os.path.dirname(os.path.abspath(__file__))]; os.chdir(os.path.join(B, "../results/bigbench_sf30"))
import sys, json, collections, statistics as st
import significance as sig, tables as T
rows = [json.loads(l) for l in open("encoding_test/bigbench_sf30_spark.jsonl")]
print(len(rows), collections.Counter((r["layout"], r["round"]) for r in rows)); print(collections.Counter(str(r.get("status", r.get("ok"))) for r in rows))
assert len({(r["layout"], r["round"], r["query"]) for r in rows}) == 180
out = []
for m in ("query", "wall", "cpu"):
    md = sig.medians(rows, m); q = sorted(x for (e, l, x) in md if l == "parquet_advisor"); assert len(q) == 30
    a, c = [md["spark", "parquet_advisor", x] for x in q], [md["spark", "parquet_codec_only", x] for x in q]
    per = []
    for rd in (1, 2, 3):
        d = sig.medians([r for r in rows if r["round"] == rd], m); per.append(f"{1-sum(d['spark','parquet_advisor',x] for x in q)/sum(d['spark','parquet_codec_only',x] for x in q):+.1%}")
    out.append([m, f"{sum(a):,.0f}", f"{sum(c):,.0f}", f"{1-sum(a)/sum(c):+.1%}", f"{st.median(y/x for x, y in zip(a, c))-1:+.1%}", f"{sum(x < y for x, y in zip(a, c))} of 30", f"{sig.wilcoxon(a, c).pvalue:.2g}", " / ".join(per)])
T.table("BigBench encoding test", ["Metric", "Advisor, s", "Codec only, s", "Total saved", "Typical query faster by", "Queries won", "p", "Total saved, rounds 1/2/3"], out)
print(T.md[-1]); open("tables/encoding.md", "w").write(T.md[-1])
