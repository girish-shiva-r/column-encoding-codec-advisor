"""Encoding test: the advisor's plan without its encoding choice, for the layout parquet_codec_only.
    python3 codec_only_plan.py <costs.json> <reads.json> <out plan.json> <disk MB/s>
    python3 codec_only_plan.py                                  # self-check
Every column keeps the usual encoding (dictionary; plain where the profile found that no dictionary fits) and gets the codec
advise.py would choose among those options, with the same measured costs and workload. advise.py writes the files."""
import json, sys
from advise import plan

def usual(costs):
    out = {"tables": {}}
    for t, d in costs["tables"].items():
        cols = {}
        for c, o in d["columns"].items():
            enc = "dictionary" if any(k.endswith("/dictionary") for k in o["parquet"]) else "plain"
            cols[c] = {**o, "parquet": {k: v for k, v in o["parquet"].items() if k.endswith("/" + enc)}}
        out["tables"][t] = {**d, "columns": cols}
    return out

if __name__ == "__main__":
    if len(sys.argv) == 1:
        c = {"tables": {"t": {"rows_per_group": 10, "columns": {
            "a": {"parquet": {"none/dictionary": [9e6, .01], "gzip/dictionary": [5e6, .01], "none/delta": [1e6, .01]}, "orc": {"none/default": [1, 1]}},
            "b": {"parquet": {"none/plain": [9e6, .01], "snappy/plain": [8e6, .01], "none/delta": [1e6, .01]}, "orc": {"none/default": [1, 1]}}}}}}
        assert plan(c, {"t.a": 1})["parquet"]["t"]["columns"] == {"a": "none/delta", "b": "none/delta"}
        assert plan(usual(c), {"t.a": 1})["parquet"]["t"]["columns"] == {"a": "gzip/dictionary", "b": "snappy/plain"}
        sys.exit(print("self-check ok"))
    costs, reads = json.load(open(sys.argv[1])), json.load(open(sys.argv[2]))["reads"]
    p, full = plan(usual(costs), reads, float(sys.argv[4])), plan(costs, reads, float(sys.argv[4]))
    json.dump(p, open(sys.argv[3], "w"), indent=1)
    cols = [(t, c) for t in p["parquet"] for c in p["parquet"][t]["columns"]]
    same = sum(p["parquet"][t]["columns"][c] == full["parquet"][t]["columns"][c] for t, c in cols)
    print(f"{len(cols)} columns, {len(cols) - same} differ from the advisor")
