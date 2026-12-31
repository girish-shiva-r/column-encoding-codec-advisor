"""python3 clean_runs.py <rounds, e.g. 1,2> <runs dir> <out.jsonl>: the first good run of each round, engine, layout and query (q05 by the AUC rule), for significance.py"""
import glob, json, os, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__)))); from timed_run import good
R, seen = {int(x) for x in sys.argv[1].split(",")}, {}
for f in sorted(glob.glob(sys.argv[2] + "/bigbench_sf30_*.jsonl")):
    for r in map(json.loads, open(f)):
        k = (r["round"], r["engine"], r["layout"], r["query"])
        if r["round"] in R and good(r) and k not in seen: seen[k] = {**r, "same": True}
open(sys.argv[3], "w").writelines(json.dumps(r) + "\n" for r in seen.values()); print(len(seen), "runs")
