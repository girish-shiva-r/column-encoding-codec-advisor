"""Hours one full round would take, from a timed sample (timed_run.py jsonl files):
    python3 sample_hours.py <tpcds_sf10_spark.jsonl> <tpcds_sf10_hive.jsonl>
Mean time per successful query run, times 101 queries (q72 skipped) and 8 or 4 layouts. Leaves out each layout's
setup (table creation, Hive statistics) and Hive restarts, so the real round takes longer."""
import json, statistics, sys

out = []
for path in sys.argv[1:]:
    runs = [json.loads(line) for line in open(path)]
    ok = [r["wall_s"] for r in runs if r["ok"]]
    if not runs:
        continue
    eng = runs[0]["engine"]
    if not ok:
        out.append(f"{eng}: no successful run")
        continue
    m = statistics.mean(ok)
    out.append(f"{eng} {m:.0f}s/query, {len(ok)}/{len(runs)} ok: round of 8 layouts ~{m * 101 * 8 / 3600:.1f}h, 4 layouts ~{m * 101 * 4 / 3600:.1f}h")
print("; ".join(out) or "no sample results")
