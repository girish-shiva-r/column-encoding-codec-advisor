"""Progress of the timed rounds, for the phone and the progress page:
    python3 watch_bb.py <results dir> <sf> <rounds> <number of layouts> once    # prints the status as JSON
    python3 watch_bb.py <results dir> <sf> <rounds> <number of layouts> watch   # messages through notify.sh, once a minute
Messages: every finished layout, every query that failed or gave a different answer twice, and no new run for 45 minutes.
Counts and times of day only: BigBench results stay out of messages and the repo."""
import collections, datetime as dt, glob, json, os, subprocess, sys, time
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
from timed_run import good as right

out, sf, rounds, layouts, mode = os.path.expanduser(sys.argv[1]), sys.argv[2], int(sys.argv[3]), int(sys.argv[4]), sys.argv[5]
IST = dt.timezone(dt.timedelta(hours=5, minutes=30)); TOTAL = rounds * layouts * 30 * 2
when = lambda t: dt.datetime.fromtimestamp(t, IST).strftime("%d %b %H:%M IST")

def status():
    rows = [json.loads(l) for f in sorted(glob.glob(f"{out}/bigbench_sf{sf}_*.jsonl")) for l in open(f) if l.endswith("\n")]
    key = lambda r: (r["round"], r["engine"], r["layout"], r["query"])
    good = {key(r) for r in rows if right(r)}
    bad = sorted({key(r) for r in rows if r["attempt"] == 2 and not right(r)} - good)
    ended = good | set(bad); group = collections.Counter(k[:3] for k in ended)
    s = {"total": TOTAL, "finished": len(ended), "failed_twice": [list(b) for b in bad], "retried": sum(r["attempt"] == 2 for r in rows),
         "layouts_done": sorted(list(k) for k, n in group.items() if n == 30)}
    if len(rows) > 1:
        rows.sort(key=lambda r: r["ts"]); first, last = rows[0], rows[-1]
        s["last"] = last["ts"]; s["now"] = [last["round"], last["engine"], last["layout"]]
        s["eta"] = last["ts"] + (last["ts"] - first["ts"]) / max(1, len(ended) - 1) * (TOTAL - len(ended))
    return s

def tell(text, priority=3):
    print(text, flush=True); subprocess.run(["bash", os.path.join(os.path.dirname(os.path.abspath(__file__)), "notify.sh"), text, str(priority)])

if mode == "once":
    print(json.dumps(status())); sys.exit()
old, quiet, begun = status(), False, time.time()
while True:
    time.sleep(60); s = status()
    for g in s["layouts_done"]:
        if g not in old["layouts_done"]:
            tell(f"Round {g[0]}, {g[1]}: {g[2]} done. {s['finished']} of {TOTAL} runs. Expected end {when(s['eta'])}.")
    for b in s["failed_twice"]:
        if b not in old["failed_twice"]:
            tell(f"PROBLEM: {b[3]} failed or differed twice (round {b[0]}, {b[1]}, {b[2]}). The run goes on.", 4)
    late = time.time() - max(begun, s.get("last", 0)) > 2700
    if late and not quiet:
        tell("PROBLEM: no query has finished for 45 minutes.", 5)
    old, quiet = s, late
