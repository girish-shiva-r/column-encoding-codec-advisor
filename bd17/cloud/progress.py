"""Every 30 minutes from cron on the PC: write PROGRESS.md on branch bigbench-progress and push it; phone message if the cluster is not running.
Progress only: no BigBench times, sizes or answers (public repo)."""
import datetime as dt, json, os, re, subprocess
H = os.path.expanduser("~"); T = f"{H}/bd17-env/tools"; W = f"{H}/bd17-env/work/bigbench-progress"
IST = dt.timezone(dt.timedelta(hours=5, minutes=30)); now = dt.datetime.now(IST)
def run(*c, **k): return subprocess.run(c, capture_output=True, text=True, **k)
def ist(t): return dt.datetime.fromtimestamp(t, IST).strftime("%d %b, %H:%M")
g = run(f"{H}/google-cloud-sdk/bin/gcloud", "dataproc", "clusters", "list", "--region=us-central1", "--format=value(clusterName,status.state)", timeout=120)
state = (g.stdout.split() or ["", "NOT FOUND"])[-1] if g.returncode == 0 else "unknown (the PC could not ask Google)"
flag = f"{T}/cluster_state"; old = open(flag).read() if os.path.exists(flag) else "RUNNING"
if state != old and not state.startswith("unknown"):
    if state != "RUNNING":
        run("curl", "-s", "-m", "20", "-H", "Title: BigBench cluster", "-H", "Priority: 5", "-d", f"The cluster is not running. Google says: {state}", "https://ntfy.sh/" + open(f"{T}/ntfy_topic").read().strip())
    open(flag, "w").write(state)
steps, s = [], None
if state == "RUNNING":
    o = run(f"{T}/m.sh", "cat ~/run_bb.log | grep -a '^==' ; echo @@; [ -d ~/bd17/results_bigbench ] && python3 ~/bd17_code/bd17/cloud/watch_bb.py ~/bd17/results_bigbench 30 3 10 once", timeout=150).stdout
    a, _, b = o.partition("@@")
    for l in a.splitlines():
        m = re.match(r"== (\S+Z) (.*)", l)
        if m: steps.append((dt.datetime.fromisoformat(m[1].replace("Z", "+00:00")).timestamp(), m[2]))
    j = [l for l in b.splitlines() if l.startswith("{")]
    s = json.loads(j[0]) if j else None
    json.dump([steps, s], open(f"{T}/last_progress.json", "w"))
elif os.path.exists(f"{T}/last_progress.json"):
    steps, s = json.load(open(f"{T}/last_progress.json"))
md = ["# BigBench progress", "", f"Updated {now:%d %b %Y, %H:%M} IST. Written automatically about every 30 minutes while the PC is on.", "",
      f"**Cluster:** {state.lower()}", ""]
if s:
    md += [f"**Timed runs:** {s['finished']} of {s['total']} ({s['finished'] / s['total']:.0%})"]
    if s.get("now"): md += ["", f"**Last finished:** round {s['now'][0]}, {s['now'][1]}, `{s['now'][2]}`, at {ist(s['last'])} IST"]
    if s.get("eta") and s["finished"] < s["total"]: md += ["", f"**Expected end:** {ist(s['eta'])} IST (estimate from the speed so far)"]
    md += ["", "## Layouts finished", "", "| Round | Engine | Layouts (30 queries each) |", "| --- | --- | --- |"]
    for r in (1, 2, 3):
        for e in ("spark", "hive"):
            d = [f"`{x[2]}`" for x in s["layouts_done"] if x[0] == r and x[1] == e]; md.append(f"| {r} | {e} | {len(d)} of 10{': ' if d else ''}{', '.join(d)} |")
    md += ["", "## Problems", "", f"Queries that needed a second try: {s['retried']}.", ""]
    md += [f"- Round {b[0]}, {b[1]}, `{b[2]}`: {b[3]} failed or gave a different answer twice" for b in s["failed_twice"]] or ["No query has failed twice."]
else:
    md += ["**Timed runs:** not started"]
md += ["", "## Steps", ""] + ([f"- {ist(t)}: {x}" for t, x in steps] or ["- Checking all 30 queries on Spark and Hive"])
md += ["", "## What is being run", "", "BigBench at scale factor 30, all 30 queries, on Hive and Spark, 3 rounds, 10 layouts: the paper's 6 (replication), our 2 (advisor) "
       "and 2 built from statistics only, without the workload (ablation). A paired Wilcoxon signed-rank test per query follows at the end.", "",
       "Times, sizes and answers are left out here because of the benchmark's licence. Our workloads are derived from TPC-DS and TPCx-BB. The results are not comparable to published TPC Benchmark Results, "
       "as they do not follow the full TPC specifications.", ""]
open(f"{W}/PROGRESS.md", "w").write("\n".join(md))
n, m = run("git", "log", "-1", "--format=%an%n%ae", "main", cwd=W).stdout.split("\n")[:2]
env = {**os.environ, "GIT_AUTHOR_NAME": n, "GIT_COMMITTER_NAME": n, "GIT_AUTHOR_EMAIL": m, "GIT_COMMITTER_EMAIL": m}
run("git", "add", "PROGRESS.md", cwd=W)
c = run("git", "commit", "-q", "-m", f"Progress {now:%d %b %H:%M} IST\n\nCo-Authored-By: Claude Opus 5.6 <noreply@anthropic.com>\nClaude-Session: https://claude.ai/code/session_01Mo6h68bKCfrsRNw42MjV6R", cwd=W, env=env)
p = run("git", "push", "origin", "HEAD:refs/heads/bigbench-progress", cwd=W, timeout=120)
print(now.strftime("%F %T"), state, "commit", c.returncode, "push", p.returncode, p.stderr.strip()[-200:])
