#!/usr/bin/env bash
# BigBench, unattended on the master, after first_checks_bb.sh (or its steps), cloud/ssh_workers.sh and cloud/stop_alert.sh:
#   (nohup setsid bash bd17/cloud/run_bb.sh gs://<project-id>-bd17 rehearsal build time > ~/run_bb.log 2>&1 < /dev/null &)
#   rehearsal   scale factor 1: builds all 10 layouts, then timed_run.py on 3 queries, 3 layouts, both engines
#   build       scale factor SF (30): the paper's 6 layouts, our 2, the 2 of the ablation, and the backup in the bucket
#   time        ROUNDS (3) timed rounds of all 10 layouts, shuffled together: round 1 on Spark and Hive, then round 2, ...
# Stops at the first part that fails. Waits before `time` while ~/hold exists. Phone messages: notify.sh.
# Results: ~/bd17/results_bigbench, copied to <bucket>/bigbench_sf<sf>/results every 10 minutes. They never go into the repo.
set -uo pipefail
B=${1:?gs:// bucket}; B=${B%/}; shift; SF=${SF:-30}; ROUNDS=${ROUNDS:-3}
HERE=$(cd "$(dirname "$0")" && pwd); cd "$HERE/.."; export BD17_CLUSTER=1 BENCH=bigbench; OUT=~/bd17/results_bigbench
LAYOUTS=${LAYOUTS:-orc_default,parquet_default,orc_none,parquet_none,orc_snappy,parquet_snappy,orc_advisor,parquet_advisor,orc_stats,parquet_stats}
say() { echo "== $(date -u +%FT%TZ) $*"; bash "$HERE/notify.sh" "$1" "${2:-3}"; }
fail() { save; say "ERROR, the work has stopped: $1. The cluster is still on and costing credit." 5; echo RUN_BB_ENDED; exit 1; }
why() { grep -avE '^\s*$|INFO|^\s+at ' "$1" | tail -1 | cut -c1-150; }
save() { [ -d "$OUT" ] && gcloud storage rsync -q -r "$OUT" "$B/bigbench_sf$SF/results" --exclude='.*/events/.*' > /dev/null 2>&1; gcloud storage cp -q ~/*.log "$B/logs/" > /dev/null 2>&1; true; }
layouts() { # scale factor
  bash cloud/build_layouts.sh "$B" "$1" > ~/build$1.log 2>&1 || fail "building layouts at scale factor $1: $(why ~/build$1.log)"
  bash cloud/build_stats.sh "$B" "$1" > ~/stats$1.log 2>&1 || fail "building the ablation layouts at scale factor $1: $(why ~/stats$1.log)"
}
WATCH=; SAVER=; trap 'kill $WATCH $SAVER 2> /dev/null' EXIT
for part in "$@"; do case $part in
  rehearsal)
    say "Rehearsal started (scale factor 1)"; layouts 1
    for e in spark hive; do
      python3 timed_run.py bigbench $e 1 1 ~/bd17/rehearsal_bigbench --layouts parquet_advisor,orc_advisor,orc_stats --queries q05,q18,q30 || fail "rehearsal of the timed run on $e"
    done
    say "Rehearsal finished" ;;
  build)
    say "Building our layouts at scale factor $SF"; MAX_ROWS=${MAX_ROWS:-7000000} layouts "$SF"; save; say "All 10 layouts are built and backed up" ;;
  time)
    while [ -f ~/hold ]; do sleep 20; done
    mkdir -p "$OUT"; N=$(tr ',' '\n' <<< "$LAYOUTS" | wc -l); say "Timed rounds started: $ROUNDS rounds, $N layouts, $((ROUNDS * N * 60)) runs"
    ( while sleep 600; do save; done ) & SAVER=$!; python3 "$HERE/watch_bb.py" "$OUT" "$SF" "$ROUNDS" "$N" watch & WATCH=$!
    for r in $(seq "$ROUNDS"); do for e in spark hive; do
      echo "== $(date -u +%FT%TZ) round $r $e"; python3 timed_run.py bigbench $e "$SF" "$r" "$OUT" --layouts "$LAYOUTS" || fail "timed run, round $r on $e"
    done; save; say "Round $r of $ROUNDS is finished on both engines" 4; done ;;
  *) fail "unknown part $part" ;;
esac; done
save; say "ALL WORK IS DONE. The cluster is still on and costing credit." 5; echo RUN_BB_ENDED
