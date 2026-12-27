#!/usr/bin/env bash
# BigBench, unattended on the master, after first_checks_bb.sh (or its steps) and cloud/ssh_workers.sh. One part per call:
#   bash bd17/cloud/run_bb.sh gs://<project-id>-bd17 rehearsal   # scale factor 1: whole build, then timed_run.py on 3 queries, 2 layouts, 2 engines
#   bash bd17/cloud/run_bb.sh gs://<project-id>-bd17 build       # scale factor 30: 8 layouts and the backup
#   bash bd17/cloud/run_bb.sh gs://<project-id>-bd17 time [30] [3]   # timed rounds: round 1 on Spark and Hive, then round 2, ...
# Detached: nohup setsid bash ... > ~/<part>.log 2>&1 < /dev/null &    Each part ends with <PART>_ENDED ok, or FAILED and the reason.
# Results: ~/bd17/results_bigbench, copied to <bucket>/bigbench_sf<sf>/results every 10 minutes. They never go into the repo.
set -uo pipefail
B=${1:?gs:// bucket}; B=${B%/}; PART=${2:?rehearsal, build or time}; SF=${3:-30}; ROUNDS=${4:-3}
HERE=$(cd "$(dirname "$0")" && pwd); cd "$HERE/.."; export BD17_CLUSTER=1 BENCH=bigbench; OUT=~/bd17/results_bigbench
end() { echo "== $(date -u +%FT%TZ) ${PART^^}_ENDED $*"; exit; }
case $PART in
  rehearsal)
    bash cloud/build_layouts.sh "$B" 1 > ~/build1.log 2>&1 || end "FAILED: $(tail -1 ~/build1.log)"
    grep -E '^[a-z_]+: |DISK|BUILD_ENDED' ~/build1.log
    for e in spark hive; do python3 timed_run.py bigbench $e 1 1 ~/bd17/rehearsal_bigbench --layouts parquet_advisor,orc_advisor --queries q05,q18,q30 || end "FAILED: timed_run $e"; done
    end ok ;;
  build)
    MAX_ROWS=${MAX_ROWS:-7000000} bash cloud/build_layouts.sh "$B" "$SF" > ~/build$SF.log 2>&1 || end "FAILED: $(tail -1 ~/build$SF.log)"
    end ok ;;
  time)
    mkdir -p "$OUT"; save() { gcloud storage rsync -q -r "$OUT" "$B/bigbench_sf$SF/results" --exclude='.*/events/.*' > /dev/null 2>&1; }
    ( while sleep 600; do save; done ) & SAVER=$!; trap 'kill $SAVER' EXIT
    for r in $(seq "$ROUNDS"); do for e in spark hive; do
      echo "== $(date -u +%FT%TZ) round $r $e"; python3 timed_run.py bigbench $e "$SF" "$r" "$OUT" || { save; end "FAILED: timed_run round $r $e"; }
    done; done
    save; end ok ;;
  *) end "FAILED: unknown part $PART" ;;
esac
