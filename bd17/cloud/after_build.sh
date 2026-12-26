#!/usr/bin/env bash
# Overnight, after build_all.sh: keeps the cluster on, times a sample of SF10 queries on all 8 layouts (1 round, Spark
# then Hive), sends the hours a full round would take for 8 and for 4 layouts, then stops the cluster. On the master:
#   (NTFY_TOPIC=<topic> nohup setsid bash bd17/cloud/after_build.sh gs://<project-id>-bd17 > ~/after_build.log 2>&1 < /dev/null &)
# Needs cloud/ssh_workers.sh done for this cluster. If build_all.sh ended with a failure, does nothing (it stops the cluster).
set -uo pipefail
B=${1:?gs:// bucket}; B=${B%/}; HERE=$(cd "$(dirname "$0")" && pwd); N=${NTFY_TOPIC:-}; Q=${QUERIES:-q3,q7,q19,q42,q64,q93}
O=~/bd17/timed_sample
say() { echo "== $(date -u +%FT%TZ) $*"; [ -z "$N" ] || curl -s -m 20 -d "BD-17: $*" "https://ntfy.sh/$N" > /dev/null; true; }
until grep -q 'Stopping the cluster in' ~/build_all.log 2> /dev/null; do sleep 60; done
grep -q 'All builds and checks done' ~/build_all.log || exit 0
touch ~/keep_running  # build_all.sh looks for it during its 10 minutes before stopping
for e in spark hive; do
  say "timed sample on $e: queries $Q, 8 layouts"
  (cd "$HERE/.." && BD17_CLUSTER=1 python3 timed_run.py tpcds "$e" 10 1 "$O" --queries "$Q") > ~/sample_$e.log 2>&1
  say "timed sample $e ended: $(tail -1 ~/sample_$e.log | cut -c1-150)"
done
gcloud storage cp -q "$O"/*.jsonl ~/sample_*.log "$B/tpcds_sf10/timed_sample/" 2> /dev/null
say "estimate: $(python3 "$HERE/sample_hours.py" "$O"/*.jsonl)"
rm -f ~/keep_running
say "timed sample done. Stopping the cluster in ${GRACE:-10} min unless ~/keep_running exists (HDFS kept)"
for _ in $(seq "${GRACE:-10}"); do sleep 60; [ -f ~/keep_running ] && { say "kept running, not stopping"; exit; }; done
say "stopping the cluster now"; gcloud dataproc clusters stop "$(hostname -s | sed 's/-m$//')" --region="${REGION:-us-central1}" --async
