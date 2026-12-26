#!/usr/bin/env bash
# Unattended: build the 8 layouts at scale factor 1 (trial), then 10, check the answers of the 2 advisor layouts at 10 on
# both engines, then stop the cluster (HDFS stays). On the master:
#   (NTFY_TOPIC=<topic> nohup setsid bash bd17/cloud/build_all.sh gs://<project-id>-bd17 > ~/build_all.log 2>&1 < /dev/null &)
# Starts after first_checks.sh and the codec check: the build measures disk speed and column costs with nothing else running.
# Builds only if every option the PC's codec check allows also works on the cluster: advise.py plans from the PC's list.
# Phone alerts at each step via the ntfy app, if NTFY_TOPIC is set (keep the topic out of the repo: anyone with it can read).
# At the end or on a failure, every log goes to <bucket>/logs/, then it waits GRACE minutes (10) before stopping. Stopping needs roles/dataproc.editor on the VMs' service account.
set -uo pipefail
B=${1:?gs:// bucket}; B=${B%/}; HERE=$(cd "$(dirname "$0")" && pwd); N=${NTFY_TOPIC:-}
say() { echo "== $(date -u +%FT%TZ) $*"; [ -z "$N" ] || curl -s -m 20 -d "BD-17: $*" "https://ntfy.sh/$N" > /dev/null; true; }
end() {  # stop, never delete: HDFS, layouts and these logs stay; a person can keep it running with: touch ~/keep_running
  gcloud storage cp -q ~/first_checks.log ~/compat.log ~/build_all.log ~/build_sf*.log ~/check_*.log "$B/logs/" 2> /dev/null
  say "$1. Logs: $B/logs/. Stopping the cluster in ${GRACE:-10} min unless ~/keep_running exists (HDFS kept)"
  for _ in $(seq "${GRACE:-10}"); do sleep 60; [ -f ~/keep_running ] && { say "kept running, not stopping"; exit; }; done
  say "stopping the cluster now"; gcloud dataproc clusters stop "$(hostname -s | sed 's/-m$//')" --region="${REGION:-us-central1}" --async; exit
}
while pgrep -f '[f]irst_checks.sh|[c]ompat_check.py' > /dev/null; do sleep 60; done
say "checks ended. $(grep -ho '^spark: .*' ~/first_checks.log | tail -1). $(grep -ho '^hive: .*' ~/first_checks.log | tail -1)"
gcloud storage cp -q "$B/tpcds_advisor/compat.json" "$B/tpcds_advisor/compat_cluster.json" /tmp/ || end "Codec check result missing, no build"
python3 "$HERE/same_compat.py" /tmp/compat.json /tmp/compat_cluster.json || end "Codec check: an option the PC allows fails on the cluster, no build"
say "codec check: every PC option works on the cluster; building"
for sf in 1 10; do
  if bash "$HERE/build_layouts.sh" "$B" "$sf" > ~/build_sf$sf.log 2>&1; then say "SF$sf: 8 layouts built and backed up"
  else end "SF$sf build FAILED: $(grep -v '^\s*$' ~/build_sf$sf.log | tail -1 | cut -c1-200)"; fi
done
# answers on both engines for the 2 new layouts only: the other 6 come from the standard writers the PC checked
for l in orc_advisor parquet_advisor; do
  M=~/bd17/tpcds_sf10/$l/manifest.json; say "SF10 $l: checking answers on Spark, then Hive"
  (cd "$HERE/.." && BD17_CLUSTER=1 spark-submit tpcds_smoke_spark.py 10 "$M" > ~/check_$l.log 2>&1 \
     && HIVE_CONTAINER= MAPJOIN=true python3 tpcds_smoke_hive.py "$M" >> ~/check_$l.log 2>&1)
  gcloud storage cp -q "$(dirname "$M")"/smoke_*.jsonl "$B/tpcds_sf10/$l/results/" 2> /dev/null
  say "SF10 $l answers. $(grep -ho '^spark: .*' ~/check_$l.log | tail -1). $(grep -ho '^hive: .*' ~/check_$l.log | tail -1)"
done
end "All builds and checks done"
