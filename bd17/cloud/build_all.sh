#!/usr/bin/env bash
# Unattended: build the 8 layouts at scale factor 1 (trial), then 10, then stop the cluster (HDFS stays). On the master:
#   (nohup setsid bash bd17/cloud/build_all.sh gs://<project-id>-bd17 > ~/build_all.log 2>&1 < /dev/null &)
# Starts after first_checks.sh and the codec check: the build measures disk speed and column costs with nothing else running.
# Logs: ~/build_all.log, ~/build_sf1.log, ~/build_sf10.log. Stopping needs roles/dataproc.editor on the VMs' service account.
set -uo pipefail
B=${1:?gs:// bucket}; HERE=$(cd "$(dirname "$0")" && pwd)
while pgrep -f '[f]irst_checks.sh|[c]ompat_check.py' >/dev/null; do sleep 60; done
for sf in 1 10; do
  echo "== $(date -u +%FT%TZ) build sf$sf"
  bash "$HERE/build_layouts.sh" "$B" "$sf" > ~/build_sf$sf.log 2>&1 || { echo "BUILD SF$sf FAILED: see ~/build_sf$sf.log"; break; }
  tail -n 10 ~/build_sf$sf.log
done
echo "== $(date -u +%FT%TZ) stopping the cluster; HDFS stays, start it with: bash bd17/cloud/cluster.sh start"
gcloud dataproc clusters stop "$(hostname -s | sed 's/-m$//')" --region="${REGION:-us-central1}" --async
