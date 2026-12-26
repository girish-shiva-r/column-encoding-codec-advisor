#!/usr/bin/env bash
# First session on a new cluster: the codec check, then TPC-DS correctness at scale factor 1. On the master, detached:
#   nohup setsid bash bd17/cloud/first_checks.sh gs://<project-id>-bd17 > ~/first_checks.log 2>&1 < /dev/null &
# Codec check: ~/bd17/advisor/compat.json, copied to <bucket>/tpcds_advisor/compat_cluster.json (compare with the PC's compat.json)
# Correctness: pilot.sh on <bucket>/tpcds_sf1/base, results in <bucket>/tpcds_sf1/base/results/
set -uo pipefail
B=${1:?gs:// bucket}; B=${B%/}; HERE=$(cd "$(dirname "$0")" && pwd)
PY=~/pyarrow17/bin/python  # the PC's PyArrow version, as in build_layouts.sh
[ -x "$PY" ] && "$PY" -c 'import pyarrow' || { python3 -m venv ~/pyarrow17; "$PY" -m pip -q install pyarrow==17.0.0 'numpy<2'; }
echo "== $(date -u +%FT%TZ) codec check"
if (cd "$HERE/.." && BD17_CLUSTER=1 python3 compat_check.py ~/bd17); then
  gcloud storage cp ~/bd17/advisor/compat.json "$B/tpcds_advisor/compat_cluster.json"
else echo "CODEC CHECK FAILED"; fi  # the pilot does not depend on it
echo "== $(date -u +%FT%TZ) pilot"
bash "$HERE/pilot.sh" "$B/tpcds_sf1/base"
echo "== $(date -u +%FT%TZ) FIRST_CHECKS_ENDED"
