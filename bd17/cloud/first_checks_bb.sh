#!/usr/bin/env bash
# BigBench on a new cluster: kit and scale factor 1 base copy in place, codec check, then all 30 queries on Spark and Hive
# against the kit's expected answers. On the master, detached:
#   nohup setsid bash bd17/cloud/first_checks_bb.sh gs://<project-id>-bd17 > ~/first_checks_bb.log 2>&1 < /dev/null &
# The kit comes from the licence holder's own private bucket, without the data generator.
set -uo pipefail
B=${1:?gs:// bucket}; B=${B%/}; HERE=$(cd "$(dirname "$0")" && pwd); cd "$HERE/.."; export BD17_CLUSTER=1
say() { echo "== $(date -u +%FT%TZ) $*"; }
say "kit"; mkdir -p ~/bd17/bigbench_kit; chmod o+x ~ ~/bd17
gcloud storage rsync -q -r "$B/kit" ~/bd17/bigbench_kit; ls -d ~/bd17/bigbench_kit/data-generator 2> /dev/null && { say "the generator must not be here"; exit 1; }
hdfs dfs -mkdir -p /bd17/bigbench_kit; hdfs dfs -put -f ~/bd17/bigbench_kit/Resources /bd17/bigbench_kit/
bash "$HERE/load_hdfs.sh" "$B/bigbench_sf1/base" 2>&1 | tail -1
[ -x ~/pyarrow17/bin/python ] || bash "$HERE/pyarrow_offline.sh" "$B"
say "codec check"; mkdir -p ~/bd17/advisor; python3 compat_check.py ~/bd17 && gcloud storage cp -q ~/bd17/advisor/compat.json "$B/bigbench_advisor/compat_cluster.json"
gcloud storage cp -q "$B/bigbench_advisor/compat.json" /tmp/compat_pc.json && python3 "$HERE/same_compat.py" /tmp/compat_pc.json ~/bd17/advisor/compat.json
for e in spark hive; do say "$e, scale factor 1"; LAYOUT=bigbench_sf1/base python3 bigbench_smoke.py $e ~/bd17; done
gcloud storage cp -q ~/bd17/bigbench_results/smoke_*.jsonl "$B/bigbench_sf1/base/results/"
say FIRST_CHECKS_BB_ENDED
