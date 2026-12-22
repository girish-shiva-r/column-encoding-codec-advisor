#!/usr/bin/env bash
# Pilot on the cluster: the PC's TPC-DS correctness test (all 103 query files) on one uploaded layout, Spark then Hive.
# Hive starts with map joins on, as the plan says; rerun with MAPJOIN=false if queries differ or hang.
# On the master (bash bd17/cloud/cluster.sh ssh), inside tmux so a dropped SSH does not stop it:
#   git clone https://github.com/girish-shiva-r/column-encoding-codec-advisor.git && cd column-encoding-codec-advisor
#   tmux new -s pilot "bash bd17/cloud/pilot.sh gs://<project-id>-bd17/tpcds_sf1/base 2>&1 | tee ~/pilot.log"
# Results go to ~/bd17/<layout>/ and are copied to <prefix>/results/, so they survive deleting the cluster.
set -euo pipefail
SRC=${1:?gs:// prefix of an uploaded layout}; SRC=${SRC%/}; OUT=~/bd17/$(basename "$SRC")
mkdir -p "$OUT"; gcloud storage cp "$SRC/manifest.json" "$OUT/manifest.json"
cd "$(dirname "$0")/.."
echo "== $(date -u +%FT%TZ) versions"; spark-submit --version 2>&1 | grep -m1 "version 3"; hive --version 2>/dev/null | head -1
SF=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["sf"])' "$OUT/manifest.json")
echo "== $(date -u +%FT%TZ) spark"
BD17_CLUSTER=1 spark-submit tpcds_smoke_spark.py "$SF" "$OUT/manifest.json" 2>&1 | grep -vE "WARN|INFO|^\s*$"
echo "== $(date -u +%FT%TZ) hive"
HIVE_CONTAINER= MAPJOIN=${MAPJOIN:-true} python3 tpcds_smoke_hive.py "$OUT/manifest.json"
gcloud storage cp "$OUT"/*.jsonl "$SRC/results/"
echo "== $(date -u +%FT%TZ) done; now: bash bd17/cloud/cluster.sh down (on the laptop)"
