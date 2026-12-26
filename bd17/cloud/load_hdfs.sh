#!/usr/bin/env bash
# Copy one layout from the bucket into HDFS and write a manifest that points at HDFS. Run on the master:
#   bash bd17/cloud/load_hdfs.sh gs://<project-id>-bd17/tpcds_sf10/base
# Gives /bd17/tpcds_sf10/base in HDFS and ~/bd17/tpcds_sf10/base/manifest.json. Safe to run again.
set -euo pipefail
SRC=${1:?gs:// prefix of an uploaded layout}; SRC=${SRC%/}; REL=${SRC#gs://*/}; DST=/bd17/$REL; OUT=~/bd17/$REL
mkdir -p "$OUT"; hdfs dfs -mkdir -p "$DST"
hadoop distcp -update "$SRC" "hdfs://$DST"
A=$(hadoop fs -count "$SRC" | awk '{print $2, $3}'); B=$(hadoop fs -count "$DST" | awk '{print $2, $3}')
[ "$A" = "$B" ] || { echo "DIFFERS: bucket $A, HDFS $B"; exit 1; }
# last, so a manifest means the layout is complete
gcloud storage cp "$SRC/manifest.json" "$OUT/manifest.tmp"; python3 "$(dirname "$0")/repath.py" "$OUT/manifest.tmp" "hdfs://$DST" "$OUT/manifest.json"; rm "$OUT/manifest.tmp"
echo "ok: $B (files, bytes) in $DST"
