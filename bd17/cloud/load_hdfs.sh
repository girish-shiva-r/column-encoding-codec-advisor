#!/usr/bin/env bash
# Copy one layout from the bucket into HDFS and write a manifest that points at HDFS. Run on the master:
#   bash bd17/cloud/load_hdfs.sh gs://<project-id>-bd17/tpcds_sf10/base
# Gives /bd17/tpcds_sf10/base in HDFS and ~/bd17/tpcds_sf10/base/manifest.json. Safe to run again.
set -euo pipefail
SRC=${1:?gs:// prefix of an uploaded layout}; SRC=${SRC%/}; REL=${SRC#gs://*/}; DST=/bd17/$REL; OUT=~/bd17/$REL
mkdir -p "$OUT"; hdfs dfs -mkdir -p "$DST"
hadoop distcp -update "$SRC" "hdfs://$DST"
gcloud storage cp "$SRC/manifest.json" "$OUT/manifest.json"
python3 - "$OUT/manifest.json" "$SRC" "hdfs://$DST" <<'EOF'
import json, sys
f, src, dst = sys.argv[1:]; m = json.load(open(f))
for t, d in m["tables"].items():
    assert d["path"] == f"{src}/{t}", d["path"]
    d["path"] = f"{dst}/{t}"
json.dump(m, open(f, "w"), indent=1)
EOF
A=$(hadoop fs -count "$SRC" | awk '{print $2, $3}'); B=$(hadoop fs -count "$DST" | awk '{print $2, $3}')
[ "$A" = "$B" ] && echo "ok: $B (files, bytes) in $DST" || { echo "DIFFERS: bucket $A, HDFS $B"; exit 1; }
