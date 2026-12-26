#!/usr/bin/env bash
# Copy one layout (or the Parquet base copy) to the bucket, with a manifest whose paths point at the bucket.
# Run on the machine that has the files, from the repo root:
#   bash bd17/cloud/upload_layout.sh ~/bd17-env/data/tpcds_sf1_hive/manifest.json gs://<project-id>-bd17/tpcds_sf1/base
# TPC-DS only: BigBench data never leaves the licence holder's machines unless the licence allows it.
set -euo pipefail
MAN=${1:?manifest.json of a layout}; DST=${2:?gs:// prefix}; DST=${DST%/}
TMP=$(mktemp); trap 'rm -f "$TMP"' EXIT  # own file, so two uploads can run at once
# tables only: no results, manifests or Spark's hidden .crc files
gcloud storage rsync -r "$(dirname "$MAN")" "$DST" --exclude='(^|.*/)\.|.*\.(jsonl|json|log)$'
python3 - "$MAN" "$DST" > "$TMP" <<'EOF'
import json, sys
m = json.load(open(sys.argv[1]))
for t, d in m["tables"].items():
    d["path"] = f"{sys.argv[2]}/{t}"  # every layout keeps table t in <layout dir>/t
print(json.dumps(m, indent=1))
EOF
gcloud storage cp "$TMP" "$DST/manifest.json"
echo "$(python3 -c 'import json,sys; print(len(json.load(open(sys.argv[1]))["tables"]))' "$MAN") tables -> $DST"
gcloud storage du -s "$DST"
