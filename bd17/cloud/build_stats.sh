#!/usr/bin/env bash
# Ablation layouts orc_stats and parquet_stats: the advisor's plan without the workload. Every column counts as read
# by one query, so the choice uses only the measured sizes and decode times. Run on the master after build_layouts.sh
# for the same scale factor (it needs its costs.json, disk.txt and parquet_none):
#   bash bd17/cloud/build_stats.sh gs://<project-id>-bd17 10      (BigBench: BENCH=bigbench bash ...)
set -euo pipefail
B=${1:?gs:// bucket}; B=${B%/}; SF=${2:?scale factor}; N=${BENCH:-tpcds}_sf$SF
W=~/bd17/$N; H=hdfs:///bd17/$N; L=~/bd17_local/$N; HERE=$(cd "$(dirname "$0")" && pwd); S=$HERE/..; PY=~/pyarrow17/bin/python
say() { echo "== $(date -u +%FT%TZ) $*"; }
MBPS=$(awk '/^DISK_MBPS/ {print $2}' "$W/disk.txt"); : "${MBPS:?no disk speed}"
python3 -c 'import json, sys; c = json.load(open(sys.argv[1]))["tables"]
json.dump({"reads": {f"{t}.{k}": 1 for t, d in c.items() for k in d["columns"]}}, open(sys.argv[2], "w"))' "$W/costs.json" "$W/reads_stats.json"
python3 "$S/advise.py" plan "$W/costs.json" "$W/reads_stats.json" "$W/plan_stats.json" "$MBPS"
if [ ! -f "$W/orc_stats/manifest.json" ]; then
  say orc_stats; BD17_CLUSTER=1 BD17_MANIFEST_DIR=$W/orc_stats spark-submit "$S/make_layout.py" "$W/base/manifest.json" "$H/orc_stats" orc_stats "$W/plan_stats.json" 2>&1 | grep -vE ' (WARN|INFO) '
  [ -f "$W/orc_stats/manifest.json" ] || { echo "orc_stats FAILED"; exit 1; }
fi
if [ ! -f "$W/parquet_stats/manifest.json" ]; then  # same steps as parquet_advisor in build_layouts.sh
  say parquet_stats; rm -rf "$L/parquet_none" "$L/parquet_stats"; hdfs dfs -rm -r -f -skipTrash "$H/parquet_stats"
  hdfs dfs -get "$H/parquet_none" "$L/parquet_none"; python3 "$HERE/repath.py" "$W/parquet_none/manifest.json" "$L/parquet_none" "$L/parquet_none.json"
  "$PY" "$S/advise.py" write "$L/parquet_none.json" "$W/plan_stats.json" "$L/parquet_stats"
  python3 -c 'import json, sys; m = json.load(open(sys.argv[1])); m["layout"] = "parquet_stats"; json.dump(m, open(sys.argv[2], "w"), indent=1)' \
    "$L/parquet_stats/manifest.json" "$L/parquet_stats.json"; rm "$L/parquet_stats/manifest.json"
  hdfs dfs -put "$L/parquet_stats" "$H/parquet_stats"
  mkdir -p "$W/parquet_stats"; python3 "$HERE/repath.py" "$L/parquet_stats.json" "$H/parquet_stats" "$W/parquet_stats/manifest.json"
  rm -rf "$L/parquet_none" "$L/parquet_stats"
fi
say "backup"
for l in orc_stats parquet_stats; do
  hadoop distcp -update "$H/$l" "$B/$N/$l" 2>&1 | grep -E 'ERROR|Bytes Copied' || true
  python3 "$HERE/repath.py" "$W/$l/manifest.json" "$B/$N/$l" "$L/$l.bucket.json"; gcloud storage cp -q "$L/$l.bucket.json" "$B/$N/$l/manifest.json"
done
gcloud storage cp -q "$W"/{reads_stats,plan_stats}.json "$B/$N/advisor/"
python3 -c 'import json, sys; a, s = (json.load(open(f)) for f in sys.argv[1:3])
d = sum(a["parquet"][t]["columns"][c] != s["parquet"][t]["columns"][c] for t in a["parquet"] for c in a["parquet"][t]["columns"])
print(f"parquet columns that differ from the advisor: {d}; ORC tables with another codec:",
      sum(a["orc"][t]["codec"] != s["orc"][t]["codec"] for t in a["orc"]))' "$W/plan.json" "$W/plan_stats.json"
say "STATS_ENDED ok"
