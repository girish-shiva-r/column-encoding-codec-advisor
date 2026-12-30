#!/usr/bin/env bash
# Encoding test, on the master after run_bb.sh: builds parquet_codec_only (the advisor's codecs with the usual encodings), then times it
# next to parquet_advisor on Spark, ROUNDS (3) rounds in shuffled order, saves everything and pauses the cluster (HDFS is kept):
#   (nohup setsid bash bd17/cloud/encoding_test.sh gs://<project-id>-bd17 > ~/encoding_test.log 2>&1 < /dev/null &)
set -uo pipefail
B=${1:?gs:// bucket}; B=${B%/}; SF=${SF:-30}; N=bigbench_sf$SF; W=~/bd17/$N; H=hdfs:///bd17/$N; L=~/bd17_local/$N; O=~/bd17/results_encoding$([ "$SF" = 30 ] || echo _sf$SF)
HERE=$(cd "$(dirname "$0")" && pwd); cd "$HERE/.."; PY=~/pyarrow17/bin/python; X=parquet_codec_only; export BD17_CLUSTER=1; mkdir -p "$L" "$O"
say() { echo "== $(date -u +%FT%TZ) $1"; bash "$HERE/notify.sh" "$1" "${2:-3}"; }
save() { gcloud storage rsync -q -r "$O" "$B/$N/$(basename "$O")" --exclude='.*/events/.*' > /dev/null 2>&1; gcloud storage cp -q ~/encoding_test.log "$B/logs/" > /dev/null 2>&1; }
pause() { save; say "$1. Pausing the cluster." 5; echo ENCODING_TEST_ENDED; [ -n "${KEEP_ON:-}" ] || gcloud dataproc clusters stop "$(hostname -s | sed 's/-m$//')" --region="${REGION:-us-central1}" --async; exit; }
build() { set -e
  python3 codec_only_plan.py "$W/costs.json" "$W/reads.json" "$W/plan_codec_only.json" "$(awk '/^DISK_MBPS/ {print $2}' "$W/disk.txt")"
  rm -rf "$L/parquet_none" "$L/$X"; hdfs dfs -rm -r -f -skipTrash "$H/$X"; hdfs dfs -get "$H/parquet_none" "$L/parquet_none"
  python3 cloud/repath.py "$W/parquet_none/manifest.json" "$L/parquet_none" "$L/parquet_none.json"
  "$PY" advise.py write "$L/parquet_none.json" "$W/plan_codec_only.json" "$L/$X"
  python3 -c 'import json, sys; m = json.load(open(sys.argv[1])); m["layout"] = "parquet_codec_only"; json.dump(m, open(sys.argv[2], "w"), indent=1)' "$L/$X/manifest.json" "$L/$X.json"
  rm "$L/$X/manifest.json"; hdfs dfs -put "$L/$X" "$H/$X"; mkdir -p "$W/$X"; python3 cloud/repath.py "$L/$X.json" "$H/$X" "$W/$X/manifest.json"
  echo "local $(cat $(find "$L/$X" -name 'part-*') | wc -c) bytes; HDFS $(hdfs dfs -ls -R "$H/$X" | awk '/\/part-/ {b+=$5} END {printf "%.0f", b}') bytes"
  rm -rf "$L/parquet_none"; hadoop distcp -update "$H/$X" "$B/$N/$X" 2>&1 | grep -E 'ERROR|Bytes Copied' || true
  gcloud storage cp -q "$W/plan_codec_only.json" "$B/$N/advisor/"
}
say "Encoding test: building $X"
if [ ! -f "$W/$X/manifest.json" ]; then  # not "(build) || pause": bash ignores set -e there
  (build); [ $? = 0 ] || pause "ERROR: building $X failed"
fi
say "Encoding test: timing started"
for r in $(seq "${ROUNDS:-3}"); do
  python3 timed_run.py bigbench spark "$SF" "$r" "$O" --layouts "parquet_advisor,$X" ${QUERIES:+--queries $QUERIES} || pause "ERROR: encoding test round $r failed"
  save; say "Encoding test: round $r finished"
done
pause "The encoding test is DONE"
