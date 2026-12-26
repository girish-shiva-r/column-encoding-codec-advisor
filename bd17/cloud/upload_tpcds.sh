#!/usr/bin/env bash
# Put everything TPC-DS needs into the bucket, so the cloud work no longer depends on the PC. TPC-DS files only.
# Run on the PC:   bash bd17/cloud/upload_tpcds.sh gs://<project-id>-bd17 [data dir]
#   tpcds_sf1/base, tpcds_sf10/base   Parquet base copies with a manifest that points at the bucket
#   tpcds_reference/                  the PC's correct answers at SF1, to compare the cluster with
#   tpcds_advisor/                    column profiles, columns each query reads, readable codecs, SF1 costs
# Safe to run again: only missing or changed files are sent. Ends with a check of file counts and bytes.
set -euo pipefail
B=${1:?gs:// bucket}; B=${B%/}; D=${2:-~/bd17-env/data}; HERE=$(cd "$(dirname "$0")" && pwd)
pids=()
for sf in 1 10; do bash "$HERE/upload_layout.sh" "$D/tpcds_sf${sf}_hive/manifest.json" "$B/tpcds_sf$sf/base" & pids+=($!); done
gcloud storage cp "$D/tpcds_sf1_hive/smoke_spark.jsonl" "$D/tpcds_sf1_hive/smoke_hive_mapjoin_false.jsonl" "$B/tpcds_reference/"
gcloud storage cp "$D"/profiles/tpcds_sf{1,10}.json "$B/tpcds_advisor/profiles/"
gcloud storage cp "$D/advisor/compat.json" "$D"/advisor/tpcds_sf1_{reads,costs,storage}.json "$B/tpcds_advisor/"
for p in "${pids[@]}"; do wait "$p"; done
for sf in 1 10; do
  L=$(find "$D/tpcds_sf${sf}_hive" -mindepth 2 -name 'part-*.parquet' -printf '%s\n' | awk '{n++; b+=$1} END {print n, b}')
  R=$(gcloud storage ls -l "$B/tpcds_sf$sf/base/**/part-*.parquet" | awk '/gs:/ {n++; b+=$1} END {print n, b}')
  [ "$L" = "$R" ] && echo "SF$sf ok: $L (files, bytes)" || { echo "SF$sf DIFFERS: PC $L, bucket $R"; exit 1; }
done
