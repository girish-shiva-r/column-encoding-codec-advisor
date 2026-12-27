#!/usr/bin/env bash
# Answers of one SF10 layout (one Spark session for all queries: 2 GB driver died on parquet_advisor, 26 Dec)
# on Spark, then Hive (Hive only if Spark ran); results to the bucket. Exit 1 unless both ran.
#   bash bd17/cloud/check_answers.sh gs://<project-id>-bd17 <layout>     (used by build_all.sh and after_build.sh)
B=${1:?gs:// bucket}; B=${B%/}; l=${2:?layout}; HERE=$(cd "$(dirname "$0")" && pwd); M=~/bd17/tpcds_sf10/$l/manifest.json
(cd "$HERE/.." && BD17_CLUSTER=1 spark-submit --driver-memory 4g tpcds_smoke_spark.py 10 "$M" > ~/check_$l.log 2>&1 \
   && HIVE_CONTAINER= MAPJOIN=true python3 tpcds_smoke_hive.py "$M" >> ~/check_$l.log 2>&1)
gcloud storage cp -q "$(dirname "$M")"/smoke_*.jsonl "$B/tpcds_sf10/$l/results/" 2> /dev/null
echo "$(grep -ho '^spark: .*' ~/check_$l.log | tail -1). $(grep -ho '^hive: .*' ~/check_$l.log | tail -1)"
grep -q '^hive: ' ~/check_$l.log
