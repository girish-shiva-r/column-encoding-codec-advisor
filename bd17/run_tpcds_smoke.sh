#!/usr/bin/env bash
# TPC-DS smoke test on the benchmark PC: generate (if needed), Spark pass, then Hive pass.
# Run from the repo root in WSL, detached:
#   nohup setsid bash bd17/run_tpcds_smoke.sh 1 >> ~/bd17-env/data/tpcds_smoke_sf1.log 2>&1 < /dev/null &
set -euo pipefail
SF=${1:?scale factor}
REPO=/work/$(basename "$(cd "$(dirname "$0")/.." && pwd)")
X="docker exec -e BD17_DIR=/data -w $REPO/bd17 bd17-spark35"
echo "== $(date -u +%FT%TZ) tpcds smoke sf=$SF"
[ -f ~/bd17-env/data/tpcds_sf"$SF"/row_counts.json ] || $X python3 gen_tpcds.py "$SF"
$X python3 tpcds_smoke_spark.py "$SF" 2>&1 | grep -vE "WARN|^\s*$"
echo "== $(date -u +%FT%TZ) hive"
python3 "$(dirname "$0")/tpcds_smoke_hive.py" ~/bd17-env/data/tpcds_sf"$SF"_hive/manifest.json
echo "== $(date -u +%FT%TZ) done"
