#!/usr/bin/env bash
# X1 end to end on the benchmark PC: Spark side, then Hive side (never at the same time).
# Run from WSL, detached so it survives an SSH drop:
#   nohup setsid bash bd17/run_x1.sh 1 5 > ~/bd17-env/data/x1_sf1.log 2>&1 &
# Both steps resume where they stopped, so rerunning after a crash is safe.
set -euo pipefail
SF=${1:?scale factor}; ROUNDS=${2:?rounds}
REPO=/work/$(basename "$(cd "$(dirname "$0")/.." && pwd)")
echo "== $(date -u +%FT%TZ) spark sf=$SF rounds=$ROUNDS"
docker exec -e BD17_DIR=/data -w "$REPO/bd17" bd17-spark35 python3 x1_spark.py "$SF" "$ROUNDS" 2>&1 | grep -vE "WARN|^\[Stage|^\s*$"
echo "== $(date -u +%FT%TZ) hive"
python3 "$(dirname "$0")/x1_hive.py" ~/bd17-env/data/x1_sf"$SF"/manifest.json "$ROUNDS"
echo "== $(date -u +%FT%TZ) done"
