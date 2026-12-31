#!/usr/bin/env bash
# All 8 TPC-DS layouts in HDFS, with a backup in the bucket. Run on the master, inside tmux, with nothing else running:
#   tmux new -s build "bash bd17/cloud/build_layouts.sh gs://<project-id>-bd17 10 2>&1 | tee ~/build.log"
# Try it with scale factor 1 first. Layouts that are finished are skipped, so it can be started again after a stop.
# Tables: hdfs:///bd17/tpcds_sf<sf>/<layout>; manifests, costs and plan: ~/bd17/tpcds_sf<sf>/; backup: <bucket>/tpcds_sf<sf>/<layout>
# BigBench: BENCH=bigbench bash ...; the columns each query reads come from the bucket, since the kit's queries are not in this repo.
# UNIFORM_ONLY=1 stops after the 6 uniform layouts, which may share the cluster with checks; SPARK_OPTS goes to their spark-submit.
# Row limit for the column costs: MAX_ROWS (3 million: the master has 8 GB of memory).
set -euo pipefail
B=${1:?gs:// bucket}; B=${B%/}; SF=${2:?scale factor}; X=${BENCH:-tpcds}; N=${X}_sf$SF
W=~/bd17/$N; H=hdfs:///bd17/$N; L=~/bd17_local/$N; HERE=$(cd "$(dirname "$0")" && pwd); S=$HERE/..; mkdir -p "$W" "$L"
say() { echo "== $(date -u +%FT%TZ) $*"; }
layout() { # name [plan]
  [ -f "$W/$1/manifest.json" ] && { echo "$1 is already there"; return; }
  say "$1"; BD17_CLUSTER=1 BD17_MANIFEST_DIR=$W/$1 spark-submit ${SPARK_OPTS:-} "$S/make_layout.py" "$W/base/manifest.json" "$H/$1" "$@" 2>&1 | grep -vE ' (WARN|INFO) '
  [ -f "$W/$1/manifest.json" ] || { echo "$1 FAILED"; exit 1; }
}
say "base copy"; [ -f "$W/base/manifest.json" ] || bash "$HERE/load_hdfs.sh" "$B/$N/base"
for l in orc_default parquet_default orc_none parquet_none orc_snappy parquet_snappy; do layout $l; done
[ -z "${UNIFORM_ONLY:-}" ] || { say "UNIFORM_ENDED"; exit 0; }  # the rest measures speeds and needs an idle cluster

PY=~/pyarrow17/bin/python  # the PC's PyArrow version
# Dataproc's Debian Python needs python3-venv for a virtual environment (26 Dec 2026)
[ -x "$PY" ] || bash "$HERE/pyarrow_offline.sh" "$B" || true  # no internet on an internal-only cluster
[ -x "$PY" ] && "$PY" -c 'import pyarrow' || { sudo apt-get -qq update && sudo apt-get -qq install -y python3-venv >/dev/null; python3 -m venv --clear ~/pyarrow17; "$PY" -m pip -q install pyarrow==17.0.0 'numpy<2'; }
if [ ! -f "$W/plan.json" ]; then
  say "disk speed"; spark-submit "$HERE/disk_speed.py" 2>/dev/null | tee "$W/disk.txt"; MBPS=$(awk '/^DISK_MBPS/ {print $2}' "$W/disk.txt"); : "${MBPS:?no disk speed}"
  say "column costs"; rm -rf "$L/base"; hdfs dfs -get "$H/base" "$L/base"; python3 "$HERE/repath.py" "$W/base/manifest.json" "$L/base" "$L/base.json"
  gcloud storage cp "$B/${X}_advisor/compat.json" "$B/${X}_advisor/profiles/$N.json" "$L/"
  "$PY" "$S/measure_costs.py" "$L/base.json" "$L/$N.json" "$L/compat.json" "$W/costs.json" "${MAX_ROWS:-3000000}"
  if [ "$X" = tpcds ]; then python3 "$S/query_columns.py" "$W/base/manifest.json" "$W/reads.json" "$S/tpcds_queries/*.sql" --skip q72
  else gcloud storage cp "$B/${X}_advisor/reads.json" "$W/reads.json"; fi
  python3 "$S/advise.py" plan "$W/costs.json" "$W/reads.json" "$W/plan.json" "$MBPS"; rm -rf "$L/base"
fi
layout orc_advisor "$W/plan.json"
if [ ! -f "$W/parquet_advisor/manifest.json" ]; then
  say "parquet_advisor"; rm -rf "$L/parquet_none" "$L/parquet_advisor"; hdfs dfs -rm -r -f -skipTrash "$H/parquet_advisor"
  hdfs dfs -get "$H/parquet_none" "$L/parquet_none"; python3 "$HERE/repath.py" "$W/parquet_none/manifest.json" "$L/parquet_none" "$L/parquet_none.json"
  "$PY" "$S/advise.py" write "$L/parquet_none.json" "$W/plan.json" "$L/parquet_advisor"
  mv "$L/parquet_advisor/manifest.json" "$L/parquet_advisor.json"; hdfs dfs -put "$L/parquet_advisor" "$H/parquet_advisor"
  mkdir -p "$W/parquet_advisor"; python3 "$HERE/repath.py" "$L/parquet_advisor.json" "$H/parquet_advisor" "$W/parquet_advisor/manifest.json"
  rm -rf "$L/parquet_none" "$L/parquet_advisor"
fi

say "backup"; hadoop distcp -update "$H" "$B/$N" 2>&1 | grep -E 'ERROR|Bytes Copied|Files Copied' || true
for d in "$W"/*/; do l=$(basename "$d"); python3 "$HERE/repath.py" "$d/manifest.json" "$B/$N/$l" "$L/$l.bucket.json"; gcloud storage cp -q "$L/$l.bucket.json" "$B/$N/$l/manifest.json"; done
gcloud storage cp -q "$W"/{costs,reads,plan}.json "$W/disk.txt" "$B/$N/advisor/"
say "check: files and bytes, HDFS against the bucket"
for d in "$W"/*/; do l=$(basename "$d")
  x=$(hdfs dfs -ls -R "$H/$l" | awk '/\/part-/ {n++; b+=$5} END {printf "%d %.0f\n", n, b}'); y=$(gcloud storage ls -l "$B/$N/$l/**/part-*" | awk '/gs:/ {n++; b+=$1} END {printf "%d %.0f\n", n, b}')
  [ "$x" = "$y" ] && echo "$l $x" || { echo "$l DIFFERS: HDFS $x, bucket $y"; }
done | tee "$W/storage.txt"; if grep -q DIFFERS "$W/storage.txt"; then say "BUILD_ENDED backup differs"; exit 1; fi; gcloud storage cp -q "$W/storage.txt" "$B/$N/advisor/"
[ "$(wc -l < "$W/storage.txt")" -ge 9 ]; say "BUILD_ENDED ok"
