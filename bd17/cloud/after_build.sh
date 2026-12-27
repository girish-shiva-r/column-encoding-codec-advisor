#!/usr/bin/env bash
# Overnight, after build_all.sh: keeps the cluster on, times a sample of SF10 queries on all 8 layouts (1 round, Spark
# then Hive), sends the hours a full round would take for 8 and for 4 layouts, builds the 2 ablation layouts
# (build_stats.sh), times round 1 in priority order: core 4 layouts (Spark, Hive), the ablation (Spark), the other 4 (Spark, Hive), then stops the cluster. On the master:
#   (NTFY_TOPIC=<topic> nohup setsid bash bd17/cloud/after_build.sh gs://<project-id>-bd17 > ~/after_build.log 2>&1 < /dev/null &)
# Needs cloud/ssh_workers.sh done for this cluster. If build_all.sh ended with a failure, does nothing (it stops the cluster).
set -uo pipefail
B=${1:?gs:// bucket}; B=${B%/}; HERE=$(cd "$(dirname "$0")" && pwd); N=${NTFY_TOPIC:-}; Q=${QUERIES:-q3,q7,q19,q42,q64,q93}
O=~/bd17/timed_sample
say() { echo "== $(date -u +%FT%TZ) $*"; [ -z "$N" ] || curl -s -m 20 -d "BD-17: $*" "https://ntfy.sh/$N" > /dev/null; true; }
stop() { gcloud storage cp -q ~/after_build.log ~/check_*.log ~/sample_*.log ~/build_stats.log ~/round1_*.log ~/ablation_*.log "$B/logs/" 2> /dev/null
  say "$1. Stopping the cluster in ${GRACE:-10} min unless ~/keep_running exists (HDFS kept)"; rm -f ~/keep_running
  for _ in $(seq "${GRACE:-10}"); do sleep 60; [ -f ~/keep_running ] && { say "kept running, not stopping"; exit; }; done
  say "stopping the cluster now"; gcloud dataproc clusters stop "$(hostname -s | sed 's/-m$//')" --region="${REGION:-us-central1}" --async; exit; }
if [ -n "${RECHECK:-}" ]; then  # start again after a failed answer check: RECHECK=<layout> redoes that check first
  touch ~/keep_running; say "SF10 $RECHECK: checking answers again"
  r=$(bash "$HERE/check_answers.sh" "$B" "$RECHECK") || stop "SF10 $RECHECK answer check failed again: $r"
  say "SF10 $RECHECK answers. $r"
else
  until grep -q 'Stopping the cluster in' ~/build_all.log 2> /dev/null; do sleep 60; done
  grep -q 'All builds and checks done' ~/build_all.log || exit 0
  touch ~/keep_running  # build_all.sh looks for it during its 10 minutes before stopping
fi
for e in spark hive; do
  say "timed sample on $e: queries $Q, 8 layouts"
  (cd "$HERE/.." && BD17_CLUSTER=1 python3 timed_run.py tpcds "$e" 10 1 "$O" --queries "$Q") > ~/sample_$e.log 2>&1
  say "timed sample $e ended: $(tail -1 ~/sample_$e.log | cut -c1-150)"
done
gcloud storage cp -q "$O"/*.jsonl ~/sample_*.log "$B/tpcds_sf10/timed_sample/" 2> /dev/null
say "estimate: $(python3 "$HERE/sample_hours.py" "$O"/*.jsonl)"
# go on only if the sample ran and every answer matched; otherwise stop and look in the morning
if python3 -c 'import json, sys; r = [json.loads(l) for f in sys.argv[1:] for l in open(f)]
sys.exit(not (len(sys.argv) == 3 and all(any(json.loads(l)["ok"] for l in open(f)) for f in sys.argv[1:])
             and all(x["same"] for x in r if x["ok"])))' "$O"/*.jsonl; then  # both engines, each with a successful run
  say "building the ablation layouts orc_stats, parquet_stats"
  bash "$HERE/build_stats.sh" "$B" 10 > ~/build_stats.log 2>&1; say "ablation build: $(tail -2 ~/build_stats.log | tr '\n' ' ' | cut -c1-200)"
  # priority order, so a delay costs only the last steps: core 4 (default and advisor), ablation on Spark, other 4
  CORE=orc_default,parquet_default,orc_advisor,parquet_advisor; REST=orc_none,parquet_none,orc_snappy,parquet_snappy
  timed() {  # engine layouts out-dir label
    say "timed $4 on $1: $2"
    (cd "$HERE/.." && BD17_CLUSTER=1 python3 timed_run.py tpcds "$1" 10 1 "$3" --layouts "$2") > ~/$4_$1.log 2>&1
    gcloud storage cp -q "$3"/*.jsonl ~/$4_$1.log "$B/tpcds_sf10/$(basename "$3")/" 2> /dev/null
    say "timed $4 on $1 ended: $(tail -1 ~/$4_$1.log | cut -c1-150)"
  }
  R=~/bd17/timed_runs
  timed spark $CORE $R round1_core; timed hive $CORE $R round1_core
  # ablation: the statistics-only layouts timed together with the full advisor layouts again, same session, mixed order
  timed spark orc_advisor,parquet_advisor,orc_stats,parquet_stats ~/bd17/timed_ablation ablation
  timed spark $REST $R round1_rest; timed hive $REST $R round1_rest
else say "the sample is missing an engine, or has a wrong answer: not going on"; fi
stop "overnight work done"
