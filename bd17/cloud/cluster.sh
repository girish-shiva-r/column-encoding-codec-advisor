#!/usr/bin/env bash
# The BD-17 cluster: Dataproc 2.2.90 (Spark 3.5.3, Hive 3.1.3 on Tez 0.10.2, the PC's versions),
# 1 master + 3 workers n2-standard-2 = 8 vCPUs, exactly the free trial's cap. About $0.50 an hour in us-central1.
#   bash bd17/cloud/cluster.sh up     # about 2 minutes
#   bash bd17/cloud/cluster.sh ssh    # shell on the master; beeline and spark-submit run there
#   bash bd17/cloud/cluster.sh down   # at the end of every session
# Safety net if you forget `down`: the cluster deletes itself after 1 h with no Dataproc job, or 8 h in total;
# for an unattended overnight run: IDLE=3h MAX_AGE=24h bash bd17/cloud/cluster.sh up
# shortcut: runs over SSH may not count as jobs for the idle timer; if a long run is cut at 1 h, raise IDLE=3h.
set -euo pipefail
R=${REGION:-us-central1}; Z=${ZONE:-$R-a}; C=${CLUSTER:-bd17}
case ${1:?up, ssh or down} in
  up) gcloud dataproc clusters create "$C" --region="$R" --zone="$Z" --image-version=2.2.90-debian12 \
        --master-machine-type=n2-standard-2 --worker-machine-type=n2-standard-2 --num-workers=3 \
        --master-boot-disk-type=pd-balanced --master-boot-disk-size=100GB \
        --worker-boot-disk-type=pd-balanced --worker-boot-disk-size=100GB \
        --max-idle="${IDLE:-1h}" --max-age="${MAX_AGE:-8h}" ;;
  ssh) gcloud compute ssh "$C-m" --zone="$Z" ;;
  down) gcloud dataproc clusters delete "$C" --region="$R" -q ;;
  *) echo "up, ssh or down"; exit 1 ;;
esac
