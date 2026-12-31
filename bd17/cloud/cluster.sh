#!/usr/bin/env bash
# The BD-17 cluster: Dataproc 2.2.90 (Spark 3.5.3, Hive 3.1.3 on Tez 0.10.2, the PC's versions),
# 1 master + 3 workers n2-standard-2 = 8 vCPUs. About $0.52 (Rs 48) an hour in us-central1 while it runs.
# Works from the PC or from Cloud Shell (https://shell.cloud.google.com), so the PC may be off:
#   bash bd17/cloud/cluster.sh up      # make it
#   bash bd17/cloud/cluster.sh ssh     # shell on the master; beeline and spark-submit run there
#   bash bd17/cloud/cluster.sh stop    # long break: HDFS stays on the disks, only the disks are paid for
#   bash bd17/cloud/cluster.sh start
#   bash bd17/cloud/cluster.sh status
#   bash bd17/cloud/cluster.sh down    # at the very end, after the results are saved: deletes HDFS too
# The tables live in HDFS (2 copies), so there is no idle timer that could delete them in the middle of a test.
# Safety net: the cluster deletes itself after MAX_AGE (5 days), for example MAX_AGE=2d bash bd17/cloud/cluster.sh up
# Public addresses (4, the quota): Dataproc 2.2 otherwise gives internal ones only, with no GitHub or PyPI.
# Disks: 40 GB + 3 x 70 GB = 250 GB, exactly the project's SSD_TOTAL_GB limit in us-central1 (read on 26 Dec 2026).
# BigBench (27 Dec 2026): n2-standard-2 took 110-215 s a query even at scale factor 1, so 4 x n2-standard-8 = 32 vCPUs (that
# account's limit), 32 GB of memory each as in the paper, 100 + 3 x 130 GB of disk; about $1.93 (Rs 180) an hour:
#   MACHINE=n2-standard-8 MASTER_GB=100 WORKER_GB=130 ADDRESS=--no-address bash bd17/cloud/cluster.sh up
set -euo pipefail
R=${REGION:-us-central1}; Z=${ZONE:-$R-a}; C=${CLUSTER:-bd17}
case ${1:?up, ssh, stop, start, status or down} in
  up) gcloud dataproc clusters create "$C" --region="$R" --zone="$Z" --image-version=2.2.90-debian12 \
        --master-machine-type=${MACHINE:-n2-standard-2} --worker-machine-type=${MACHINE:-n2-standard-2} --num-workers=3 \
        --master-boot-disk-type=pd-balanced --master-boot-disk-size="${MASTER_GB:-40}GB" \
        --worker-boot-disk-type=pd-balanced --worker-boot-disk-size="${WORKER_GB:-70}GB" \
        --properties=hdfs:dfs.replication=2 ${ADDRESS:---public-ip-address} --max-age="${MAX_AGE:-5d}" ;;
  ssh) gcloud compute ssh "$C-m" --zone="$Z" ;;
  stop|start) gcloud dataproc clusters "$1" "$C" --region="$R" ;;
  status) gcloud dataproc clusters list --region="$R" ;;
  down) gcloud dataproc clusters delete "$C" --region="$R" ;;  # asks first
  *) echo "up, ssh, stop, start, status or down"; exit 1 ;;
esac
