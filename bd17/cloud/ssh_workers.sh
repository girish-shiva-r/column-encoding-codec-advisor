#!/usr/bin/env bash
# Once per cluster, before timed_run.py: lets the master ssh to the workers, to empty their file cache before each query.
# Run in Cloud Shell or on the laptop (needs your gcloud login):  bash bd17/cloud/ssh_workers.sh
# Makes a key on the master and puts only its public half on the workers' metadata.
set -euo pipefail
Z=${ZONE:-us-central1-a}; C=${CLUSTER:-bd17}
M=$(gcloud compute ssh "$C-m" --zone="$Z" --quiet --command='[ -f ~/.ssh/id_ed25519 ] || ssh-keygen -q -t ed25519 -N "" -f ~/.ssh/id_ed25519; whoami; cat ~/.ssh/id_ed25519.pub' 2> /dev/null | tail -2)
U=$(head -1 <<< "$M"); PUB=$(tail -1 <<< "$M"); [[ $PUB == ssh-ed25519* ]] || { echo "no key from the master: $M"; exit 1; }
for w in $(gcloud compute instances list --filter="name~^$C-w-" --format='value(name)'); do
  gcloud compute instances add-metadata "$w" --zone="$Z" --metadata=ssh-keys="$U:$PUB" > /dev/null && echo "$w: key added"
done
sleep 20  # the guest agent on each worker picks the key up
gcloud compute ssh "$C-m" --zone="$Z" --quiet --command="for w in \$(seq 0 2); do ssh -o BatchMode=yes -o StrictHostKeyChecking=accept-new $C-w-\$w 'sync; echo 3 | sudo tee /proc/sys/vm/drop_caches > /dev/null && echo \$(hostname): cache emptied'; done" 2> /dev/null
