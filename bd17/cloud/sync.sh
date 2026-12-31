#!/bin/bash
# send the BigBench cloud scripts to the master
export PATH=~/google-cloud-sdk/bin:$PATH CLOUDSDK_CORE_DISABLE_PROMPTS=1; T=$(mktemp)
tar czf $T -C ~/bd17-env/work/bigbench-cloud --exclude=__pycache__ bd17
gcloud compute scp $T bd17-m:code.tgz --zone=us-central1-a --quiet 2>&1 | grep -i error; rm $T
~/bd17-env/tools/m.sh 'mkdir -p ~/bd17_code && tar xzf ~/code.tgz -C ~/bd17_code && echo synced'
