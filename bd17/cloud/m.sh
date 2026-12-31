#!/bin/bash
# run a command on the cluster's master
export PATH=~/google-cloud-sdk/bin:$PATH CLOUDSDK_CORE_DISABLE_PROMPTS=1
gcloud compute ssh bd17-m --zone=us-central1-a --quiet --command "$1" 2>&1 | grep -vE "NumPy|please see|External IP|Using private SSH|^$"
