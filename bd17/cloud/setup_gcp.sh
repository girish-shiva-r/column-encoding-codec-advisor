#!/usr/bin/env bash
# One-time Google Cloud setup for BD-17, run on your own laptop (WSL) by each person for their own trial account.
# Before: start the free trial at https://console.cloud.google.com (never press "Upgrade"), install the gcloud CLI,
# then `gcloud auth login`. Run:
#   bash bd17/cloud/setup_gcp.sh <project-id>            e.g. bd17-deepak (6-30 chars, lowercase, globally unique)
# A trial billed in another currency needs the credit in that currency:  CREDIT=25000 bash bd17/cloud/setup_gcp.sh ...
# Does: project, billing link, Dataproc APIs, budget alerts at 1/3, 2/3 and 5/6 of the credit ($100, $200, $250 of $300),
# and the data bucket gs://<project-id>-bd17. Safe to run again.
set -euo pipefail
P=${1:?project id, e.g. bd17-deepak}; R=${REGION:-us-central1}; B=gs://$P-bd17

gcloud projects describe "$P" >/dev/null 2>&1 || gcloud projects create "$P"
gcloud config set project "$P"
gcloud config unset billing/quota_project  # one left from an earlier run may have its APIs off
BA=$(gcloud billing accounts list --filter=open=true --format='value(name)' | head -1)
[ -n "$BA" ] || { echo "No open billing account: start the free trial in the console first."; exit 1; }
gcloud billing projects link "$P" --billing-account="$BA"
gcloud services enable cloudresourcemanager.googleapis.com cloudbilling.googleapis.com serviceusage.googleapis.com \
  compute.googleapis.com dataproc.googleapis.com storage.googleapis.com billingbudgets.googleapis.com
# the budgets API refuses user logins without a quota project; set it only now, since every call then needs these APIs on
gcloud config set billing/quota_project "$P"
for _ in $(seq 24); do  # a new project's permissions take a minute or two to spread
  gcloud projects describe "$P" >/dev/null 2>&1 && gcloud billing budgets list --billing-account="$BA" >/dev/null 2>&1 && break; sleep 5
done

CUR=$(gcloud billing accounts describe "$BA" --format='value(currencyCode)')
[ "$CUR" = USD ] || [ -n "${CREDIT:-}" ] || { echo "Billing is in $CUR: rerun with CREDIT=<trial credit in $CUR>."; exit 1; }
if ! gcloud billing budgets list --billing-account="$BA" --format='value(displayName)' | grep -qx bd17-credit; then
  # exclude credits, or the trial credit cancels every cost and no alert ever fires
  gcloud billing budgets create --billing-account="$BA" --display-name=bd17-credit \
    --budget-amount="${CREDIT:-300}$CUR" --credit-types-treatment=exclude-all-credits \
    --threshold-rule=percent=0.33 --threshold-rule=percent=0.67 --threshold-rule=percent=0.83
fi

# Dataproc VMs run as the default compute account; new projects may not give it the role it needs
PN=$(gcloud projects describe "$P" --format='value(projectNumber)')
gcloud projects add-iam-policy-binding "$P" --member="serviceAccount:$PN-compute@developer.gserviceaccount.com" \
  --role=roles/dataproc.worker --condition=None -q >/dev/null
gcloud storage buckets describe "$B" >/dev/null 2>&1 || gcloud storage buckets create "$B" --location="$R" --uniform-bucket-level-access --public-access-prevention
echo "Ready: project $P, bucket $B, region $R, budget alerts by email to the billing account's admins."
