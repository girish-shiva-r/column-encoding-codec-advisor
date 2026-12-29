#!/usr/bin/env bash
# Once per cluster, on the master: a phone message whenever this machine shuts down (cluster stopped or deleted) or starts.
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
sudo tee /etc/systemd/system/bd17-alert.service > /dev/null <<U
[Unit]
Description=BD-17 phone message at start and shutdown
After=network-online.target google-guest-agent.service
Wants=network-online.target
[Service]
Type=oneshot
RemainAfterExit=yes
User=$(whoami)
ExecStart=/bin/bash $HERE/notify.sh "The cluster is on. Stop alerts are active."
ExecStop=/bin/bash $HERE/notify.sh "The cluster is STOPPING." 5
TimeoutStopSec=30
[Install]
WantedBy=multi-user.target
U
sudo systemctl daemon-reload; sudo systemctl enable -q bd17-alert; sudo systemctl restart bd17-alert; systemctl is-active bd17-alert
