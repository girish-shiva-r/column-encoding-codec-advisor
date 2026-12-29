#!/usr/bin/env bash
# One line to the phone through the free ntfy app:  bash notify.sh "text" [priority 1-5]
# The topic is in ~/.ntfy_topic, never in this repo: anyone who knows it can read the messages. No results are sent, only progress.
T=$(cat ~/.ntfy_topic 2> /dev/null) || exit 0
curl -s -m 20 --retry 3 -H "Title: BigBench cluster" -H "Priority: ${2:-3}" -d "$1" "https://ntfy.sh/$T" > /dev/null || echo "phone message not sent: $1"
