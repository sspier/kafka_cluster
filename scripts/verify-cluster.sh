#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/common.sh"
need_target
retry probe health
topic="cluster-verify-$(date +%s)-${RANDOM}"
retry probe create "$topic" 3 false
retry probe topic-health "$topic" 3
probe produce "$topic" 300 512 "$topic" 3
probe verify "$topic" 300 512 "$topic" 3 "$VERIFY_TIMEOUT_SECONDS"
echo "PASS: exactly three brokers, topic creation, RF=3, ISR=3, acknowledged writes and byte-exact reads ($topic)"
