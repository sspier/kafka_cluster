#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/common.sh"
[[ "$TARGET" == local ]] || fail 'Automated broker stop is local-only; EKS failure testing requires a separate planned cluster exercise'
need_target
topic="failover-verify-$(date +%s)-${RANDOM}"
retry probe health
retry probe create "$topic" 3 false
retry probe topic-health "$topic" 3
probe produce "$topic" 300 512 "$topic" 3
restore() { compose start kafka-2; }
trap restore EXIT
compose stop kafka-2
retry probe topic-health "$topic" 2
# acks=all succeeds with two replicas and min.insync.replicas=2.
probe produce "$topic" 300 512 "$topic" 3 300
probe verify "$topic" 600 512 "$topic" 3 "$VERIFY_TIMEOUT_SECONDS"
compose start kafka-2
trap - EXIT
retry probe topic-health "$topic" 3
retry probe health
echo 'PASS: data remains readable and new writes succeed during a broker/controller failure; ISR recovered to 3'
