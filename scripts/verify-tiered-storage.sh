#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/common.sh"
[[ "$TIERED_STORAGE_ENABLED" == true ]] || fail 'TIERED_STORAGE_ENABLED=true is required'
need_target
mkdir -p "$ROOT_DIR/.artifacts"
topic="tiered-verify-$(date +%s)-${RANDOM}"
evidence="$ROOT_DIR/.artifacts/$topic.txt"
echo "Creating fresh topic $topic; proof saved to $evidence"
retry probe health
retry probe create "$topic" 1 true
retry probe topic-health "$topic" 3
probe produce "$topic" "$TEST_RECORD_COUNT" "$TEST_RECORD_BYTES" "$topic" 1
retry probe topic-health __remote_log_metadata 3
echo 'Waiting for topic-scoped uploaded objects...'
retry storage_objects "$S3_PREFIX/$topic-" > "$evidence"
echo 'Waiting for offset zero to disappear from local storage...'
retry probe eviction "$topic" | tee -a "$evidence"
retry local_segments_removed "$topic" | tee -a "$evidence"
echo 'Reading from offset 0, which is below the leader local-start offset...'
probe verify "$topic" "$TEST_RECORD_COUNT" "$TEST_RECORD_BYTES" "$topic" 1 "$VERIFY_TIMEOUT_SECONDS" | tee -a "$evidence"
probe eviction "$topic" | tee -a "$evidence"
echo "PASS: Kafka uploaded objects, deleted old segments on all three replicas, and fetched offset-zero records byte-for-byte through Kafka ($topic)" | tee -a "$evidence"
