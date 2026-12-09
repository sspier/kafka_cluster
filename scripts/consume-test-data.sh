#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/common.sh"
need_target
if [[ "$TIERED_STORAGE_ENABLED" == true ]]; then default_topic=tiered-demo; else default_topic=demo; fi
probe verify "${TOPIC:-$default_topic}" "$TEST_RECORD_COUNT" "$TEST_RECORD_BYTES" "${RUN_ID:-demo}" "${PARTITIONS:-6}" "$VERIFY_TIMEOUT_SECONDS"
