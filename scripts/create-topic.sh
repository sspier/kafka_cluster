#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/common.sh"
need_target
tiered=${1:-false}
[[ "$tiered" == false || "$tiered" == true ]] || fail 'Argument must be true or false'
[[ "$tiered" == false || "$TIERED_STORAGE_ENABLED" == true ]] || fail 'Tiered storage is disabled at broker level'
if [[ "$tiered" == true ]]; then topic=${TOPIC:-tiered-demo}; else topic=${TOPIC:-demo}; fi
retry probe create "$topic" "${PARTITIONS:-6}" "$tiered"
retry probe topic-health "$topic" 3
