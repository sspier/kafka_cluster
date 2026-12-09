#!/usr/bin/env bash
set -euo pipefail
# The operator mounts /tmp as a small memory volume. Broker cache uses its EBS
# volume outside kafka-log*; controllers do not receive RSM_CACHE_DIR.
if [[ -n ${RSM_CACHE_DIR:-} ]]; then
  mkdir -p "$RSM_CACHE_DIR"
fi
java -cp '/opt/kafka/libs/*:/opt/kafka/verification' PluginCheck /opt/kafka/plugins/tiered-storage
exec /opt/kafka/kafka_run.original.sh "$@"
