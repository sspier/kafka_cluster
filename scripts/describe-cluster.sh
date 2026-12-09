#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/common.sh"
need_target
probe health
if [[ "$TARGET" == local ]]; then
  compose exec -T kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:9092 --describe
else
  MSYS_NO_PATHCONV=1 kubectl -n "$KAFKA_NAMESPACE" exec deployment/kafka-verifier -- /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$KAFKA_CLUSTER_NAME-kafka-bootstrap:9093" --command-config /opt/kafka/verification/client.properties --describe
fi
