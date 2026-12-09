#!/usr/bin/env bash
set -euo pipefail
ROOT_DIR=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
export ROOT_DIR
if [[ -f "$ROOT_DIR/.env" ]]; then
  set -a
  # An existing caller environment takes precedence over dotenv, including TARGET.
  while IFS= read -r line || [[ -n "$line" ]]; do
    line=${line%$'\r'}
    [[ "$line" =~ ^[[:space:]]*([A-Za-z_][A-Za-z_0-9]*)= ]] || continue
    key=${BASH_REMATCH[1]}
    if [[ ! -v "$key" ]]; then eval "$line"; fi
  done < "$ROOT_DIR/.env"
  set +a
fi
: "${TARGET:=local}" "${TIERED_STORAGE_ENABLED:=true}" "${KAFKA_BROKER_COUNT:=3}"
: "${KAFKA_NAMESPACE:=kafka}" "${KAFKA_CLUSTER_NAME:=kafka}" "${STRIMZI_VERSION:=1.2.0}"
: "${S3_BUCKET:=kafka-tiered-storage}" "${S3_REGION:=us-east-1}" "${S3_PREFIX:=kafka}"
: "${LOCAL_S3_ENDPOINT:=http://minio:9000}" "${VERIFY_TIMEOUT_SECONDS:=600}"
: "${TEST_RECORD_COUNT:=12000}" "${TEST_RECORD_BYTES:=4096}"
export TARGET TIERED_STORAGE_ENABLED KAFKA_BROKER_COUNT KAFKA_NAMESPACE KAFKA_CLUSTER_NAME STRIMZI_VERSION
export S3_BUCKET S3_REGION S3_PREFIX LOCAL_S3_ENDPOINT VERIFY_TIMEOUT_SECONDS TEST_RECORD_COUNT TEST_RECORD_BYTES
fail() { echo "ERROR: $*" >&2; exit 1; }
require_command() { command -v "$1" >/dev/null 2>&1 || fail "$1 is required; install it and add it to PATH"; }
if command -v python3 >/dev/null 2>&1 && python3 --version >/dev/null 2>&1; then PYTHON=python3; else PYTHON=python; fi
export PYTHON
cli_path() {
  if command -v cygpath >/dev/null 2>&1; then cygpath -m "$1"; else printf '%s\n' "$1"; fi
}
[[ "$TARGET" == local || "$TARGET" == eks || "$TARGET" == kubernetes ]] || fail 'TARGET must be local, eks or kubernetes'
[[ "$KAFKA_BROKER_COUNT" == 3 ]] || fail 'KAFKA_BROKER_COUNT must be exactly 3'
[[ "$TIERED_STORAGE_ENABLED" == true || "$TIERED_STORAGE_ENABLED" == false ]] || fail 'TIERED_STORAGE_ENABLED must be true or false'
[[ ${KAFKA_VERSION:-4.3.1} == 4.3.1 && ${AIVEN_RSM_VERSION:-1.1.1} == 1.1.1 && "$STRIMZI_VERSION" == 1.2.0 ]] || fail 'This repository pins Kafka 4.3.1, Aiven 1.1.1 and Strimzi 1.2.0; validate upgrades before changing versions'
[[ "$S3_PREFIX" =~ ^[A-Za-z0-9][A-Za-z0-9._/-]*$ && "$S3_PREFIX" != */ && "$S3_PREFIX" != *//* && "$S3_PREFIX" != *..* ]] || fail 'S3_PREFIX must be a nonempty literal prefix without wildcard, doubled slash, .. or trailing slash'
compose() {
  require_command docker
  local -a args=(compose -f "$(cli_path "$ROOT_DIR/docker/docker-compose.yml")")
  if [[ "$TIERED_STORAGE_ENABLED" == true ]]; then
    args+=(-f "$(cli_path "$ROOT_DIR/docker/docker-compose.tiered.yml")" --profile tiered)
  fi
  # Avoid Git Bash MSYS converting /opt paths inside docker/kubectl commands.
  MSYS_NO_PATHCONV=1 docker "${args[@]}" "$@"
}
need_target() {
  if [[ "$TARGET" == local ]]; then
    require_command docker
    docker info >/dev/null || fail 'Docker daemon unavailable; start Docker Desktop/Linux Docker Engine'
    docker compose version >/dev/null || fail 'Docker Compose v2 is required'
  else
    require_command kubectl
    kubectl --request-timeout=10s cluster-info >/dev/null || fail 'Kubernetes cluster unreachable; update kubeconfig and check kubectl context'
  fi
}
probe() {
  local -a demoenv=()
  for key in DEMO_SEGMENT_BYTES DEMO_SEGMENT_MS DEMO_LOCAL_RETENTION_BYTES DEMO_LOCAL_RETENTION_MS DEMO_RETENTION_BYTES DEMO_RETENTION_MS; do
    if [[ -v "$key" ]]; then demoenv+=("$key=${!key}"); fi
  done
  if [[ "$TARGET" == local ]]; then
    compose exec -T kafka-1 env "${demoenv[@]}" java -cp '/opt/kafka/libs/*:/opt/kafka/verification' KafkaProbe 'kafka-1:9092,kafka-2:9092,kafka-3:9092' - "$@"
  else
    MSYS_NO_PATHCONV=1 kubectl -n "$KAFKA_NAMESPACE" exec deployment/kafka-verifier -- env "${demoenv[@]}" java -cp '/opt/kafka/libs/*:/opt/kafka/verification' KafkaProbe "$KAFKA_CLUSTER_NAME-kafka-bootstrap:9093" /opt/kafka/verification/client.properties "$@"
  fi
}
storage_objects() {
  local prefix=${1:-"$S3_PREFIX/"}
  if [[ "$TARGET" == local ]]; then
    # MinIO keys live in the broker environment, never in command arguments.
    compose exec -T kafka-1 bash -ec 'export AWS_ACCESS_KEY_ID="$MINIO_ROOT_USER" AWS_SECRET_ACCESS_KEY="$MINIO_ROOT_PASSWORD"; exec java -cp "/opt/kafka/libs/*:/opt/kafka/plugins/tiered-storage/*:/opt/kafka/verification" StorageProbe list "$@"' -- "$S3_BUCKET" "$S3_REGION" "$prefix" "$LOCAL_S3_ENDPOINT"
  else
    MSYS_NO_PATHCONV=1 kubectl -n "$KAFKA_NAMESPACE" exec deployment/kafka-verifier -- java -cp '/opt/kafka/libs/*:/opt/kafka/plugins/tiered-storage/*:/opt/kafka/verification' StorageProbe list "$S3_BUCKET" "$S3_REGION" "$prefix" "${KUBERNETES_S3_ENDPOINT:--}"
  fi
}
retry() {
  local deadline=$((SECONDS + VERIFY_TIMEOUT_SECONDS))
  until "$@"; do
    (( SECONDS < deadline )) || fail "Timed out after ${VERIFY_TIMEOUT_SECONDS}s: $*; inspect broker logs for upload, IAM or ISR errors"
    sleep 5
  done
}
local_segments_removed() {
  local topic=$1
  local script='shopt -s nullglob; dirs=(/var/lib/kafka/data/"$1"-0 /var/lib/kafka/data-*/kafka-log*/"$1"-0); found=0; for dir in "${dirs[@]}"; do [[ -d "$dir" ]] || continue; logs=("$dir"/*.log); ((${#logs[@]})) || exit 1; found=1; old=("$dir"/00000000000000000000.log*); ((${#old[@]}==0)) || { echo "Offset-zero segment still local: $dir" >&2; exit 1; }; done; ((found==1))'
  if [[ "$TARGET" == local ]]; then
    for broker in kafka-1 kafka-2 kafka-3; do compose exec -T "$broker" bash -ec "$script" -- "$topic" || return 1; done
  else
    local pods
    pods=$(kubectl -n "$KAFKA_NAMESPACE" get pods -l "strimzi.io/cluster=$KAFKA_CLUSTER_NAME,strimzi.io/broker-role=true" -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}')
    [[ $(printf '%s\n' "$pods" | wc -l) -eq 3 ]] || fail 'Expected exactly three broker pods to inspect local replicas'
    while IFS= read -r pod; do MSYS_NO_PATHCONV=1 kubectl -n "$KAFKA_NAMESPACE" exec "$pod" -c kafka -- bash -ec "$script" -- "$topic" || return 1; done <<< "$pods"
  fi
}
